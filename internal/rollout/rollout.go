// Package rollout changes a cluster's control plane one member at a time: snapshot,
// apply, gate the diff against what the spec declared, confirm the components
// restarted and are Ready, then hold before the next member.
//
// It never cordons, drains, uncordons or deletes anything. The only writes are the
// apply command itself and the snapshot copies under the snapshot directory.
package rollout

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/gengwg/planestep/internal/execx"
	"github.com/gengwg/planestep/internal/gate"
	"github.com/gengwg/planestep/internal/journal"
	"github.com/gengwg/planestep/internal/kube"
	"github.com/gengwg/planestep/internal/order"
	"github.com/gengwg/planestep/internal/remote"
	"github.com/gengwg/planestep/internal/spec"
)

// Exit codes, also used by the CLI.
const (
	ExitOK    = 0
	ExitError = 1 // tooling or cluster error
	ExitGate  = 2 // preflight or gate refused; nothing further was changed
	ExitHeld  = 3 // stopped between members by the hold; rerun to continue
)

// Error carries an exit code.
type Error struct {
	Code int
	Msg  string
}

func (e *Error) Error() string { return e.Msg }

func fail(code int, f string, a ...any) error { return &Error{Code: code, Msg: fmt.Sprintf(f, a...)} }

// Code maps an error to an exit code.
func Code(err error) int {
	if err == nil {
		return ExitOK
	}
	var e *Error
	if errors.As(err, &e) {
		return e.Code
	}
	return ExitError
}

type Options struct {
	StateDir    string
	Log         io.Writer
	Stdin       io.Reader
	RetryFailed bool
	// Resume names an unfinished run to go on with under a spec edited since it
	// started. Every member is done again, against the run's original snapshots.
	Resume string
	Now    func() time.Time
	// Poll is the restart-check poll interval. Default 5s.
	Poll time.Duration
	// HealthWait bounds how long a readiness check retries before it counts as a
	// failure (the API can blip while a VIP moves). Default 60s.
	HealthWait time.Duration
	// Start, if set, runs once the state directory is locked and no other run in it
	// blocks this one, before anything else. An error stops the run.
	Start func(ctx context.Context) error
	// BeforeMember, if set, runs before each member is started or resumed. An
	// error holds the run there (exit 3) with the error as the reason.
	BeforeMember func(ctx context.Context, j *journal.Journal, next *journal.Member) error
	// OnEvent, if set, gets every event in-process, before the event hook runs.
	OnEvent func(kind string, j *journal.Journal, m *journal.Member, msg string)
}

type Engine struct {
	s    *spec.Spec
	run  execx.Runner
	kube *kube.Client
	rem  remote.Remote
	opt  Options
	cur  *journal.Journal // the run Run worked on
}

func New(s *spec.Spec, r execx.Runner, opt Options) *Engine {
	if opt.Log == nil {
		opt.Log = io.Discard
	}
	if opt.Stdin == nil {
		opt.Stdin = os.Stdin
	}
	if opt.Now == nil {
		opt.Now = time.Now
	}
	if opt.Poll == 0 {
		opt.Poll = 5 * time.Second
	}
	if opt.HealthWait == 0 {
		opt.HealthWait = 60 * time.Second
	}
	if opt.StateDir == "" {
		opt.StateDir = ".planestep"
	}
	return &Engine{s: s, run: r, kube: kube.New(s.Kube, r), rem: remote.New(s, r), opt: opt}
}

func (e *Engine) logf(f string, a ...any) {
	fmt.Fprintf(e.opt.Log, "%s %s\n", e.opt.Now().UTC().Format("15:04:05"), fmt.Sprintf(f, a...))
}

// components are the static pods that must be Ready on every member between
// members: kube-apiserver always, plus whatever the spec expects to restart.
func (e *Engine) components() []string {
	out := []string{"kube-apiserver"}
	for _, c := range e.s.Expect.Restart {
		if c != "kube-apiserver" {
			out = append(out, c)
		}
	}
	return out
}

// healthy retries check until it passes or HealthWait runs out.
func (e *Engine) healthy(ctx context.Context, check func() error) error {
	deadline := e.opt.Now().Add(e.opt.HealthWait)
	for {
		err := check()
		if err == nil || ctx.Err() != nil || e.opt.Now().After(deadline) {
			if err == nil {
				return nil
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(e.opt.Poll):
		}
	}
}

// clusterHealthy checks the API and that every member's node and components are Ready.
func (e *Engine) clusterHealthy(ctx context.Context, members []string) error {
	if err := e.kube.Readyz(ctx); err != nil {
		return fmt.Errorf("API server not ready: %w", err)
	}
	nodes, err := e.kube.Nodes(ctx, "")
	if err != nil {
		return fmt.Errorf("list nodes: %w", err)
	}
	ready := map[string]bool{}
	for _, n := range nodes {
		ready[n.Name] = n.Ready
	}
	for _, m := range members {
		if !ready[m] {
			return fmt.Errorf("node %s is not Ready", m)
		}
		for _, c := range e.components() {
			sp, err := e.kube.StaticPod(ctx, c, m)
			if err != nil {
				return fmt.Errorf("%s: %w", sp.Name, err)
			}
			if !sp.Found || !sp.Ready {
				return fmt.Errorf("%s is not Ready", sp.Name)
			}
		}
	}
	return nil
}

// Preflight is what plan and the first run check before touching anything.
type Preflight struct {
	Members     []string
	Order       []string
	Hosts       map[string]string
	LeaseHolder string
	Nodes       kube.NodeSummary
	Problems    []string
	Notes       []string
}

// Check runs the read-only preflight. Problems are returned, not an error, so plan
// can print all of them at once. j is the run to go on with, or nil for a new one: a
// member it has snapshots of is checked as it was then, not as the run left it.
func (e *Engine) Check(ctx context.Context, j *journal.Journal) (*Preflight, error) {
	p := &Preflight{Hosts: map[string]string{}}
	if err := e.kube.Readyz(ctx); err != nil {
		p.Problems = append(p.Problems, "API server not ready: "+err.Error())
	}
	all, err := e.kube.Nodes(ctx, "")
	if err != nil {
		return nil, fmt.Errorf("list nodes: %w", err)
	}
	p.Nodes = kube.Summarize(all)
	byName := map[string]kube.Node{}
	for _, n := range all {
		byName[n.Name] = n
	}
	if len(e.s.Members.Nodes) > 0 {
		p.Members = append(p.Members, e.s.Members.Nodes...)
	} else {
		cp, err := e.kube.Nodes(ctx, e.s.Members.Selector)
		if err != nil {
			return nil, fmt.Errorf("list control-plane nodes: %w", err)
		}
		for _, n := range cp {
			p.Members = append(p.Members, n.Name)
		}
	}
	if len(p.Members) == 0 {
		p.Problems = append(p.Problems, "no control-plane members found (members.nodes empty and selector "+e.s.Members.Selector+" matched nothing)")
		return p, nil
	}
	if len(p.Members) < 2 {
		p.Problems = append(p.Problems, "only one control-plane member: a restart takes the API down, which this tool exists to avoid")
	}
	isMember := map[string]bool{}
	for _, m := range p.Members {
		isMember[m] = true
	}
	saved := map[string]bool{} // members with original snapshots
	if j != nil {
		for _, n := range j.Started() {
			saved[n] = j.Member(n).NodeClock != nil
			if !isMember[n] {
				p.Problems = append(p.Problems, n+": already started in run "+j.RunID+", so it must stay a member")
			}
			if d := e.s.SnapshotPath(j.RunID); saved[n] && d != j.SnapshotDir {
				p.Problems = append(p.Problems, fmt.Sprintf("%s: its originals are in %s, so snapshotDir cannot change to %s", n, j.SnapshotDir, d))
			}
		}
	}
	if l := e.s.Members.LeaseLast; l != nil {
		h, err := e.kube.LeaseHolder(ctx, *l)
		switch {
		case err != nil:
			p.Problems = append(p.Problems, "read lease "+l.Namespace+"/"+l.Name+": "+err.Error())
		case h == "":
			p.Problems = append(p.Problems, "lease "+l.Namespace+"/"+l.Name+" not found or has no holder; leaseLast would order nothing")
		case !isMember[h]:
			p.Problems = append(p.Problems, fmt.Sprintf("lease %s/%s is held by %q, which is not a member name; leaseLast cannot order it (check members.nodes or the holder identity)", l.Namespace, l.Name, h))
		}
		p.LeaseHolder = h
	}
	p.Order, err = order.Plan(p.Members, e.s.Members.First, e.s.Members.Last, p.LeaseHolder)
	if err != nil {
		p.Problems = append(p.Problems, err.Error())
		return p, nil
	}
	for _, m := range p.Members {
		p.Hosts[m] = e.s.HostFor(m)
		n, ok := byName[m]
		switch {
		case !ok:
			p.Problems = append(p.Problems, m+": not a node in this cluster")
			continue
		case !n.Ready:
			p.Problems = append(p.Problems, m+": node is not Ready")
		}
		for _, c := range e.components() {
			sp, err := e.kube.StaticPod(ctx, c, m)
			switch {
			case err != nil:
				p.Problems = append(p.Problems, sp.Name+": "+err.Error())
			case !sp.Found:
				p.Problems = append(p.Problems, sp.Name+": static pod not found")
			case !sp.Ready:
				p.Problems = append(p.Problems, sp.Name+": not Ready")
			}
		}
	}
	for _, m := range p.Members {
		if err := e.rem.Resolve(ctx, p.Hosts[m]); err != nil {
			p.Problems = append(p.Problems, m+": "+err.Error())
			continue
		}
		var files map[string]string
		if saved[m] {
			files, err = e.readSnapshot(ctx, p.Hosts[m], j.SnapshotDir, j.Member(m), e.paths())
		} else {
			files, err = e.readFiles(ctx, p.Hosts[m], e.paths())
		}
		if err != nil {
			p.Problems = append(p.Problems, m+": "+err.Error())
			continue
		}
		for i := range e.s.Expect.Files {
			fe := &e.s.Expect.Files[i]
			if _, ok := files[fe.Path]; !ok {
				if fe.Change == spec.ChangeUnchanged {
					p.Problems = append(p.Problems, m+": "+fe.Path+": no such file before the apply; if the apply creates it, list it as required")
					continue
				}
				if !saved[m] {
					p.Notes = append(p.Notes, m+": "+fe.Path+" does not exist yet")
				}
			}
			for _, pr := range gate.CheckBefore(fe, files[fe.Path]) {
				p.Problems = append(p.Problems, m+": "+fe.Path+": "+pr)
			}
		}
	}
	return p, nil
}

func (e *Engine) paths() []string {
	out := make([]string, 0, len(e.s.Expect.Files))
	for _, f := range e.s.Expect.Files {
		out = append(out, f.Path)
	}
	return out
}

// manifestDir is where kubeadm and Kubespray put static pods. Every file in it is
// gated, listed in the spec or not.
const manifestDir = "/etc/kubernetes/manifests"

// manifests lists the files in dir that the kubelet would run: it follows symlinks
// and skips dotfiles. A host without dir has none.
func (e *Engine) manifests(ctx context.Context, host, dir string) ([]string, error) {
	q := remote.Quote(dir)
	out, err := e.rem.Shell(ctx, host, fmt.Sprintf("set -eu\nif [ -d %s ]; then find -L %s -maxdepth 1 -type f ! -name '.*'; fi\necho ==END\n", q, q))
	if err != nil {
		return nil, err
	}
	var files []string
	for _, l := range strings.Split(out, "\n") {
		l = strings.TrimRight(l, "\r")
		if l == "==END" {
			sort.Strings(files)
			return files, nil
		}
		if strings.HasPrefix(l, dir+"/") {
			files = append(files, l)
		}
	}
	return nil, fmt.Errorf("list %s on %s: output cut short", dir, host)
}

// union returns a followed by what only b has.
func union(a, b []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, p := range append(append([]string{}, a...), b...) {
		if !seen[p] {
			seen[p] = true
			out = append(out, p)
		}
	}
	return out
}

// readFiles reads whole files from a host, base64-encoded in transit so bytes survive. A
// file that does not exist is left out of the result.
func (e *Engine) readFiles(ctx context.Context, host string, paths []string) (map[string]string, error) {
	f, _, err := e.readFilesMeta(ctx, host, paths)
	return f, err
}

// readFilesMeta also returns each file's modification time in node time.
func (e *Engine) readFilesMeta(ctx context.Context, host string, paths []string) (map[string]string, map[string]time.Time, error) {
	var b strings.Builder
	b.WriteString("set -eu\n")
	for _, p := range paths {
		q := remote.Quote(p)
		fmt.Fprintf(&b, "if [ -e %s ]; then printf '==FILE %%s\\n' %s; printf '==MTIME %%s\\n' \"$(stat -c %%Y %s)\"; base64 -w0 %s 2>/dev/null; printf '\\n==END\\n'; else echo %s; fi\n",
			q, q, q, q, remote.Quote("==ABSENT "+p))
	}
	out, err := e.rem.Shell(ctx, host, b.String())
	if err != nil {
		return nil, nil, err
	}
	return parseFiles(out, paths)
}

func parseFiles(out string, want []string) (map[string]string, map[string]time.Time, error) {
	files, mtimes, absent := map[string]string{}, map[string]time.Time{}, map[string]bool{}
	sc := bufio.NewScanner(strings.NewReader(out))
	sc.Buffer(make([]byte, 64*1024*1024), 64*1024*1024)
	cur, body := "", ""
	for sc.Scan() {
		// raw over SSH runs with a tty: lines end in \r\n.
		l := strings.TrimRight(sc.Text(), "\r")
		switch {
		case strings.HasPrefix(l, "==ABSENT "):
			absent[strings.TrimPrefix(l, "==ABSENT ")] = true
		case strings.HasPrefix(l, "==FILE "):
			cur, body = strings.TrimPrefix(l, "==FILE "), ""
		case strings.HasPrefix(l, "==MTIME ") && cur != "":
			if sec, err := strconv.ParseInt(strings.TrimPrefix(l, "==MTIME "), 10, 64); err == nil {
				mtimes[cur] = time.Unix(sec, 0).UTC()
			}
		case l == "==END" && cur != "":
			raw, err := base64.StdEncoding.DecodeString(strings.TrimSpace(body))
			if err != nil {
				return nil, nil, fmt.Errorf("decode %s: %w", cur, err)
			}
			files[cur] = string(raw)
			cur = ""
		case cur != "":
			body += l
		}
	}
	if err := sc.Err(); err != nil {
		return nil, nil, fmt.Errorf("read remote output: %w", err)
	}
	for _, p := range want {
		if _, ok := files[p]; !ok && !absent[p] {
			return nil, nil, fmt.Errorf("could not read %s", p)
		}
	}
	return files, mtimes, nil
}

// snapName is the snapshot file name for a path.
func snapName(p string) string {
	return strings.ReplaceAll(strings.TrimPrefix(p, "/"), "/", "_") + ".pre"
}

// snapshot returns the node's clock, so the restart check compares node time with
// node time, and when fresh first copies each path. fresh means this run has no
// snapshot of the member yet, so nothing was applied to it: a copy that differs from
// the file is another run's and is refused. Later attempts never copy, because the
// files may already carry the change. absent lists the paths that do not exist yet,
// which only a file the spec lets change may do.
func (e *Engine) snapshot(ctx context.Context, host, dir string, paths []string, fresh bool) (clock time.Time, absent []string, err error) {
	mayBeNew := map[string]bool{}
	for _, f := range e.s.Expect.Files {
		mayBeNew[f.Path] = f.Change != spec.ChangeUnchanged
	}
	var b strings.Builder
	fmt.Fprintf(&b, "set -eu\nD=%s\nmkdir -p \"$D\"\nchmod 700 \"$D\"\n", remote.Quote(dir))
	for _, p := range paths {
		d := dir + "/" + snapName(p)
		qp, qd, tmp := remote.Quote(p), remote.Quote(d), remote.Quote(d+".tmp")
		if fresh {
			fmt.Fprintf(&b, "if [ -e %s ]; then cmp -s %s %s || { echo %s; exit 3; }\n", qd, qp, qd, remote.Quote("STALE_SNAPSHOT "+d))
			if mayBeNew[p] {
				fmt.Fprintf(&b, "elif [ ! -e %s ]; then echo %s\n", qp, remote.Quote("ABSENT "+p))
			}
			fmt.Fprintf(&b, "else cp -p %s %s; mv %s %s; fi\n", qp, tmp, tmp, qd)
		} else {
			fmt.Fprintf(&b, "[ ! -e %s ] || cmp -s %s %s || echo %s\n", qd, qp, qd, remote.Quote("CHANGED_SINCE_SNAPSHOT "+p))
		}
	}
	b.WriteString("echo \"NODECLOCK $(date -u +%s)\"\n")
	out, err := e.rem.Shell(ctx, host, b.String())
	if strings.Contains(out, "STALE_SNAPSHOT ") {
		return clock, nil, fmt.Errorf("%s already has a snapshot from another run in %s; move it aside, then rerun with --retry-failed", host, dir)
	}
	if err != nil {
		return clock, nil, err
	}
	for _, l := range strings.Split(out, "\n") {
		l = strings.TrimRight(l, "\r")
		if strings.HasPrefix(l, "NODECLOCK ") {
			sec, err := strconv.ParseInt(strings.TrimSpace(strings.TrimPrefix(l, "NODECLOCK ")), 10, 64)
			if err == nil {
				clock = time.Unix(sec, 0).UTC()
			}
		}
		if strings.HasPrefix(l, "ABSENT ") {
			absent = append(absent, strings.TrimPrefix(l, "ABSENT "))
		}
		if strings.HasPrefix(l, "CHANGED_SINCE_SNAPSHOT ") {
			e.logf("note: %s differs from its snapshot on %s (a retry after a partial apply)", strings.TrimPrefix(l, "CHANGED_SINCE_SNAPSHOT "), host)
		}
	}
	if clock.IsZero() {
		return clock, nil, fmt.Errorf("snapshot on %s: no node clock in output", host)
	}
	return clock, absent, nil
}

// absentBefore reports whether path did not exist at m's first snapshot. That snapshot
// covered every manifest, so one it does not mention was not there, even if the spec did
// not list it yet.
func absentBefore(m *journal.Member, path string) bool {
	if slices.Contains(m.Absent, path) {
		return true
	}
	name := filepath.Base(path)
	return m.Files != nil && path == manifestDir+"/"+name && !strings.HasPrefix(name, ".") && !slices.Contains(m.Files, path)
}

// Plan prints the preflight and what run would do, changing nothing.
func (e *Engine) Plan(ctx context.Context) error {
	j, err := e.openRun(ctx)
	if err != nil {
		return err
	}
	p, err := e.Check(ctx, j)
	if err != nil {
		return err
	}
	runID := e.s.RunID(e.opt.Now())
	if j != nil {
		runID = j.RunID
	}
	e.printPlan(p, runID)
	if len(p.Problems) > 0 {
		return fail(ExitGate, "preflight found %d problem(s)", len(p.Problems))
	}
	return nil
}

func (e *Engine) printPlan(p *Preflight, runID string) {
	w := e.opt.Log
	fmt.Fprintf(w, "run %s (%s)\n", runID, e.s.Name)
	fmt.Fprintf(w, "nodes: %s\n", p.Nodes)
	if e.s.Members.LeaseLast != nil {
		fmt.Fprintf(w, "lease %s/%s holder: %q (goes last)\n", e.s.Members.LeaseLast.Namespace, e.s.Members.LeaseLast.Name, p.LeaseHolder)
	}
	fmt.Fprintf(w, "snapshot dir on each member: %s\n", e.s.SnapshotPath(runID))
	fmt.Fprintf(w, "hold between members: %s\n", e.s.Hold.Mode)
	fmt.Fprintf(w, "order:\n")
	watch := e.watchSet(p.Order)
	for i, m := range p.Order {
		vars := map[string]string{"node": m, "host": p.Hosts[m], "run": runID}
		tag := ""
		if watch[m] {
			tag = "  [watched]"
		}
		fmt.Fprintf(w, "  %d. %s (host %s)%s\n     apply: %s\n", i+1, m, p.Hosts[m], tag, strings.Join(spec.Expand(e.s.Apply.Argv, vars), " "))
	}
	fmt.Fprintf(w, "gate:\n")
	for _, f := range e.s.Expect.Files {
		s := "  " + f.Path + ": " + f.Change
		if len(f.Allow) > 0 {
			s += ", allowed lines " + strings.Join(f.Allow, " | ")
		} else if f.Change != spec.ChangeUnchanged && f.SHA256 == "" {
			s += ", any line may change"
		}
		if f.Count != nil {
			s += fmt.Sprintf(", count %q", f.Count.Pattern)
			if f.Count.Before != nil {
				s += fmt.Sprintf(" before=%d", *f.Count.Before)
			}
			if f.Count.After != nil {
				s += fmt.Sprintf(" after=%d", *f.Count.After)
			}
		}
		fmt.Fprintln(w, s)
	}
	fmt.Fprintf(w, "  every other file in %s: unchanged\n", manifestDir)
	if len(e.s.Expect.Restart) > 0 {
		fmt.Fprintf(w, "  must restart: %s\n", strings.Join(e.s.Expect.Restart, ", "))
	}
	for _, n := range p.Notes {
		fmt.Fprintln(w, "  note: "+n)
	}
	if len(p.Problems) == 0 {
		fmt.Fprintln(w, "preflight: ok")
		return
	}
	fmt.Fprintln(w, "preflight problems:")
	for _, pr := range p.Problems {
		fmt.Fprintln(w, "  - "+pr)
	}
}

func (e *Engine) watchSet(order []string) map[string]bool {
	set := map[string]bool{}
	for _, w := range e.s.Watch.Nodes {
		switch w {
		case "last":
			if len(order) > 0 {
				set[order[len(order)-1]] = true
			}
		case "all":
			for _, m := range order {
				set[m] = true
			}
		default:
			set[w] = true
		}
	}
	return set
}

// openRun returns the run to go on with: this spec's newest unfinished one, or the one
// named by Resume. nil means start a new run, which is refused while another run is
// part-way: it would take the files that run changed for the originals. A journal that
// cannot be read may be such a run, so it blocks too. Runs on other clusters do not
// count; one that does not record its cluster does.
func (e *Engine) openRun(ctx context.Context) (*journal.Journal, error) {
	all, err := journal.List(e.opt.StateDir)
	if err != nil {
		return nil, fail(ExitError, "cannot tell whether an earlier run is unfinished: %v; repair the file, or check the members and move it out of %s. "+
			"If it is from another cluster, use another --state for this one", err, e.opt.StateDir)
	}
	var runs []*journal.Journal
	here := ""
	for _, j := range all {
		if j.Done == nil && j.Cluster != "" {
			if here == "" {
				err := e.healthy(ctx, func() (err error) { here, err = e.kube.ClusterID(ctx); return err })
				if err != nil {
					return nil, fail(ExitError, "cannot tell whether unfinished run %s is on this cluster: %v; if it is not, use another --state for this one", j.RunID, err)
				}
			}
			if j.Cluster != here {
				if j.RunID == e.opt.Resume {
					return nil, fail(ExitGate, "run %s is on another cluster (see kube in %s)", j.RunID, j.SpecPath)
				}
				continue
			}
		}
		runs = append(runs, j)
	}
	var open *journal.Journal
	for _, j := range runs {
		mine := j.SpecSHA256 == e.s.Hash
		if e.opt.Resume != "" {
			mine = j.RunID == e.opt.Resume
		}
		if mine && j.Done == nil && e.inPlace(j) {
			open = j
		}
	}
	if e.opt.Resume != "" && open == nil {
		path := journal.Path(e.opt.StateDir, e.opt.Resume)
		if j, _ := journal.Load(path); j != nil {
			return nil, fail(ExitGate, "run %s is finished; leave out --resume to start a new run", e.opt.Resume)
		}
		return nil, fail(ExitError, "no journal for run %s (%s)", e.opt.Resume, path)
	}
	for _, j := range runs {
		if started := j.Started(); j != open && j.Done == nil && len(started) > 0 {
			other := ""
			if j.Cluster == "" {
				other = ". It does not record its cluster (an older version did not); if that is not this one, use another --state here"
			}
			return nil, fail(ExitGate, "run %s (spec %s) is unfinished and already started %s; a new run would take the files it changed for the originals. "+
				"To go on with that run under this spec, add --resume %s. If you finished it or rolled it back by hand, move %s to %s%s",
				j.RunID, j.SpecPath, strings.Join(started, ", "), j.RunID, j.File(), filepath.Join(e.opt.StateDir, "archive"), other)
		}
	}
	return open, nil
}

// inPlace reports whether j has its own file name. A renamed journal, or a copy such as
// a saved `report --json`, may be out of date and is never resumed from.
func (e *Engine) inPlace(j *journal.Journal) bool {
	return j.File() == journal.Path(e.opt.StateDir, j.RunID)
}

// lock holds an exclusive lock on the state directory for the whole run, so two
// invocations (a person and a CI retry, say) cannot work on the same rollout at once.
func (e *Engine) lock() (func(), error) {
	if err := os.MkdirAll(e.opt.StateDir, 0o700); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(e.opt.StateDir, ".lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, fail(ExitError, "another planestep run holds %s; wait for it or stop it", f.Name())
	}
	return func() { _ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN); f.Close() }, nil
}

// Run applies the spec to the next pending members until done, held or failed.
func (e *Engine) Run(ctx context.Context) error {
	err := e.runOnce(ctx)
	if err != nil && ctx.Err() != nil && !strings.Contains(err.Error(), "interrupted") {
		return fail(ExitError, "interrupted: %v", err)
	}
	return err
}

func (e *Engine) runOnce(ctx context.Context) error {
	unlock, err := e.lock()
	if err != nil {
		return err
	}
	defer unlock()
	j, err := e.openRun(ctx)
	if err != nil {
		return err
	}
	e.cur = j
	if e.opt.Start != nil {
		if err := e.opt.Start(ctx); err != nil {
			return err
		}
	}
	if j == nil || j.SpecSHA256 != e.s.Hash {
		p, err := e.Check(ctx, j)
		if err != nil {
			return err
		}
		now := e.opt.Now().UTC()
		runID := e.s.RunID(now)
		if j != nil {
			runID = j.RunID
		}
		e.printPlan(p, runID)
		if len(p.Problems) > 0 {
			return fail(ExitGate, "preflight found %d problem(s); nothing was changed", len(p.Problems))
		}
		if j == nil {
			j = journal.New(journal.Path(e.opt.StateDir, runID))
			j.RunID, j.Created, j.Before = runID, now, p.Nodes
			if j.Cluster, err = e.kube.ClusterID(ctx); err != nil {
				e.logf("note: cannot identify the cluster (%v); until this run is done it blocks runs on any cluster with this state directory", err)
			}
		} else {
			e.logf("run %s goes on under the edited spec, from the first member", runID)
			j.SpecEdits = append(j.SpecEdits, journal.SpecEdit{At: now, From: j.SpecSHA256})
			j.Prepared = nil
		}
		j.Name, j.SpecPath, j.SpecSHA256 = e.s.Name, e.s.Path, e.s.Hash
		j.SnapshotDir, j.LeaseHolder = e.s.SnapshotPath(runID), p.LeaseHolder
		var members []*journal.Member
		for _, n := range p.Order {
			m := &journal.Member{Node: n, Host: p.Hosts[n], State: journal.StatePending}
			if old := j.Member(n); old != nil {
				m.Started, m.NodeClock, m.Files, m.Absent = old.Started, old.NodeClock, old.Files, old.Absent
			}
			members = append(members, m)
		}
		j.Members = members
		if err := j.Save(); err != nil {
			return err
		}
		e.cur = j
		e.event(j, nil, "preflight-ok", "preflight passed; journal "+j.File())
	} else {
		e.logf("resuming run %s from %s", j.RunID, j.File())
		if err := e.checkLeaseOnResume(ctx, j); err != nil {
			return err
		}
	}

	if e.s.Prepare != nil && j.Prepared == nil {
		if e.opt.BeforeMember != nil && j.Next() != nil {
			if err := e.opt.BeforeMember(ctx, j, j.Next()); err != nil {
				msg := fmt.Sprintf("held before prepare: %v", err)
				e.logf("%s", msg)
				e.event(j, j.Next(), "held", msg)
				return fail(ExitHeld, "%s", msg)
			}
		}
		e.logf("prepare: %s", strings.Join(e.s.Prepare.Argv, " "))
		if err := e.command(ctx, *e.s.Prepare, map[string]string{"run": j.RunID}, filepath.Join(e.opt.StateDir, j.RunID+"-prepare.log")); err != nil {
			return fail(ExitError, "prepare failed: %v", err)
		}
		t := e.opt.Now().UTC()
		j.Prepared = &t
		if err := j.Save(); err != nil {
			return err
		}
	}

	order := make([]string, len(j.Members))
	for i, m := range j.Members {
		order[i] = m.Node
	}
	watch := e.watchSet(order)
	for {
		m := j.Next()
		if m == nil {
			t := e.opt.Now().UTC()
			j.Done = &t
			if err := j.Save(); err != nil {
				return err
			}
			e.logf("all %d members done", len(j.Members))
			e.event(j, nil, "done", fmt.Sprintf("all %d members done", len(j.Members)))
			return nil
		}
		if m.State == journal.StateFailed && !e.opt.RetryFailed {
			return fail(ExitGate, "%s failed earlier (%s); fix it, then rerun with --retry-failed, or with --resume %s if you edit the spec", m.Node, m.Error, j.RunID)
		}
		if e.opt.BeforeMember != nil {
			if err := e.opt.BeforeMember(ctx, j, m); err != nil {
				msg := fmt.Sprintf("held before %s: %v", m.Node, err)
				e.logf("%s", msg)
				e.event(j, m, "held", msg)
				return fail(ExitHeld, "%s", msg)
			}
		}
		if err := e.member(ctx, j, m, watch[m.Node]); err != nil {
			return err
		}
		next := j.Next()
		if next == nil {
			continue
		}
		if err := e.hold(ctx, j, m, next); err != nil {
			return err
		}
	}
}

// PartWay reports whether Run left its run unfinished with a member started, however it
// stopped: nothing else may change the control plane until it is finished or undone.
func (e *Engine) PartWay() bool {
	return e.cur != nil && e.cur.Done == nil && len(e.cur.Started()) > 0
}

// checkLeaseOnResume re-reads the lease: if it moved to a pending member that is not
// the last one, that member would be restarted while it serves the VIP.
func (e *Engine) checkLeaseOnResume(ctx context.Context, j *journal.Journal) error {
	l := e.s.Members.LeaseLast
	if l == nil {
		return nil
	}
	h, err := e.kube.LeaseHolder(ctx, *l)
	if err != nil {
		return fail(ExitGate, "read lease %s/%s: %v", l.Namespace, l.Name, err)
	}
	var pending []string
	for _, m := range j.Members {
		if m.State != journal.StateDone {
			pending = append(pending, m.Node)
		}
	}
	for i, n := range pending {
		if n == h && i != len(pending)-1 {
			return fail(ExitGate, "lease %s/%s moved to %s, which is not the last pending member (pending: %s); wait for it to move back",
				l.Namespace, l.Name, h, strings.Join(pending, ", "))
		}
	}
	return nil
}

func (e *Engine) hold(ctx context.Context, j *journal.Journal, done, next *journal.Member) error {
	msg := fmt.Sprintf("%s done; next is %s", done.Node, next.Node)
	switch e.s.Hold.Mode {
	case spec.HoldNone:
		return nil
	case spec.HoldExit:
		e.logf("held: %s. Rerun the same command to continue.", msg)
		e.event(j, next, "held", msg)
		return fail(ExitHeld, "held before %s", next.Node)
	case spec.HoldPrompt:
		fmt.Fprintf(e.opt.Log, "%s. Continue with %s? [y/N] ", msg, next.Node)
		line, _ := bufio.NewReader(e.opt.Stdin).ReadString('\n')
		if strings.TrimSpace(strings.ToLower(line)) == "y" {
			return nil
		}
		e.event(j, next, "held", msg)
		return fail(ExitHeld, "held before %s", next.Node)
	case spec.HoldCommand:
		vars := map[string]string{"run": j.RunID, "node": next.Node, "host": next.Host, "prev": done.Node}
		c := *e.s.Hold.Command
		c.Env = mergeEnv(c.Env, map[string]string{"PLANESTEP_RUN": j.RunID, "PLANESTEP_NEXT": next.Node, "PLANESTEP_PREV": done.Node})
		if err := e.command(ctx, c, vars, ""); err != nil {
			e.logf("held: hold command said no (%v)", err)
			e.event(j, next, "held", msg+"; hold command: "+err.Error())
			return fail(ExitHeld, "held before %s", next.Node)
		}
		return nil
	}
	return fail(ExitError, "unknown hold mode %q", e.s.Hold.Mode)
}

func mergeEnv(a, b map[string]string) map[string]string {
	out := map[string]string{}
	for k, v := range a {
		out[k] = v
	}
	for k, v := range b {
		out[k] = v
	}
	return out
}

// member runs one member end to end and records the outcome.
func (e *Engine) member(ctx context.Context, j *journal.Journal, m *journal.Member, watched bool) error {
	prev := m.State
	failMember := func(code int, f string, a ...any) error {
		m.State = journal.StateFailed
		m.Error = fmt.Sprintf(f, a...)
		t := e.opt.Now().UTC()
		m.Finished = &t
		_ = j.Save()
		e.logf("FAILED %s: %s", m.Node, m.Error)
		e.event(j, m, "member-failed", m.Error)
		return fail(code, "%s: %s", m.Node, m.Error)
	}
	// An interrupt leaves the member running: the next run resumes it with the same
	// snapshot and clock instead of calling a half-applied node failed.
	interrupted := func(step string) error {
		_ = j.Save()
		e.logf("interrupted %s during %s; rerun the same command to resume", m.Node, step)
		e.event(j, m, "member-interrupted", "interrupted during "+step)
		return fail(ExitError, "%s: interrupted during %s", m.Node, step)
	}

	// The cluster must be healthy before each member, not only before the first. A
	// member being resumed may be mid-restart itself, so only the others count then.
	var others []string
	for _, o := range j.Members {
		if o.Node != m.Node || prev == journal.StatePending {
			others = append(others, o.Node)
		}
	}
	if err := e.healthy(ctx, func() error { return e.clusterHealthy(ctx, others) }); err != nil {
		if ctx.Err() != nil {
			return fail(ExitError, "interrupted before %s", m.Node)
		}
		e.event(j, m, "held", "unhealthy before "+m.Node+": "+err.Error())
		return fail(ExitGate, "not starting %s, the cluster is not healthy: %v", m.Node, err)
	}

	now := e.opt.Now().UTC()
	m.State, m.Started, m.Error, m.Finished, m.Gate = journal.StateRunning, &now, "", nil, nil
	if err := j.Save(); err != nil {
		return err
	}
	e.logf("== %s (host %s)", m.Node, m.Host)
	e.event(j, m, "member-start", "starting "+m.Node)

	fresh := m.NodeClock == nil
	had := m.Files
	listedOnly := !fresh && had == nil
	if listedOnly {
		e.logf("note: %s was started by an older version, which saved only the files the spec lists; its other manifests are not checked", m.Node)
	}
	if fresh {
		var err error
		if had, err = e.manifests(ctx, m.Host, manifestDir); err != nil {
			if ctx.Err() != nil {
				return interrupted("snapshot")
			}
			return failMember(ExitError, "list manifests: %v", err)
		}
		if len(had) == 0 {
			e.logf("note: no files in %s on %s; only the files listed in the spec are checked", manifestDir, m.Host)
		}
	}
	paths := union(e.paths(), had)
	clock, absent, err := e.snapshot(ctx, m.Host, j.SnapshotDir, paths, fresh)
	if err != nil {
		if ctx.Err() != nil {
			return interrupted("snapshot")
		}
		return failMember(ExitError, "snapshot: %v", err)
	}
	// Keep the first attempt's clock as a floor; the real restart bar is the last
	// write to a changed file (see restartSince). It also records that the originals
	// are in place, so it must reach the disk before anything is applied.
	if fresh {
		m.NodeClock, m.Files, m.Absent = &clock, paths, absent
		if err := j.Save(); err != nil {
			return err
		}
	}
	before, err := e.readSnapshot(ctx, m.Host, j.SnapshotDir, m, paths)
	if err != nil {
		if ctx.Err() != nil {
			return interrupted("snapshot")
		}
		return failMember(ExitError, "read snapshot: %v", err)
	}
	for i := range e.s.Expect.Files {
		fe := &e.s.Expect.Files[i]
		if pr := gate.CheckBefore(fe, before[fe.Path]); len(pr) > 0 {
			return failMember(ExitGate, "%s before the apply: %s", fe.Path, strings.Join(pr, "; "))
		}
	}

	var stopWatch func() []journal.WatchSample
	if watched {
		stopWatch = e.watch(ctx)
	}
	stop := func() {
		if stopWatch != nil {
			m.Watch = stopWatch()
			stopWatch = nil
		}
	}
	defer stop()

	logPath := filepath.Join(e.opt.StateDir, j.RunID+"-"+m.Node+".log")
	m.ApplyLog = logPath
	_ = j.Save()
	vars := map[string]string{"node": m.Node, "host": m.Host, "run": j.RunID}
	e.logf("apply: %s (log %s)", strings.Join(spec.Expand(e.s.Apply.Argv, vars), " "), logPath)
	// Without a gate result, look for manifests the apply left behind: there is no
	// snapshot of them to copy back. ctx may be cancelled by now.
	leftBehind := func() string {
		c, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		has, err := e.manifests(c, m.Host, manifestDir)
		if err != nil {
			return fmt.Sprintf("; could not check %s for new files: %v", manifestDir, err)
		}
		for _, p := range has {
			if absentBefore(m, p) {
				m.Absent = union(m.Absent, []string{p})
			}
		}
		return removeToRollBack(m.Absent)
	}
	if err := e.command(ctx, e.s.Apply, vars, logPath); err != nil {
		stop()
		if ctx.Err() != nil {
			return interrupted("apply" + leftBehind())
		}
		return failMember(ExitError, "apply failed: %v (log %s)%s", err, logPath, leftBehind())
	}

	var after map[string]string
	var mtimes map[string]time.Time
	if !listedOnly {
		var has []string
		has, err = e.manifests(ctx, m.Host, manifestDir)
		paths = union(paths, has)
	}
	if err == nil {
		after, mtimes, err = e.readFilesMeta(ctx, m.Host, paths)
	}
	if err != nil {
		stop()
		if ctx.Err() != nil {
			return interrupted("verify" + leftBehind())
		}
		return failMember(ExitError, "read files after the apply: %v%s", err, leftBehind())
	}
	var g gate.Result
	for i := range e.s.Expect.Files {
		fe := &e.s.Expect.Files[i]
		g.Files = append(g.Files, gate.CheckIn(fe, before, after))
	}
	for _, p := range paths[len(e.s.Expect.Files):] { // the listed files come first
		g.Files = append(g.Files, gate.CheckIn(&spec.FileExpect{Path: p, Change: spec.ChangeUnchanged}, before, after))
	}
	m.Gate = &g
	for _, l := range g.Summary() {
		e.logf("gate: %s", l)
	}
	if !g.OK() {
		stop()
		return failMember(ExitGate, "gate refused: %s. Snapshots of the originals are in %s on %s%s",
			strings.Join(g.Problems(), "; "), j.SnapshotDir, m.Host, removeToRollBack(g.Created()))
	}

	since := restartSince(*m.NodeClock, g, mtimes)
	m.Restarted = map[string]time.Time{}
	for _, c := range e.s.Expect.Restart {
		sp, err := e.waitRestart(ctx, c, m.Node, since)
		if err != nil {
			stop()
			if ctx.Err() != nil {
				return interrupted("restart check")
			}
			return failMember(ExitGate, "%v", err)
		}
		m.Restarted[c] = sp.StartedAt
		e.logf("restart: %s started %s, Ready", sp.Name, sp.StartedAt.Format(time.RFC3339))
	}
	all := make([]string, 0, len(j.Members))
	for _, o := range j.Members {
		all = append(all, o.Node)
	}
	if err := e.healthy(ctx, func() error { return e.clusterHealthy(ctx, all) }); err != nil {
		stop()
		if ctx.Err() != nil {
			return interrupted("health check")
		}
		return failMember(ExitGate, "not healthy after the apply: %v", err)
	}
	if stopWatch != nil {
		stop()
		went, note := watchVerdict(j.Before, m.Watch)
		if note != "" {
			e.logf("watch: %s", note)
		} else {
			e.logf("watch: %d samples, no node changed state", len(m.Watch))
		}
		if len(went) > 0 && e.s.Watch.FailOnNotReady {
			return failMember(ExitGate, "watch: node(s) went NotReady during the apply: %s", strings.Join(went, ", "))
		}
	}
	t := e.opt.Now().UTC()
	m.State, m.Finished = journal.StateDone, &t
	if err := j.Save(); err != nil {
		return err
	}
	e.event(j, m, "member-done", strings.Join(g.Summary(), "; "))
	return nil
}

// removeToRollBack is the end of an error that leaves files the snapshots cannot undo.
func removeToRollBack(created []string) string {
	if len(created) == 0 {
		return ""
	}
	return "; " + strings.Join(created, ", ") + " did not exist before: to roll back, remove it"
}

// restartSince is the time a restart must come after for the new config to be live:
// the later of the first attempt's node clock and the last write to any file that
// changed. A process started before the final write may hold the old config.
func restartSince(clock time.Time, g gate.Result, mtimes map[string]time.Time) time.Time {
	since := clock
	for _, f := range g.Files {
		if f.Changed && mtimes[f.Path].After(since) {
			since = mtimes[f.Path]
		}
	}
	return since
}

// readSnapshot returns m's originals, without the files that did not exist then.
func (e *Engine) readSnapshot(ctx context.Context, host, dir string, m *journal.Member, paths []string) (map[string]string, error) {
	snap := make([]string, 0, len(paths))
	for _, p := range paths {
		if !absentBefore(m, p) {
			snap = append(snap, dir+"/"+snapName(p))
		}
	}
	raw, err := e.readFiles(ctx, host, snap)
	if err != nil {
		return nil, err
	}
	out := map[string]string{}
	var lost []string
	for _, p := range paths {
		if c, ok := raw[dir+"/"+snapName(p)]; ok {
			out[p] = c
		} else if !absentBefore(m, p) {
			lost = append(lost, dir+"/"+snapName(p))
		}
	}
	if len(lost) > 0 {
		return nil, fmt.Errorf("no copy from before the first apply of %s on %s; to go on, put the original there, or an empty file if there was none", strings.Join(lost, ", "), host)
	}
	return out, nil
}

// waitRestart waits until the component's static pod started after since (node
// time) and is Ready. A manifest that did not change still counts only if the pod
// restarted: a policy-only change must be picked up by a fresh process.
func (e *Engine) waitRestart(ctx context.Context, component, node string, since time.Time) (kube.StaticPod, error) {
	deadline := e.opt.Now().Add(e.s.Expect.RestartTimeout.Duration)
	var last kube.StaticPod
	for {
		sp, err := e.kube.StaticPod(ctx, component, node)
		if err == nil {
			last = sp
			if sp.Found && sp.Ready && !sp.StartedAt.Before(since) {
				return sp, nil
			}
		}
		if e.opt.Now().After(deadline) {
			state := "not found"
			if last.Found {
				state = fmt.Sprintf("ready=%v started %s", last.Ready, last.StartedAt.Format(time.RFC3339))
			}
			return last, fmt.Errorf("%s did not restart and become Ready within %s (needed a start at or after %s node time, the last config write; pod %s)",
				component+"-"+node, e.s.Expect.RestartTimeout.Duration, since.Format(time.RFC3339), state)
		}
		select {
		case <-ctx.Done():
			return last, ctx.Err()
		case <-time.After(e.opt.Poll):
		}
	}
}

// watch samples node readiness and the lease holder until the returned func is
// called. The first sample is taken before it returns and the last one on stop, so an
// apply shorter than the interval still has a before and an after.
func (e *Engine) watch(parent context.Context) func() []journal.WatchSample {
	ctx, cancel := context.WithCancel(parent)
	var mu sync.Mutex
	var samples []journal.WatchSample
	done := make(chan struct{})
	sample := func(ctx context.Context) {
		s := journal.WatchSample{At: e.opt.Now().UTC()}
		ns, err := e.kube.Nodes(ctx, "")
		if err != nil {
			s.Err = err.Error()
		} else {
			s.Nodes = kube.Summarize(ns)
		}
		if e.s.Members.LeaseLast != nil {
			s.LeaseHolder, _ = e.kube.LeaseHolder(ctx, *e.s.Members.LeaseLast)
		}
		if ctx.Err() != nil {
			return // cut short, not a real reading
		}
		mu.Lock()
		samples = append(samples, s)
		mu.Unlock()
	}
	sample(ctx)
	go func() {
		defer close(done)
		t := time.NewTicker(e.s.Watch.Interval.Duration)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				sample(ctx)
			}
		}
	}()
	return func() []journal.WatchSample {
		cancel()
		<-done
		sample(parent)
		mu.Lock()
		defer mu.Unlock()
		return samples
	}
}

// watchVerdict returns the nodes that went NotReady during the watch, against the
// watch's own first sample (the run's start if that one was unreadable: a later sample
// may already show the damage), plus a note for the log. Unreadable samples go in the
// note only: they are not a node failure.
func watchVerdict(before kube.NodeSummary, samples []journal.WatchSample) ([]string, string) {
	base := before.NotReadyNames
	if len(samples) > 0 && samples[0].Err == "" {
		base = samples[0].Nodes.NotReadyNames
	}
	was := map[string]bool{}
	for _, n := range base {
		was[n] = true
	}
	went := map[string]bool{}
	errs := 0
	for _, s := range samples {
		if s.Err != "" {
			errs++
			continue
		}
		for _, n := range s.Nodes.NotReadyNames {
			if !was[n] {
				went[n] = true
			}
		}
	}
	names := make([]string, 0, len(went))
	for n := range went {
		names = append(names, n)
	}
	sort.Strings(names)
	var parts []string
	if len(names) > 0 {
		parts = append(parts, fmt.Sprintf("%d node(s) went NotReady during the apply: %s", len(names), strings.Join(names, ", ")))
	}
	if errs > 0 {
		parts = append(parts, fmt.Sprintf("%d of %d samples could not read nodes (API briefly unreachable)", errs, len(samples)))
	}
	return names, strings.Join(parts, "; ")
}

// command runs a configured command with {{vars}} expanded, streaming to logPath.
func (e *Engine) command(ctx context.Context, c spec.Command, vars map[string]string, logPath string) error {
	var cancel context.CancelFunc
	if c.Timeout.Duration > 0 {
		ctx, cancel = context.WithTimeout(ctx, c.Timeout.Duration)
	} else {
		ctx, cancel = context.WithCancel(ctx)
	}
	defer cancel()
	cmd := execx.Cmd{Argv: spec.Expand(c.Argv, vars), Dir: c.Dir, Env: c.Env}
	if logPath != "" {
		if err := os.MkdirAll(filepath.Dir(logPath), 0o700); err != nil {
			return err
		}
		f, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
		if err != nil {
			return err
		}
		defer f.Close()
		cmd.Stream = f
	}
	_, err := e.run.Run(ctx, cmd)
	return err
}

// event sends one JSON line to the event hook. Failures are logged only.
func (e *Engine) event(j *journal.Journal, m *journal.Member, kind, msg string) {
	if e.opt.OnEvent != nil {
		e.opt.OnEvent(kind, j, m, msg)
	}
	if e.s.Hooks.Event == nil {
		return
	}
	ev := map[string]any{"event": kind, "run": j.RunID, "name": j.Name, "time": e.opt.Now().UTC(), "message": msg}
	if m != nil {
		ev["node"], ev["host"] = m.Node, m.Host
		if m.Gate != nil {
			ev["gate"] = m.Gate.Summary()
		}
	}
	b, _ := json.Marshal(ev)
	c := *e.s.Hooks.Event
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := execx.Cmd{Argv: spec.Expand(c.Argv, map[string]string{"run": j.RunID}), Dir: c.Dir, Env: c.Env, Stdin: append(b, '\n')}
	if _, err := e.run.Run(ctx, cmd); err != nil {
		e.logf("event hook failed (%s): %v", kind, err)
	}
}

// Journal returns the newest journal for this spec, finished or not.
func (e *Engine) Journal() (*journal.Journal, error) {
	runs, err := journal.List(e.opt.StateDir)
	for i := len(runs) - 1; i >= 0; i-- {
		if runs[i].SpecSHA256 == e.s.Hash && e.inPlace(runs[i]) {
			return runs[i], nil
		}
	}
	if err != nil {
		return nil, err
	}
	return nil, fmt.Errorf("no journal for this spec under %s", e.opt.StateDir)
}

// Remote exposes the remote runner for measure.
func (e *Engine) Remote() remote.Remote { return e.rem }
