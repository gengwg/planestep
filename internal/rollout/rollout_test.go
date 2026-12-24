package rollout

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gengwg/planestep/internal/execx"
	"github.com/gengwg/planestep/internal/journal"
	"github.com/gengwg/planestep/internal/kube"
	"github.com/gengwg/planestep/internal/report"
	"github.com/gengwg/planestep/internal/spec"
)

const manifestPath = "/etc/kubernetes/manifests/kube-apiserver.yaml"
const policyPath = "/etc/kubernetes/audit-policy.yaml"
const etcdPath = "/etc/kubernetes/manifests/etcd.yaml" // on every member, not in the spec

// sim is a three-member cluster with files per host and apiserver start times.
type sim struct {
	mu         sync.Mutex
	files      map[string]map[string]string // host -> path -> content
	started    map[string]time.Time         // node -> apiserver start
	mtimes     map[string]time.Time         // host+path -> last write
	holder     string
	notReady   map[string]bool
	readyzFail int                 // fail this many readyz calls
	hosts      map[string][]string // --list-hosts answers; default the host itself
	// apply behaviour
	applyEdit    func(host, path, content string) string
	applyRestart bool
	applied      []string
	events       []map[string]any
}

func newSim() *sim {
	s := &sim{files: map[string]map[string]string{}, started: map[string]time.Time{}, mtimes: map[string]time.Time{}, holder: "cp-a", applyRestart: true, notReady: map[string]bool{}, hosts: map[string][]string{}}
	for _, n := range []string{"cp-a", "cp-b", "cp-c"} {
		s.files[n] = map[string]string{
			manifestPath: "    - kube-apiserver\n    - --audit-log-maxbackup=10\n    - --etcd-certfile=/pki/" + n + ".pem\n",
			policyPath:   "rules:\n  - level: Metadata\n  - level: None\n",
			etcdPath:     "    - etcd\n    - --quota-backend-bytes=2147483648\n",
		}
		s.started[n] = time.Now().Add(-48 * time.Hour)
	}
	s.applyEdit = func(host, path, c string) string {
		switch path {
		case manifestPath:
			return strings.Replace(c, "maxbackup=10", "maxbackup=30", 1)
		case policyPath:
			if strings.Contains(c, "level: Request") {
				return c // templating is idempotent
			}
			return strings.Replace(c, "  - level: None\n", "  - level: Request\n  - level: None\n", 1)
		}
		return c
	}
	return s
}

var fileRe = regexp.MustCompile(`printf '==FILE %s\\n' '([^']+)'`)
var copyRe = regexp.MustCompile(`cp -p '([^']+)' '([^']+)\.tmp'`)

func (s *sim) run(c execx.Cmd) (execx.Result, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ok := func(out string) (execx.Result, error) { return execx.Result{Stdout: []byte(out)}, nil }
	switch c.Argv[0] {
	case "kubectl":
		args := strings.Join(c.Argv, " ")
		switch {
		case strings.Contains(args, "/readyz"):
			if s.readyzFail > 0 {
				s.readyzFail--
				return execx.Result{ExitCode: 1}, fmt.Errorf("readyz: connection refused")
			}
			return ok("ok")
		case strings.Contains(args, "get nodes"):
			sel := strings.Contains(args, "-l ")
			return ok(s.nodesJSON(sel))
		case strings.Contains(args, "get lease"):
			return ok(s.holder)
		case strings.Contains(args, "get pod"):
			name := c.Argv[len(c.Argv)-4]
			node := strings.TrimPrefix(name, "kube-apiserver-")
			st, found := s.started[node]
			if !found {
				return ok("")
			}
			return ok(fmt.Sprintf(`{"status":{"containerStatuses":[{"ready":true,"state":{"running":{"startedAt":%q}}}]}}`, st.UTC().Format(time.RFC3339)))
		}
	case "ansible":
		host := c.Argv[3]
		if c.Argv[4] == "--list-hosts" {
			hs, set := s.hosts[host]
			if !set {
				hs = []string{host}
			}
			return ok(fmt.Sprintf("  hosts (%d):\n    %s\n", len(hs), strings.Join(hs, "\n    ")))
		}
		script := c.Argv[8]
		var out strings.Builder
		switch {
		case strings.Contains(script, "NODECLOCK"):
			for _, m := range copyRe.FindAllStringSubmatch(script, -1) {
				if old, have := s.files[host][m[2]]; have && old != s.files[host][m[1]] {
					return execx.Result{Stdout: []byte(host + " | FAILED | rc=3 >>\nSTALE_SNAPSHOT " + m[2] + "\n")}, fmt.Errorf("rc 3")
				}
				s.files[host][m[2]] = s.files[host][m[1]]
			}
			fmt.Fprintf(&out, "NODECLOCK %d\n", time.Now().Add(-time.Second).Unix())
		case strings.Contains(script, "find "):
			for p := range s.files[host] {
				if strings.HasPrefix(p, manifestDir+"/") {
					fmt.Fprintln(&out, p)
				}
			}
			fmt.Fprintln(&out, "==END")
		case strings.Contains(script, "==FILE"):
			for _, m := range fileRe.FindAllStringSubmatch(script, -1) {
				c, have := s.files[host][m[1]]
				if !have {
					return execx.Result{Stdout: []byte(host + " | FAILED | rc=1 >>\nno such file " + m[1] + "\n")}, fmt.Errorf("rc 1")
				}
				fmt.Fprintf(&out, "==FILE %s\n==MTIME %d\n%s\n==END\n", m[1], s.mtimes[host+m[1]].Unix(), base64.StdEncoding.EncodeToString([]byte(c)))
			}
		}
		return ok(host + " | CHANGED | rc=0 >>\n" + out.String())
	case "apply":
		host := c.Argv[1]
		s.applied = append(s.applied, host)
		for p, content := range s.files[host] {
			if !strings.HasPrefix(p, "/root/") {
				if n := s.applyEdit(host, p, content); n != content {
					s.files[host][p] = n
					s.mtimes[host+p] = time.Now()
				}
			}
		}
		if s.applyRestart {
			s.started[host] = time.Now()
		}
		if c.Stream != nil {
			fmt.Fprintf(c.Stream, "applied %s\n", host)
		}
		return ok("")
	case "hook":
		var ev map[string]any
		_ = json.Unmarshal(c.Stdin, &ev)
		s.events = append(s.events, ev)
		return ok("")
	case "hold-yes":
		return ok("")
	case "hold-no":
		return execx.Result{ExitCode: 1}, fmt.Errorf("hold-no exited 1")
	}
	return execx.Result{}, fmt.Errorf("unexpected command %q", c.Argv)
}

func (s *sim) nodesJSON(cpOnly bool) string {
	type item struct {
		Metadata map[string]any `json:"metadata"`
		Spec     map[string]any `json:"spec"`
		Status   map[string]any `json:"status"`
	}
	var items []item
	names := []string{"cp-a", "cp-b", "cp-c"}
	if !cpOnly {
		names = append(names, "gpu-1")
	}
	for _, n := range names {
		items = append(items, item{
			Metadata: map[string]any{"name": n},
			Spec:     map[string]any{},
			Status:   map[string]any{"conditions": []map[string]string{{"type": "Ready", "status": map[bool]string{true: "False", false: "True"}[s.notReady[n]]}}},
		})
	}
	b, _ := json.Marshal(map[string]any{"items": items})
	return string(b)
}

func specYAML(extra string) string {
	return `
name: test rollout
remote: {ansible: {inventory: inv.ini}}
members:
  leaseLast: {name: vip}
apply: {argv: [apply, "{{host}}"]}
expect:
  files:
    - path: ` + manifestPath + `
      change: required
      allow: ['^\s*- --audit-log-maxbackup=\d+$']
    - path: ` + policyPath + `
      change: required
      count: {pattern: '^\s*- level:', before: 2, after: 3}
  restart: [kube-apiserver]
  restartTimeout: 200ms
watch: {interval: 10ms}
hooks: {event: {argv: [hook]}}
` + extra
}

func engine(t *testing.T, sm *sim, yaml, state string) *Engine {
	t.Helper()
	s, err := spec.Parse([]byte(yaml))
	if err != nil {
		t.Fatal(err)
	}
	return New(s, &execx.Fake{Fn: sm.run}, Options{StateDir: state, Log: &bytes.Buffer{}, Poll: 5 * time.Millisecond, HealthWait: 50 * time.Millisecond})
}

func TestHoldExitResumesInOrderWithHolderLast(t *testing.T) {
	sm := newSim()
	state := t.TempDir()
	y := specYAML("")
	for i, want := range []int{ExitHeld, ExitHeld, ExitOK} {
		err := engine(t, sm, y, state).Run(context.Background())
		if Code(err) != want {
			t.Fatalf("run %d: code %d (%v), want %d", i+1, Code(err), err, want)
		}
	}
	if strings.Join(sm.applied, ",") != "cp-b,cp-c,cp-a" {
		t.Fatalf("order %v: lease holder cp-a must go last", sm.applied)
	}
	j, err := engine(t, sm, y, state).Journal()
	if err != nil || j.Done == nil {
		t.Fatalf("journal %v %v", j, err)
	}
	for _, m := range j.Members {
		if m.State != journal.StateDone || m.Restarted["kube-apiserver"].IsZero() || m.Gate == nil || !m.Gate.OK() {
			t.Fatalf("member %+v", m)
		}
	}
	if len(j.Members[2].Watch) == 0 || len(j.Members[0].Watch) != 0 {
		t.Fatal("only the last member is watched by default")
	}
	md := report.Markdown(j)
	if !strings.Contains(md, "| 3 | cp-a | done |") || !strings.Contains(md, "count 2 -> 3") {
		t.Fatal(md)
	}
	kinds := map[string]int{}
	for _, ev := range sm.events {
		kinds[ev["event"].(string)]++
	}
	if kinds["member-done"] != 3 || kinds["held"] != 2 || kinds["done"] != 1 || kinds["preflight-ok"] != 1 {
		t.Fatalf("events %v", kinds)
	}
	// A finished run does not start again.
	if err := engine(t, sm, y, state).Run(context.Background()); Code(err) != ExitGate {
		t.Fatalf("rerun of a finished spec should refuse in preflight (files already changed): %v", err)
	}
	if len(sm.applied) != 3 {
		t.Fatalf("nothing more may be applied: %v", sm.applied)
	}
}

func TestGateRefusalStopsTheRollout(t *testing.T) {
	sm := newSim()
	sm.applyEdit = func(host, path, c string) string {
		if path == manifestPath {
			return strings.Replace(strings.Replace(c, "maxbackup=10", "maxbackup=30", 1), "/pki/", "/other/", 1)
		}
		return strings.Replace(c, "  - level: None\n", "  - level: Request\n  - level: None\n", 1)
	}
	state := t.TempDir()
	y := specYAML("hold: {mode: none}\n")
	err := engine(t, sm, y, state).Run(context.Background())
	if Code(err) != ExitGate || !strings.Contains(err.Error(), "etcd-certfile") {
		t.Fatalf("want gate refusal naming the line, got %v", err)
	}
	if len(sm.applied) != 1 {
		t.Fatalf("only the first member may be touched: %v", sm.applied)
	}
	err = engine(t, sm, y, state).Run(context.Background())
	if Code(err) != ExitGate || !strings.Contains(err.Error(), "--retry-failed") {
		t.Fatalf("rerun must refuse until --retry-failed: %v", err)
	}
	if len(sm.applied) != 1 {
		t.Fatalf("still only one apply: %v", sm.applied)
	}
}

func TestUnlistedManifestIsUnchanged(t *testing.T) {
	const extra = manifestDir + "/debug.yaml"
	for name, tc := range map[string]struct {
		apply func(files map[string]string)
		want  string
	}{
		"edited":  {func(f map[string]string) { f[etcdPath] = strings.Replace(f[etcdPath], "2147483648", "8589934592", 1) }, etcdPath + ": changed but expected unchanged"},
		"added":   {func(f map[string]string) { f[extra] = "kind: Pod\n" }, extra + ": changed but expected unchanged"},
		"removed": {func(f map[string]string) { delete(f, etcdPath) }, "no such file " + etcdPath},
	} {
		t.Run(name, func(t *testing.T) {
			sm, state := newSim(), t.TempDir()
			edit := sm.applyEdit
			sm.applyEdit = func(host, path, c string) string {
				if path == manifestPath {
					tc.apply(sm.files[host])
				}
				return edit(host, path, c)
			}
			y := specYAML("hold: {mode: none}\n")
			for i, retry := range []bool{false, true} {
				e := engine(t, sm, y, state)
				e.opt.RetryFailed = retry
				if err := e.Run(context.Background()); err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("attempt %d: want %q, got %v", i+1, tc.want, err)
				}
			}
			if strings.Join(sm.applied, ",") != "cp-b,cp-b" {
				t.Fatalf("only the first member may be touched: %v", sm.applied)
			}
		})
	}
}

// A member started by a version that did not record its files has no copy of the
// unlisted manifests: say so rather than take the current ones for the originals.
func TestMissingOriginalRefused(t *testing.T) {
	sm, state := newSim(), t.TempDir()
	edit := sm.applyEdit
	sm.applyEdit = func(_, _, c string) string { return c }
	y := specYAML("hold: {mode: none}\n")
	if err := engine(t, sm, y, state).Run(context.Background()); Code(err) != ExitGate {
		t.Fatalf("first: %v", err)
	}
	j, err := engine(t, sm, y, state).Journal()
	if err != nil {
		t.Fatal(err)
	}
	j.Members[0].Files = nil
	if err := j.Save(); err != nil {
		t.Fatal(err)
	}
	orig := j.SnapshotDir + "/" + snapName(etcdPath)
	delete(sm.files["cp-b"], orig)
	sm.applyEdit = edit
	e := engine(t, sm, y, state)
	e.opt.RetryFailed = true
	if err := e.Run(context.Background()); err == nil || !strings.Contains(err.Error(), orig) || len(sm.applied) != 1 {
		t.Fatalf("want a refusal naming the missing original: %v %v", err, sm.applied)
	}
	sm.files["cp-b"][orig] = sm.files["cp-b"][etcdPath]
	if err := e.Run(context.Background()); err != nil {
		t.Fatalf("once the original is put there: %v", err)
	}
}

func TestManifestsScript(t *testing.T) {
	dir := t.TempDir()
	for _, f := range []string{"etcd.yaml", ".hidden.yaml", "old.yaml~"} {
		if err := os.WriteFile(filepath.Join(dir, f), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	os.Mkdir(filepath.Join(dir, "sub"), 0o700)
	os.Symlink(filepath.Join(dir, "etcd.yaml"), filepath.Join(dir, "link.yaml"))
	e := engine(t, newSim(), specYAML(""), t.TempDir())
	e.rem = shRemote{}
	got, err := e.manifests(context.Background(), "cp-a", dir)
	want := []string{dir + "/etcd.yaml", dir + "/link.yaml", dir + "/old.yaml~"}
	if err != nil || strings.Join(got, " ") != strings.Join(want, " ") {
		t.Fatalf("what the kubelet reads: want %v, got %v %v", want, got, err)
	}
	if got, err := e.manifests(context.Background(), "cp-a", dir+"/none"); err != nil || len(got) != 0 {
		t.Fatalf("no such directory: %v %v", got, err)
	}
}

func TestNoRestartFails(t *testing.T) {
	sm := newSim()
	sm.applyRestart = false
	err := engine(t, sm, specYAML("hold: {mode: none}\n"), t.TempDir()).Run(context.Background())
	if Code(err) != ExitGate || !strings.Contains(err.Error(), "did not restart") {
		t.Fatalf("want restart failure, got %v", err)
	}
	if len(sm.applied) != 1 {
		t.Fatalf("applied %v", sm.applied)
	}
}

func TestRetryAfterRestartedCrashStillCountsRestart(t *testing.T) {
	sm := newSim()
	state := t.TempDir()
	y := specYAML("hold: {mode: none}\n")
	e := engine(t, sm, y, state)
	// Simulate a crash after the first member's apply: run once with a failing
	// readyz after the apply by breaking the gate, then retry with a fixed gate.
	sm.applyEdit = func(host, path, c string) string { return c } // apply changes nothing: required change missing
	if err := e.Run(context.Background()); Code(err) != ExitGate {
		t.Fatalf("first attempt should fail the gate: %v", err)
	}
	sm.applyEdit = newSim().applyEdit
	e2 := New(e.s, &execx.Fake{Fn: sm.run}, Options{StateDir: state, Log: &bytes.Buffer{}, Poll: 5 * time.Millisecond, HealthWait: 50 * time.Millisecond, RetryFailed: true})
	if err := e2.Run(context.Background()); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if strings.Join(sm.applied, ",") != "cp-b,cp-b,cp-c,cp-a" {
		t.Fatalf("applied %v", sm.applied)
	}
}

func TestPreflightRefusesUnexpectedBeforeState(t *testing.T) {
	sm := newSim()
	sm.files["cp-c"][policyPath] = "rules:\n  - level: None\n"
	err := engine(t, sm, specYAML(""), t.TempDir()).Run(context.Background())
	if Code(err) != ExitGate || len(sm.applied) != 0 {
		t.Fatalf("want preflight refusal with nothing applied: %v %v", err, sm.applied)
	}
}

func TestHoldCommand(t *testing.T) {
	sm := newSim()
	state := t.TempDir()
	err := engine(t, sm, specYAML("hold: {mode: command, command: {argv: [hold-no]}}\n"), state).Run(context.Background())
	if Code(err) != ExitHeld || len(sm.applied) != 1 {
		t.Fatalf("hold-no should hold after one member: %v %v", err, sm.applied)
	}
	sm2 := newSim()
	err = engine(t, sm2, specYAML("hold: {mode: command, command: {argv: [hold-yes]}}\n"), t.TempDir()).Run(context.Background())
	if err != nil || len(sm2.applied) != 3 {
		t.Fatalf("hold-yes should run all: %v %v", err, sm2.applied)
	}
}

func TestPlanIsReadOnly(t *testing.T) {
	sm := newSim()
	var log bytes.Buffer
	s, _ := spec.Parse([]byte(specYAML("")))
	e := New(s, &execx.Fake{Fn: sm.run}, Options{StateDir: t.TempDir(), Log: &log})
	if err := e.Plan(context.Background()); err != nil {
		t.Fatalf("plan: %v\n%s", err, log.String())
	}
	if len(sm.applied) != 0 {
		t.Fatal("plan applied something")
	}
	out := log.String()
	if !strings.Contains(out, "1. cp-b") || !strings.Contains(out, "3. cp-a (host cp-a)  [watched]") || !strings.Contains(out, "preflight: ok") {
		t.Fatal(out)
	}
	if !strings.Contains(out, policyPath+": required, any line may change") || strings.Contains(out, manifestPath+": required, any line") ||
		!strings.Contains(out, "every other file in "+manifestDir+": unchanged") {
		t.Fatalf("plan must say how much the gate lets through:\n%s", out)
	}
}

func TestStaleSnapshotRefused(t *testing.T) {
	sm := newSim()
	state := t.TempDir()
	y := specYAML("hold: {mode: none}\nsnapshotDir: /root/fixed\n")
	sm.files["cp-b"]["/root/fixed/"+snapName(manifestPath)] = "left over from another run"
	err := engine(t, sm, y, state).Run(context.Background())
	if Code(err) != ExitError || !strings.Contains(err.Error(), "another run") || len(sm.applied) != 0 {
		t.Fatalf("a first attempt must not reuse another run's snapshot: %v %v", err, sm.applied)
	}
	// Nothing was copied, so a retry is still a first attempt.
	e := engine(t, sm, y, state)
	e.opt.RetryFailed = true
	err = e.Run(context.Background())
	if Code(err) != ExitError || !strings.Contains(err.Error(), "another run") || len(sm.applied) != 0 {
		t.Fatalf("--retry-failed must not adopt another run's snapshot: %v %v", err, sm.applied)
	}
	delete(sm.files["cp-b"], "/root/fixed/"+snapName(manifestPath))
	if err := e.Run(context.Background()); err != nil {
		t.Fatalf("retry once the copy is moved aside: %v", err)
	}
}

// shRemote runs the generated scripts for real, on files under a temp directory.
type shRemote struct{}

func (shRemote) Resolve(context.Context, string) error { return nil }
func (shRemote) Shell(_ context.Context, _, script string) (string, error) {
	var out, errb bytes.Buffer
	c := exec.Command("sh", "-c", script)
	c.Stdout, c.Stderr = &out, &errb
	if err := c.Run(); err != nil {
		return out.String(), fmt.Errorf("%v: %s", err, errb.String())
	}
	return out.String(), nil
}

func TestSnapshotScript(t *testing.T) {
	dir := t.TempDir()
	file, snaps := filepath.Join(dir, "apiserver.yaml"), filepath.Join(dir, "snaps")
	copyOf := filepath.Join(snaps, snapName(file))
	write := func(p, s string) {
		t.Helper()
		if err := os.WriteFile(p, []byte(s), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	e := engine(t, newSim(), specYAML(""), t.TempDir())
	e.rem = shRemote{}
	snap := func(fresh bool) error {
		_, err := e.snapshot(context.Background(), "cp-a", snaps, []string{file}, fresh)
		return err
	}
	write(file, "original\n")
	if err := snap(true); err != nil {
		t.Fatal(err)
	}
	// Interrupted before the snapshot was recorded: our own copy, still identical.
	if err := snap(true); err != nil {
		t.Fatalf("an identical copy is the original: %v", err)
	}
	write(file, "changed\n")
	if err := snap(true); err == nil || !strings.Contains(err.Error(), "another run") {
		t.Fatalf("a first attempt must refuse a copy that differs: %v", err)
	}
	if err := snap(false); err != nil {
		t.Fatalf("a retry keeps the original: %v", err)
	}
	if b, _ := os.ReadFile(copyOf); string(b) != "original\n" {
		t.Fatalf("original overwritten with %q", b)
	}
	os.Remove(copyOf)
	_ = snap(false)
	if _, err := os.Stat(copyOf); err == nil {
		t.Fatal("a retry must never record the changed file as the original")
	}
	if _, err := e.readFiles(context.Background(), "cp-a", []string{file, copyOf}); err == nil || !strings.Contains(err.Error(), "no such file: "+copyOf) {
		t.Fatalf("a missing original must be named: %v", err)
	}
}

func TestInterruptLeavesMemberResumable(t *testing.T) {
	sm := newSim()
	state := t.TempDir()
	y := specYAML("hold: {mode: none}\n")
	ctx, cancel := context.WithCancel(context.Background())
	edit := sm.applyEdit
	sm.applyEdit = func(host, path, c string) string {
		cancel() // the operator hits Ctrl-C while the apply runs
		return edit(host, path, c)
	}
	fake := &execx.Fake{Fn: func(c execx.Cmd) (execx.Result, error) {
		r, err := sm.run(c)
		if c.Argv[0] == "apply" && err == nil {
			return r, context.Canceled
		}
		return r, err
	}}
	s, _ := spec.Parse([]byte(y))
	err := New(s, fake, Options{StateDir: state, Log: &bytes.Buffer{}, Poll: 5 * time.Millisecond, HealthWait: 50 * time.Millisecond}).Run(ctx)
	if Code(err) != ExitError || !strings.Contains(err.Error(), "interrupted during apply") {
		t.Fatalf("want interrupted: %v", err)
	}
	j, _ := engine(t, sm, y, state).Journal()
	if j.Members[0].State != journal.StateRunning {
		t.Fatalf("member must stay running, got %s", j.Members[0].State)
	}
	sm.applyEdit = edit
	if err := engine(t, sm, y, state).Run(context.Background()); err != nil {
		t.Fatalf("resume without --retry-failed: %v", err)
	}
	if strings.Join(sm.applied, ",") != "cp-b,cp-b,cp-c,cp-a" {
		t.Fatalf("applied %v", sm.applied)
	}
}

func TestRestartBeforeLastWriteRefused(t *testing.T) {
	sm := newSim()
	edit := sm.applyEdit
	sm.applyEdit = func(host, path, c string) string { return edit(host, path, c) }
	fake := &execx.Fake{Fn: func(c execx.Cmd) (execx.Result, error) {
		r, err := sm.run(c)
		if c.Argv[0] == "apply" {
			// The apiserver restarted on the manifest write, then the policy file
			// was written two seconds later: the running process has the old policy.
			sm.mu.Lock()
			sm.mtimes[c.Argv[1]+policyPath] = time.Now().Add(2 * time.Second)
			sm.mu.Unlock()
		}
		return r, err
	}}
	s, _ := spec.Parse([]byte(specYAML("hold: {mode: none}\n")))
	err := New(s, fake, Options{StateDir: t.TempDir(), Log: &bytes.Buffer{}, Poll: 5 * time.Millisecond, HealthWait: 50 * time.Millisecond}).Run(context.Background())
	if Code(err) != ExitGate || !strings.Contains(err.Error(), "last config write") {
		t.Fatalf("a restart before the final write must not count: %v", err)
	}
}

func TestReadyzBlipTolerated(t *testing.T) {
	sm := newSim()
	sm.readyzFail = 0
	state := t.TempDir()
	y := specYAML("hold: {mode: none}\n")
	e := engine(t, sm, y, state)
	e.opt.HealthWait = 2 * time.Second
	edit := sm.applyEdit
	sm.applyEdit = func(host, path, c string) string {
		sm.readyzFail = 3 // the VIP moves during the restart
		return edit(host, path, c)
	}
	if err := e.Run(context.Background()); err != nil {
		t.Fatalf("a short readyz blip must not fail the member: %v", err)
	}
}

func TestUnhealthyHoldsWithoutFailing(t *testing.T) {
	sm := newSim()
	state := t.TempDir()
	y := specYAML("")
	if err := engine(t, sm, y, state).Run(context.Background()); Code(err) != ExitHeld {
		t.Fatalf("first: %v", err)
	}
	sm.notReady["cp-a"] = true
	err := engine(t, sm, y, state).Run(context.Background())
	if Code(err) != ExitGate || !strings.Contains(err.Error(), "not healthy") || len(sm.applied) != 1 {
		t.Fatalf("want a hold on health: %v %v", err, sm.applied)
	}
	j, _ := engine(t, sm, y, state).Journal()
	if j.Members[1].State != journal.StatePending {
		t.Fatalf("next member must stay pending, got %s", j.Members[1].State)
	}
	sm.notReady["cp-a"] = false
	if err := engine(t, sm, y, state).Run(context.Background()); Code(err) != ExitHeld || len(sm.applied) != 2 {
		t.Fatalf("healthy again continues without --retry-failed: %v %v", err, sm.applied)
	}
}

func TestLeaseHolderRules(t *testing.T) {
	sm := newSim()
	sm.holder = "cp-a.example.internal"
	err := engine(t, sm, specYAML(""), t.TempDir()).Run(context.Background())
	if Code(err) != ExitGate || len(sm.applied) != 0 {
		t.Fatalf("a holder that is not a member must stop preflight: %v", err)
	}

	sm = newSim()
	state := t.TempDir()
	y := specYAML("")
	if err := engine(t, sm, y, state).Run(context.Background()); Code(err) != ExitHeld {
		t.Fatalf("first: %v", err)
	}
	sm.holder = "cp-c" // the VIP moved to the next member while held
	err = engine(t, sm, y, state).Run(context.Background())
	if Code(err) != ExitGate || !strings.Contains(err.Error(), "moved to cp-c") || len(sm.applied) != 1 {
		t.Fatalf("must refuse to restart the new holder early: %v %v", err, sm.applied)
	}
	sm.holder = "cp-a"
	if err := engine(t, sm, y, state).Run(context.Background()); Code(err) != ExitHeld {
		t.Fatalf("holder back on the last member: %v", err)
	}
}

func TestConcurrentRunLocked(t *testing.T) {
	sm := newSim()
	state := t.TempDir()
	e := engine(t, sm, specYAML(""), state)
	unlock, err := e.lock()
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	err = engine(t, sm, specYAML(""), state).Run(context.Background())
	if err == nil || !strings.Contains(err.Error(), "another planestep run") || len(sm.applied) != 0 {
		t.Fatalf("want lock refusal: %v", err)
	}
}

func TestGroupAsMemberRefused(t *testing.T) {
	sm := newSim()
	sm.hosts["cp-b"] = []string{"cp-b", "cp-b-old"}
	err := engine(t, sm, specYAML(""), t.TempDir()).Run(context.Background())
	if Code(err) != ExitGate || len(sm.applied) != 0 {
		t.Fatalf("a member host matching two inventory hosts must stop preflight: %v", err)
	}
}

func TestWatchFailOnNotReady(t *testing.T) {
	sm := newSim()
	edit := sm.applyEdit
	sm.applyEdit = func(host, path, c string) string {
		if host == "cp-a" {
			sm.notReady["gpu-1"] = true
		}
		return edit(host, path, c)
	}
	// An apply shorter than the interval: only the samples before and after it count.
	y := specYAML("hold: {mode: none}\n")
	y = strings.Replace(y, "watch: {interval: 10ms}", "watch: {interval: 1h, failOnNotReady: true}", 1)
	err := engine(t, sm, y, t.TempDir()).Run(context.Background())
	if Code(err) != ExitGate || !strings.Contains(err.Error(), "gpu-1") {
		t.Fatalf("a worker going NotReady during the watched member must fail it: %v", err)
	}
}

func TestWatchVerdictUnreadableBaseline(t *testing.T) {
	down := kube.NodeSummary{NotReady: 1, NotReadyNames: []string{"gpu-1"}}
	went, _ := watchVerdict(kube.NodeSummary{}, []journal.WatchSample{{Err: "refused"}, {Nodes: down}})
	if strings.Join(went, ",") != "gpu-1" {
		t.Fatalf("a sample taken during the apply is not a baseline: %v", went)
	}
	went, _ = watchVerdict(kube.NodeSummary{}, []journal.WatchSample{{Nodes: down}, {Nodes: down}})
	if len(went) != 0 {
		t.Fatalf("a node already NotReady before the apply did not go NotReady: %v", went)
	}
}

func TestParseFilesCRAndNoise(t *testing.T) {
	out := "warning: something on stderr\r\n==FILE /a\r\n==MTIME 100\r\n" + base64.StdEncoding.EncodeToString([]byte("x\ny\n")) + "\r\n==END\r\n"
	f, mt, err := parseFiles(out, []string{"/a"})
	if err != nil || f["/a"] != "x\ny\n" || mt["/a"].Unix() != 100 {
		t.Fatalf("%q %v %v", f, mt, err)
	}
	if _, _, err := parseFiles("==FILE /a\nAAAA\n", []string{"/a"}); err == nil {
		t.Fatal("a body without ==END is truncated output and must not count")
	}
}

func TestBeforeMemberHoldsAndOnEventSeesProgress(t *testing.T) {
	sm := newSim()
	state := t.TempDir()
	s, _ := spec.Parse([]byte(specYAML("hold: {mode: none}\n")))
	var kinds []string
	calls := 0
	opt := Options{StateDir: state, Log: &bytes.Buffer{}, Poll: 5 * time.Millisecond, HealthWait: 50 * time.Millisecond,
		BeforeMember: func(_ context.Context, _ *journal.Journal, next *journal.Member) error {
			calls++
			if calls == 2 {
				return fmt.Errorf("window closed")
			}
			return nil
		},
		OnEvent: func(kind string, _ *journal.Journal, _ *journal.Member, _ string) { kinds = append(kinds, kind) },
	}
	err := New(s, &execx.Fake{Fn: sm.run}, opt).Run(context.Background())
	if Code(err) != ExitHeld || !strings.Contains(err.Error(), "window closed") || len(sm.applied) != 1 {
		t.Fatalf("want a hold before the second member: %v %v", err, sm.applied)
	}
	if strings.Join(kinds, ",") != "preflight-ok,member-start,member-done,held" {
		t.Fatalf("events %v", kinds)
	}
	if err := New(s, &execx.Fake{Fn: sm.run}, opt).Run(context.Background()); err != nil || len(sm.applied) != 3 {
		t.Fatalf("resume: %v %v", err, sm.applied)
	}
}
