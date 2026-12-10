package selfservice

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/gengwg/planestep/internal/execx"
	"github.com/gengwg/planestep/internal/journal"
	"github.com/gengwg/planestep/internal/rollout"
	"github.com/gengwg/planestep/internal/spec"
)

// Executor runs one rollout spec and returns its journal (nil if the run never
// got past preflight).
type Executor interface {
	Run(ctx context.Context, s *spec.Spec, opt rollout.Options) (*journal.Journal, error)
}

// Engine is the real executor: planestep's rollout engine.
type Engine struct{ Runner execx.Runner }

func (x Engine) Run(ctx context.Context, s *spec.Spec, opt rollout.Options) (*journal.Journal, error) {
	e := rollout.New(s, x.Runner, opt)
	err := e.Run(ctx)
	j, jerr := e.Journal()
	if jerr != nil {
		j = nil
	}
	return j, err
}

// Reconciler runs one pass over a cluster's requests. A pass is idempotent: run
// it from cron, a systemd timer or `reconcile --watch`.
type Reconciler struct {
	Policy  *Policy
	Cluster Cluster
	Exec    Executor
	// StateDir holds one journal directory per request. Use the same path for
	// every pass on a machine: a run resumes only from its own journal.
	StateDir string
	// Holder names this runner in request status. The lease identity adds a
	// per-pass nonce, so two passes on one machine exclude each other too.
	Holder string
	// TakeOver lets this runner resume a request another runner (or another
	// state directory) started, once that run's journal has been copied here.
	TakeOver bool
	Log      io.Writer
	Now      func() time.Time
	// Engine is the base for the engine's options (poll intervals in tests).
	Engine rollout.Options
	// RetryDelay paces retries of lease renewals and final status writes.
	// Default 2s.
	RetryDelay time.Duration

	leaseID string
	dirAbs  string
}

type holdReason struct{ reason, msg string }

func (h *holdReason) Error() string { return h.msg }

func (r *Reconciler) retryDelay() time.Duration {
	if r.RetryDelay > 0 {
		return r.RetryDelay
	}
	return 2 * time.Second
}

func (r *Reconciler) logf(f string, a ...any) {
	fmt.Fprintf(r.Log, "%s %s\n", r.Now().UTC().Format("15:04:05"), fmt.Sprintf(f, a...))
}

// dir is the request's journal directory.
func (r *Reconciler) dir(q *Request) string {
	uid := q.Metadata.UID
	return filepath.Join(r.dirAbs, q.Metadata.Namespace+"_"+q.Metadata.Name+"_"+uid[:min(8, len(uid))])
}

// Pass admits, schedules and runs requests. It returns an error only when it
// could not do its job (state directory, API); a request that fails is a
// status, not an error.
func (r *Reconciler) Pass(ctx context.Context) error {
	if !r.Policy.Enabled {
		r.logf("policy %s is not enabled: nothing runs", r.Policy.Path)
		return nil
	}
	abs, err := filepath.Abs(r.StateDir)
	if err != nil {
		return err
	}
	r.dirAbs = abs
	unlock, err := r.lockLocal()
	if err != nil {
		return err
	}
	if unlock == nil {
		r.logf("another reconcile pass is running with state %s; this pass does nothing", r.dirAbs)
		return nil
	}
	defer unlock()

	reqs, err := r.Cluster.List(ctx)
	if err != nil {
		return err
	}
	if !anyOpen(reqs) {
		r.logf("no open requests")
		return nil
	}
	nonce := make([]byte, 4)
	_, _ = rand.Read(nonce)
	host, _ := os.Hostname()
	r.leaseID = fmt.Sprintf("%s#%s:%d-%s", r.Holder, host, os.Getpid(), hex.EncodeToString(nonce))
	if err := r.Cluster.Lease(ctx, r.leaseID, r.Policy.Lease.Duration.Duration); err != nil {
		var held *LeaseHeldError
		if !errors.As(err, &held) {
			return fmt.Errorf("lease: %w", err)
		}
		if !r.deadHere(held.Holder) {
			r.logf("%v; this pass does nothing", err)
			return nil
		}
		// A pass of ours on this machine died holding the lease (a crash or a
		// reboot): take it back instead of waiting out its TTL.
		if err := r.Cluster.StealLease(ctx, held.Holder, r.leaseID, r.Policy.Lease.Duration.Duration); err != nil {
			r.logf("reclaim the lease from dead %s: %v; this pass does nothing", held.Holder, err)
			return nil
		}
		r.logf("reclaimed the lease from %s, which no longer runs on this machine", held.Holder)
	}
	defer func() {
		c, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := r.Cluster.ReleaseLease(c, r.leaseID); err != nil {
			r.logf("release lease: %v", err)
		}
	}()
	// Read again under the lease: another runner may have moved things on
	// between the first read and taking the lease.
	if reqs, err = r.Cluster.List(ctx); err != nil {
		return err
	}

	now := r.Now()
	var active *Request
	for i := range reqs {
		if reqs[i].Active() {
			active = &reqs[i]
			break
		}
	}
	blocked := r.unfinishedRun(active)
	var chosen *Request
	for i := range reqs {
		q := &reqs[i]
		if q.Final() {
			continue
		}
		st, runnable := r.decide(q, now, active, blocked)
		if runnable && chosen == nil {
			chosen = q
			continue
		}
		if runnable {
			st.Phase, st.Reason, st.Message = PhasePending, "Queued", "waiting for "+chosen.Metadata.Name+" to finish"
		}
		r.setStatus(ctx, q, st)
	}
	if chosen == nil {
		return nil
	}
	return r.execute(ctx, chosen)
}

// deadHere reports whether holder is a lease identity of this runner, on this
// machine, whose process is gone.
func (r *Reconciler) deadHere(holder string) bool {
	rest, ok := strings.CutPrefix(holder, r.Holder+"#")
	if !ok {
		return false
	}
	host, rest, ok := strings.Cut(rest, ":")
	if me, _ := os.Hostname(); !ok || host != me {
		return false
	}
	pidStr, _, _ := strings.Cut(rest, "-")
	pid, err := strconv.Atoi(pidStr)
	if err != nil || pid <= 0 || pid == os.Getpid() {
		return false
	}
	return syscall.Kill(pid, 0) == syscall.ESRCH
}

func anyOpen(reqs []Request) bool {
	for i := range reqs {
		if !reqs[i].Final() {
			return true
		}
	}
	return false
}

// lockLocal takes a non-blocking flock on the state directory for the pass. It
// returns a nil unlock when another pass holds it.
func (r *Reconciler) lockLocal() (func(), error) {
	if err := os.MkdirAll(r.dirAbs, 0o700); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(r.dirAbs, ".reconcile.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, nil
	}
	return func() { _ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN); f.Close() }, nil
}

// unfinishedRun finds a journal that changed some members and did not finish,
// other than the active request's own. While one exists the control plane may
// be partly changed, so no new request starts until the operator has checked
// the cluster and moved that directory into archive/.
func (r *Reconciler) unfinishedRun(active *Request) string {
	own := ""
	if active != nil {
		own = r.dir(active)
	}
	dirs, _ := filepath.Glob(filepath.Join(r.dirAbs, "*_*_*"))
	sort.Strings(dirs)
	for _, d := range dirs {
		if d == own {
			continue
		}
		files, _ := filepath.Glob(filepath.Join(d, "*.json"))
		for _, f := range files {
			j, err := journal.Load(f)
			if err != nil || j == nil || j.Done != nil {
				continue
			}
			for _, m := range j.Members {
				if m.State != journal.StatePending {
					return f
				}
			}
		}
	}
	return ""
}

// journalFor returns the request's newest journal for spec hash, or nil.
func journalFor(dir, hash string) *journal.Journal {
	files, _ := filepath.Glob(filepath.Join(dir, "*-"+hash[:8]+".json"))
	sort.Strings(files)
	for i := len(files) - 1; i >= 0; i-- {
		if j, err := journal.Load(files[i]); err == nil && j != nil && j.SpecSHA256 == hash {
			return j
		}
	}
	return nil
}

// decide works out a request's next status without running anything, and
// whether it may run now.
func (r *Reconciler) decide(q *Request, now time.Time, active *Request, blocked string) (Status, bool) {
	st := q.Status
	st.ObservedGeneration = q.Metadata.Generation
	set := func(phase, reason, msg string) (Status, bool) {
		st.Phase, st.Reason, st.Message = phase, reason, msg
		if phase != PhaseScheduled {
			st.ScheduledFor = nil
		}
		if phase == PhaseFailed || phase == PhaseRejected {
			t := now.UTC()
			st.FinishedAt = &t
		}
		return st, false
	}

	if q.Active() {
		// An active request keeps its place whatever happens to the catalog: the
		// control plane may be partly changed.
		s, err := r.Policy.LoadChange(q.Spec.Change)
		if err != nil {
			return set(PhaseHeld, "ChangeUnavailable", "the catalog entry for this running change is missing or does not load; nothing else starts until the operator restores it or finishes the run: "+err.Error())
		}
		if st.SpecSHA256 != "" && st.SpecSHA256 != s.Hash {
			return set(PhaseFailed, "SpecChanged", "the catalog's spec for this change was edited after the run started; nothing more runs. The operator checks the cluster; create a new request to continue")
		}
		if q.Spec.Suspend {
			return set(PhaseHeld, "Suspended", "suspended by spec.suspend; set it to false to continue")
		}
		if open, end := r.Policy.Slot(now); !open || end.Sub(now) < r.Policy.MemberWindowLeft.Duration {
			st, _ = set(PhaseHeld, "WindowClosed", "between members until the next window")
			if n := r.Policy.NextStart(now); !n.IsZero() {
				st.ScheduledFor = &n
			}
			return st, false
		}
		started := st.Runner != "" || len(st.Members) > 0
		if started && (st.Runner != r.Holder || (st.Journal != "" && st.Journal != r.dir(q))) && !r.TakeOver {
			return set(PhaseHeld, "OtherRunner", fmt.Sprintf("started by %s with its journal in %s; resume it there, or copy that directory to %s and pass --take-over", st.Runner, st.Journal, r.dir(q)))
		}
		return st, true
	}

	change, ok := r.Policy.Changes[q.Spec.Change]
	if !ok {
		return set(PhaseRejected, "UnknownChange", fmt.Sprintf("no change %q in this cluster's catalog; available: %s",
			q.Spec.Change, strings.Join(r.Policy.ChangeNames(), ", ")))
	}
	s, err := r.Policy.LoadChange(q.Spec.Change)
	if err != nil {
		return set(PhasePending, "ChangeUnavailable", "the operator's spec for this change does not load; retried each pass: "+err.Error())
	}
	switch {
	case st.SpecSHA256 == "":
		st.SpecSHA256 = s.Hash
	case st.SpecSHA256 != s.Hash:
		return set(PhaseRejected, "SpecChanged", "the catalog's spec for this change was edited after this request was admitted; create a new request for the new version")
	}
	if change.Approval && !q.Spec.Approved {
		return set(PhasePending, "AwaitingApproval", "this change needs approval: set spec.approved to true")
	}
	if q.Spec.Suspend {
		return set(PhasePending, "Suspended", "suspended by spec.suspend")
	}
	earliest := q.Metadata.CreationTimestamp.Add(r.Policy.Notice.Duration)
	if q.Spec.NotBefore != nil && q.Spec.NotBefore.After(earliest) {
		earliest = *q.Spec.NotBefore
	}
	from := now
	if earliest.After(from) {
		from = earliest
	}
	next := r.Policy.NextStart(from)
	if next.IsZero() {
		return set(PhasePending, "NoWindow", "no maintenance window in the next 60 days")
	}
	if next.After(now) {
		why := "next maintenance window"
		if earliest.After(now) {
			why = "after the notice period and notBefore"
		}
		for _, x := range r.Policy.Exclusions {
			if !from.Before(x.From) && from.Before(x.To) {
				why = "after the exclusion " + strings.TrimSpace(x.Reason)
			}
		}
		st, _ = set(PhaseScheduled, "Scheduled", "starts at "+next.UTC().Format(time.RFC3339)+" ("+why+")")
		st.ScheduledFor = &next
		return st, false
	}
	// Due. Ordering and safety come last, so the status says why it waits.
	if active != nil {
		return set(PhasePending, "Queued", "waiting for "+active.Metadata.Name+" to finish")
	}
	if blocked != "" {
		return set(PhasePending, "Blocked", fmt.Sprintf("an unfinished run left the control plane partly changed (journal %s); the operator checks the cluster and moves that directory to %s to unblock",
			blocked, filepath.Join(r.dirAbs, "archive")))
	}
	return st, true
}

func (r *Reconciler) execute(ctx context.Context, q *Request) error {
	s, err := r.Policy.LoadChange(q.Spec.Change)
	if err != nil {
		return err
	}
	dir := r.dir(q)
	st := q.Status
	st.SpecSHA256, st.ObservedGeneration = s.Hash, q.Metadata.Generation
	final := func(phase, reason, msg string, scheduled *time.Time) error {
		st.Phase, st.Reason, st.Message, st.ScheduledFor = phase, reason, msg, scheduled
		if phase == PhaseSucceeded || phase == PhaseFailed {
			t := r.Now().UTC()
			st.FinishedAt = &t
		}
		r.setStatusRetry(q, st)
		return nil
	}

	// A finished journal means the run succeeded and only the final status write
	// was lost: record it rather than starting the change again.
	if j := journalFor(dir, s.Hash); j != nil && j.Done != nil {
		st.RunID, st.Members, st.Progress, st.Journal = j.RunID, members(j), progress(j), dir
		return final(PhaseSucceeded, "Succeeded", fmt.Sprintf("all %d members changed and healthy", len(j.Members)), nil)
	}
	// Resuming a run needs its journal: without it the engine would snapshot
	// already-changed members as the "before" state.
	if len(st.Members) > 0 && journalFor(dir, s.Hash) == nil {
		return final(PhaseHeld, "JournalMissing", fmt.Sprintf("this run's journal is not in %s (it was started from %s by %s); copy that directory here first, or the operator checks the cluster and creates a new request",
			dir, st.Journal, st.Runner), nil)
	}

	// Record who runs it before anything can stop the engine, so any outcome
	// written below names this runner and its journal.
	st.Runner, st.Journal = r.Holder, dir

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var mu sync.Mutex
	var held *holdReason
	hold := func(h *holdReason) error {
		mu.Lock()
		defer mu.Unlock()
		if held == nil {
			held = h
		}
		return held
	}
	ttl := r.Policy.Lease.Duration.Duration
	renew := r.renewer(ttl)
	renewDone := make(chan struct{})
	go func() {
		defer close(renewDone)
		t := time.NewTicker(ttl / 8)
		defer t.Stop()
		for {
			select {
			case <-runCtx.Done():
				return
			case <-t.C:
				// Keep trying through API blips (this member's own apiserver
				// restart, say); stop only if another runner holds the lease or
				// ours is about to lapse.
				if err := renew.renew(runCtx); err != nil && runCtx.Err() == nil {
					var other *LeaseHeldError
					if errors.As(err, &other) || renew.expiring() {
						hold(&holdReason{"LeaseLost", "lost the lease mid-member, so the run stopped: " + err.Error()})
						cancel()
						return
					}
					r.logf("lease renewal failed, retrying: %v", err)
				}
			}
		}
	}()

	opt := r.Engine
	opt.StateDir = dir
	opt.Log, opt.Now, opt.Stdin = r.Log, r.Now, strings.NewReader("")
	opt.BeforeMember = func(ctx context.Context, _ *journal.Journal, next *journal.Member) error {
		if err := renew.retry(ctx, 3); err != nil {
			return hold(&holdReason{"LeaseLost", "could not renew the lease: " + err.Error()})
		}
		cur, err := r.Cluster.Get(ctx, q.Metadata.Name)
		switch {
		case errors.Is(err, ErrNotFound) || (err == nil && cur.Metadata.UID != q.Metadata.UID):
			return hold(&holdReason{"Deleted", "the request was deleted; stopped before " + next.Node})
		case err != nil:
			return hold(&holdReason{"Error", "read the request: " + err.Error()})
		case cur.Spec.Suspend:
			return hold(&holdReason{"Suspended", "suspended by spec.suspend before " + next.Node + "; set it to false to continue"})
		}
		t := r.Now()
		if open, end := r.Policy.Slot(t); !open || end.Sub(t) < r.Policy.MemberWindowLeft.Duration {
			return hold(&holdReason{"WindowClosed", "the maintenance window is closing; " + next.Node + " waits for the next window"})
		}
		return nil
	}
	// Status turns Running only once preflight passes or a member starts, so a
	// request that keeps failing its health check does not flap every pass.
	opt.OnEvent = func(kind string, j *journal.Journal, _ *journal.Member, msg string) {
		switch kind {
		case "preflight-ok", "member-start", "member-done", "member-failed":
			now := r.Now().UTC()
			st.Phase, st.Reason, st.Runner, st.Journal, st.ScheduledFor = PhaseRunning, "Running", r.Holder, dir, nil
			if st.StartedAt == nil {
				st.StartedAt = &now
			}
			st.RunID, st.Members, st.Progress = j.RunID, members(j), progress(j)
			st.Message = "rolling " + q.Spec.Change + " one member at a time"
			if kind != "preflight-ok" {
				st.Message = msg
			}
			r.setStatus(ctx, q, st)
		}
	}

	r.logf("%s: running change %s", q.Key(), q.Spec.Change)
	j, runErr := r.Exec.Run(runCtx, s, opt)
	cancel()
	<-renewDone
	if j != nil {
		st.RunID, st.Members, st.Progress = j.RunID, members(j), progress(j)
	}
	mu.Lock()
	h := held
	mu.Unlock()
	code := rollout.Code(runErr)
	switch {
	case runErr == nil && j != nil:
		return final(PhaseSucceeded, "Succeeded", fmt.Sprintf("all %d members changed and healthy", len(j.Members)), nil)
	case j != nil && failedMember(j) != nil:
		m := failedMember(j)
		return final(PhaseFailed, "MemberFailed", fmt.Sprintf("%s: %s. Members after it were not touched; the operator checks it (journal %s)", m.Node, m.Error, dir), nil)
	case h != nil:
		var next *time.Time
		if h.reason == "WindowClosed" {
			if n := r.Policy.NextStart(r.Now()); !n.IsZero() {
				next = &n
			}
		}
		return final(PhaseHeld, h.reason, h.msg, next)
	case ctx.Err() != nil:
		return final(PhaseHeld, "Interrupted", "the runner stopped mid-run; the next pass resumes from its journal", nil)
	case runErr == nil:
		return final(PhaseHeld, "Error", "the executor returned no journal; retried next pass", nil)
	case j == nil && code == rollout.ExitGate:
		return final(PhaseFailed, "PreflightFailed", "nothing was changed: "+runErr.Error(), nil)
	case code == rollout.ExitGate:
		return final(PhaseHeld, "Unhealthy", "paused between members: "+runErr.Error()+"; retried next pass", nil)
	default:
		return final(PhaseHeld, "Error", runErr.Error()+"; retried next pass", nil)
	}
}

// leaseRenewer serializes renewals (the ticker and the before-member check would
// otherwise conflict with each other) and remembers the last success.
type leaseRenewer struct {
	r    *Reconciler
	ttl  time.Duration
	mu   sync.Mutex
	last time.Time
}

func (r *Reconciler) renewer(ttl time.Duration) *leaseRenewer {
	return &leaseRenewer{r: r, ttl: ttl, last: r.Now()}
}

func (l *leaseRenewer) renew(ctx context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.r.Cluster.Lease(ctx, l.r.leaseID, l.ttl); err != nil {
		return err
	}
	l.last = l.r.Now()
	return nil
}

// expiring reports whether the lease is within an eighth of its TTL of lapsing.
func (l *leaseRenewer) expiring() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.r.Now().Sub(l.last) > l.ttl-l.ttl/8
}

// retry renews up to n times, stopping early if another runner holds the lease.
func (l *leaseRenewer) retry(ctx context.Context, n int) error {
	var err error
	for i := 0; i < n; i++ {
		if err = l.renew(ctx); err == nil {
			return nil
		}
		var other *LeaseHeldError
		if errors.As(err, &other) || ctx.Err() != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(i+1) * l.r.retryDelay()):
		}
	}
	return err
}

// setStatus writes st if it differs from what the request shows, and records an
// Event when the phase or reason changes.
func (r *Reconciler) setStatus(ctx context.Context, q *Request, st Status) bool {
	a, _ := json.Marshal(q.Status)
	b, _ := json.Marshal(st)
	if string(a) == string(b) {
		return true
	}
	if err := r.Cluster.PatchStatus(ctx, q.Metadata.Name, st); err != nil {
		r.logf("%s: write status: %v", q.Key(), err)
		return false
	}
	if st.Phase != q.Status.Phase || st.Reason != q.Status.Reason {
		typ := "Normal"
		if st.Phase == PhaseFailed || st.Phase == PhaseRejected {
			typ = "Warning"
		}
		r.Cluster.Event(ctx, q, typ, st.Reason, st.Message)
		if st.Phase != PhaseRunning {
			r.logf("%s: %s (%s) %s", q.Key(), st.Phase, st.Reason, st.Message)
		}
	}
	q.Status = st
	return true
}

// setStatusRetry writes a run's outcome, retrying briefly. If it still fails,
// the next pass rebuilds the outcome from the journal.
func (r *Reconciler) setStatusRetry(q *Request, st Status) {
	for i := 0; i < 3; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		ok := r.setStatus(ctx, q, st)
		cancel()
		if ok {
			return
		}
		time.Sleep(time.Duration(i+1) * r.retryDelay())
	}
}

func members(j *journal.Journal) []MemberStatus {
	out := make([]MemberStatus, 0, len(j.Members))
	for _, m := range j.Members {
		out = append(out, MemberStatus{Node: m.Node, State: m.State, FinishedAt: m.Finished, Message: m.Error})
	}
	return out
}

func progress(j *journal.Journal) string {
	done := 0
	for _, m := range j.Members {
		if m.State == journal.StateDone {
			done++
		}
	}
	return fmt.Sprintf("%d/%d", done, len(j.Members))
}

func failedMember(j *journal.Journal) *journal.Member {
	for _, m := range j.Members {
		if m.State == journal.StateFailed {
			return m
		}
	}
	return nil
}
