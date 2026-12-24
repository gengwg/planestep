package selfservice

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/gengwg/planestep/internal/journal"
	"github.com/gengwg/planestep/internal/rollout"
	"github.com/gengwg/planestep/internal/spec"
)

// fakeCluster keeps requests, events and the lease in memory.
type fakeCluster struct {
	mu      sync.Mutex
	reqs    map[string]*Request
	order   []string
	events  []string
	holder  string
	held    bool // another runner holds the lease
	heldBy  string
	patches int
	lists   int
}

func newCluster() *fakeCluster { return &fakeCluster{reqs: map[string]*Request{}} }

func (c *fakeCluster) add(name, change string, created time.Time, mut func(*Request)) {
	r := &Request{}
	r.Metadata.Name, r.Metadata.Namespace, r.Metadata.UID = name, "planestep-system", "uid-"+name+"-0000"
	r.Metadata.Generation, r.Metadata.CreationTimestamp = 1, created
	r.Spec.Change = change
	if mut != nil {
		mut(r)
	}
	c.reqs[name] = r
	c.order = append(c.order, name)
}

func (c *fakeCluster) List(context.Context) ([]Request, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lists++
	var out []Request
	for _, n := range c.order {
		if r, ok := c.reqs[n]; ok {
			out = append(out, *r)
		}
	}
	return out, nil
}

func (c *fakeCluster) Get(_ context.Context, name string) (*Request, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	r, ok := c.reqs[name]
	if !ok {
		return nil, ErrNotFound
	}
	cp := *r
	return &cp, nil
}

func (c *fakeCluster) PatchStatus(_ context.Context, name string, st Status) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.patches++
	if r, ok := c.reqs[name]; ok {
		r.Status = st
	}
	return nil
}

func (c *fakeCluster) Event(_ context.Context, r *Request, typ, reason, _ string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.events = append(c.events, r.Metadata.Name+":"+typ+":"+reason)
}

func (c *fakeCluster) Lease(_ context.Context, holder string, _ time.Duration) error {
	if c.held {
		by := c.heldBy
		if by == "" {
			by = "someone-else"
		}
		return &LeaseHeldError{Holder: by, Until: time.Now().Add(time.Hour)}
	}
	c.holder = holder
	return nil
}

func (c *fakeCluster) ReleaseLease(context.Context, string) error { c.holder = ""; return nil }

func (c *fakeCluster) StealLease(_ context.Context, from, to string, _ time.Duration) error {
	if c.heldBy != from {
		return fmt.Errorf("held by %q", c.heldBy)
	}
	c.held, c.heldBy, c.holder = false, "", to
	return nil
}

func (c *fakeCluster) status(name string) Status { return c.reqs[name].Status }

// script plays the engine: it walks the members, calling the hooks the way the
// real engine does, and stops where the test says.
type script struct {
	members  []string
	failAt   string // member that fails its gate
	exitErr  error  // returned instead of running (preflight refusal, ...)
	ranSpecs []*spec.Spec
	j        *journal.Journal
}

func (x *script) Run(ctx context.Context, s *spec.Spec, opt rollout.Options) (*journal.Journal, error) {
	x.ranSpecs = append(x.ranSpecs, s)
	if x.exitErr != nil {
		return nil, x.exitErr
	}
	if x.j == nil {
		runID := "20261209-200000-" + s.Hash[:8]
		x.j = journal.New(journal.Path(opt.StateDir, runID))
		x.j.RunID, x.j.SpecSHA256 = runID, s.Hash
		for _, n := range x.members {
			x.j.Members = append(x.j.Members, &journal.Member{Node: n, State: journal.StatePending})
		}
		x.j.Save()
		opt.OnEvent("preflight-ok", x.j, nil, "preflight passed")
	}
	for _, m := range x.j.Members {
		if m.State == journal.StateDone {
			continue
		}
		if err := opt.BeforeMember(ctx, x.j, m); err != nil {
			return x.j, &rollout.Error{Code: rollout.ExitHeld, Msg: "held before " + m.Node + ": " + err.Error()}
		}
		if ctx.Err() != nil {
			m.State = journal.StateRunning
			x.j.Save()
			return x.j, &rollout.Error{Code: rollout.ExitError, Msg: "interrupted"}
		}
		opt.OnEvent("member-start", x.j, m, "starting "+m.Node)
		if m.Node == x.failAt {
			m.State, m.Error = journal.StateFailed, "gate refused: added line not allowed"
			x.j.Save()
			opt.OnEvent("member-failed", x.j, m, m.Error)
			return x.j, &rollout.Error{Code: rollout.ExitGate, Msg: m.Node + ": " + m.Error}
		}
		m.State = journal.StateDone
		x.j.Save()
		opt.OnEvent("member-done", x.j, m, m.Node+" done")
	}
	t := time.Now()
	x.j.Done = &t
	x.j.Save()
	return x.j, nil
}

const daily = "enabled: true\nwindows: [{days: [daily], start: \"00:00\", duration: 24h}]\n"

func reconciler(t *testing.T, p *Policy, c Cluster, x Executor, now time.Time) (*Reconciler, *bytes.Buffer) {
	var log bytes.Buffer
	return &Reconciler{Policy: p, Cluster: c, Exec: x, StateDir: t.TempDir(), Holder: "runner-a", Log: &log,
		Now: func() time.Time { return now }, RetryDelay: time.Millisecond}, &log
}

func TestAdmissionDecisions(t *testing.T) {
	now := at("2026-12-09T20:00:00Z")
	p := policy(t, daily+"notice: 24h\n"+catalog)
	c := newCluster()
	later := now.Add(72 * time.Hour)
	c.add("typo", "audit-v3", now.Add(-48*time.Hour), nil)
	c.add("noticed", "audit-v2", now.Add(-2*time.Hour), nil)
	c.add("future", "audit-v2", now.Add(-48*time.Hour), func(r *Request) { r.Spec.NotBefore = &later })
	c.add("proposal", "flag-x", now.Add(-48*time.Hour), nil)
	c.add("paused", "audit-v2", now.Add(-48*time.Hour), func(r *Request) { r.Spec.Suspend = true })
	x := &script{}
	r, _ := reconciler(t, p, c, x, now)
	if err := r.Pass(context.Background()); err != nil {
		t.Fatal(err)
	}
	want := map[string][2]string{
		"typo":     {PhaseRejected, "UnknownChange"},
		"noticed":  {PhaseScheduled, "Scheduled"},
		"future":   {PhaseScheduled, "Scheduled"},
		"proposal": {PhasePending, "AwaitingApproval"},
		"paused":   {PhasePending, "Suspended"},
	}
	for n, w := range want {
		if st := c.status(n); st.Phase != w[0] || st.Reason != w[1] {
			t.Errorf("%s: %s/%s (%s), want %s/%s", n, st.Phase, st.Reason, st.Message, w[0], w[1])
		}
	}
	if s := c.status("noticed").ScheduledFor; s == nil || !s.Equal(now.Add(22*time.Hour)) {
		t.Errorf("notice: scheduled %v, want creation+24h", s)
	}
	if s := c.status("future").ScheduledFor; s == nil || !s.Equal(later) {
		t.Errorf("notBefore: scheduled %v", s)
	}
	if !strings.Contains(c.status("typo").Message, "audit-v2, flag-x") {
		t.Errorf("rejection lists the catalog: %s", c.status("typo").Message)
	}
	if len(x.ranSpecs) != 0 {
		t.Fatal("nothing was due, nothing may run")
	}
	if !strings.Contains(strings.Join(c.events, ","), "typo:Warning:UnknownChange") {
		t.Errorf("events %v", c.events)
	}
	// A second pass with nothing new writes nothing.
	before := c.patches
	r.Pass(context.Background())
	if c.patches != before {
		t.Errorf("an idle pass rewrote status (%d patches)", c.patches-before)
	}
}

func TestRunsDueRequestToSuccessOneAtATime(t *testing.T) {
	now := at("2026-12-09T20:00:00Z")
	p := policy(t, daily+catalog)
	c := newCluster()
	c.add("first", "audit-v2", now.Add(-time.Hour), nil)
	c.add("second", "audit-v2", now.Add(-time.Minute), nil)
	x := &script{members: []string{"cp-b", "cp-c", "cp-a"}}
	r, _ := reconciler(t, p, c, x, now)
	if err := r.Pass(context.Background()); err != nil {
		t.Fatal(err)
	}
	st := c.status("first")
	if st.Phase != PhaseSucceeded || st.Progress != "3/3" || len(st.Members) != 3 || st.Runner != "runner-a" || st.FinishedAt == nil || st.SpecSHA256 == "" {
		t.Fatalf("first: %+v", st)
	}
	if s := c.status("second"); s.Phase != PhasePending || s.Reason != "Queued" {
		t.Fatalf("second must wait its turn: %+v", s)
	}
	if len(x.ranSpecs) != 1 || x.ranSpecs[0].Hold.Mode != "none" {
		t.Fatalf("one run per pass, straight through: %d", len(x.ranSpecs))
	}
	if c.holder != "" {
		t.Fatal("lease released after the pass")
	}
	// Next pass picks up the second request.
	x.j = nil
	r.Pass(context.Background())
	if s := c.status("second"); s.Phase != PhaseSucceeded {
		t.Fatalf("second on the next pass: %+v", s)
	}
}

func TestApprovalThenRun(t *testing.T) {
	now := at("2026-12-09T20:00:00Z")
	p := policy(t, daily+catalog)
	c := newCluster()
	c.add("proposal", "flag-x", now.Add(-time.Hour), nil)
	x := &script{members: []string{"cp-a", "cp-b"}}
	r, _ := reconciler(t, p, c, x, now)
	r.Pass(context.Background())
	if c.status("proposal").Reason != "AwaitingApproval" || len(x.ranSpecs) != 0 {
		t.Fatal("must wait for approval")
	}
	c.reqs["proposal"].Spec.Approved = true
	r.Pass(context.Background())
	if c.status("proposal").Phase != PhaseSucceeded {
		t.Fatalf("approved: %+v", c.status("proposal"))
	}
}

func TestHoldsResumeAndFailures(t *testing.T) {
	now := at("2026-12-09T20:00:00Z")
	t.Run("window closes between members, resumes next window", func(t *testing.T) {
		p := policy(t, "enabled: true\nmemberWindowLeft: 15m\nwindows: [{days: [daily], start: \"19:00\", duration: 2h}]\n"+catalog)
		c := newCluster()
		c.add("req", "audit-v2", now.Add(-time.Hour), nil)
		x := &script{members: []string{"cp-a", "cp-b", "cp-c"}}
		clock := now
		r, _ := reconciler(t, p, c, x, now)
		r.Now = func() time.Time { return clock }
		calls := 0
		inner := r.Exec
		r.Exec = execFunc(func(ctx context.Context, s *spec.Spec, opt rollout.Options) (*journal.Journal, error) {
			before := opt.BeforeMember
			opt.BeforeMember = func(ctx context.Context, j *journal.Journal, m *journal.Member) error {
				calls++
				if calls == 2 {
					clock = at("2026-12-09T20:50:00Z") // 10m left of the window
				}
				return before(ctx, j, m)
			}
			return inner.Run(ctx, s, opt)
		})
		r.Pass(context.Background())
		st := c.status("req")
		if st.Phase != PhaseHeld || st.Reason != "WindowClosed" || st.Progress != "1/3" || st.ScheduledFor == nil || !st.ScheduledFor.Equal(at("2026-12-10T19:00:00Z")) {
			t.Fatalf("want held until tomorrow's window after one member: %+v", st)
		}
		clock = at("2026-12-10T19:05:00Z")
		r.Pass(context.Background())
		if st := c.status("req"); st.Phase != PhaseSucceeded || st.Progress != "3/3" {
			t.Fatalf("resumed next window: %+v", st)
		}
	})
	t.Run("suspend mid-run", func(t *testing.T) {
		p := policy(t, daily+catalog)
		c := newCluster()
		c.add("req", "audit-v2", now.Add(-time.Hour), nil)
		x := &script{members: []string{"cp-a", "cp-b"}}
		r, _ := reconciler(t, p, c, x, now)
		calls := 0
		inner := r.Exec
		r.Exec = execFunc(func(ctx context.Context, s *spec.Spec, opt rollout.Options) (*journal.Journal, error) {
			before := opt.BeforeMember
			opt.BeforeMember = func(ctx context.Context, j *journal.Journal, m *journal.Member) error {
				if calls++; calls == 2 {
					c.reqs["req"].Spec.Suspend = true
				}
				return before(ctx, j, m)
			}
			return inner.Run(ctx, s, opt)
		})
		r.Pass(context.Background())
		if st := c.status("req"); st.Phase != PhaseHeld || st.Reason != "Suspended" || st.Progress != "1/2" {
			t.Fatalf("%+v", st)
		}
		r.Pass(context.Background())
		if st := c.status("req"); st.Phase != PhaseHeld || st.Reason != "Suspended" {
			t.Fatalf("stays held while suspended: %+v", st)
		}
		c.reqs["req"].Spec.Suspend = false
		r.Pass(context.Background())
		if st := c.status("req"); st.Phase != PhaseSucceeded {
			t.Fatalf("unsuspended: %+v", st)
		}
	})
	t.Run("member failure is final", func(t *testing.T) {
		p := policy(t, daily+catalog)
		c := newCluster()
		c.add("req", "audit-v2", now.Add(-time.Hour), nil)
		x := &script{members: []string{"cp-a", "cp-b"}, failAt: "cp-a"}
		r, _ := reconciler(t, p, c, x, now)
		r.Pass(context.Background())
		st := c.status("req")
		if st.Phase != PhaseFailed || st.Reason != "MemberFailed" || !strings.Contains(st.Message, "cp-a: gate refused") {
			t.Fatalf("%+v", st)
		}
		r.Pass(context.Background())
		if len(x.ranSpecs) != 1 {
			t.Fatal("a failed request never runs again")
		}
	})
	t.Run("preflight refusal changes nothing", func(t *testing.T) {
		p := policy(t, daily+catalog)
		c := newCluster()
		c.add("req", "audit-v2", now.Add(-time.Hour), nil)
		x := &script{exitErr: &rollout.Error{Code: rollout.ExitGate, Msg: "preflight found 1 problem(s); nothing was changed"}}
		r, _ := reconciler(t, p, c, x, now)
		r.Pass(context.Background())
		if st := c.status("req"); st.Phase != PhaseFailed || st.Reason != "PreflightFailed" {
			t.Fatalf("%+v", st)
		}
	})
	t.Run("interrupted run resumes next pass", func(t *testing.T) {
		p := policy(t, daily+catalog)
		c := newCluster()
		c.add("req", "audit-v2", now.Add(-time.Hour), nil)
		x := &script{members: []string{"cp-a", "cp-b"}}
		r, _ := reconciler(t, p, c, x, now)
		ctx, cancel := context.WithCancel(context.Background())
		inner := r.Exec
		r.Exec = execFunc(func(c2 context.Context, s *spec.Spec, opt rollout.Options) (*journal.Journal, error) {
			cancel()
			return inner.Run(c2, s, opt)
		})
		r.Pass(ctx)
		if st := c.status("req"); st.Phase != PhaseHeld || st.Reason != "Interrupted" {
			t.Fatalf("%+v", st)
		}
		r.Exec = inner
		r.Pass(context.Background())
		if st := c.status("req"); st.Phase != PhaseSucceeded {
			t.Fatalf("%+v", st)
		}
	})
}

func TestGuards(t *testing.T) {
	now := at("2026-12-09T20:00:00Z")
	t.Run("disabled policy touches nothing", func(t *testing.T) {
		p := policy(t, "enabled: false\nwindows: [{days: [daily], start: \"00:00\", duration: 24h}]\n"+catalog)
		c := newCluster()
		c.add("req", "audit-v2", now.Add(-time.Hour), nil)
		r, log := reconciler(t, p, c, &script{}, now)
		r.Pass(context.Background())
		if c.lists != 0 || c.patches != 0 || !strings.Contains(log.String(), "not enabled") {
			t.Fatalf("lists %d patches %d", c.lists, c.patches)
		}
	})
	t.Run("lease held elsewhere", func(t *testing.T) {
		p := policy(t, daily+catalog)
		c := newCluster()
		c.held = true
		c.add("req", "audit-v2", now.Add(-time.Hour), nil)
		x := &script{members: []string{"cp-a"}}
		r, log := reconciler(t, p, c, x, now)
		if err := r.Pass(context.Background()); err != nil {
			t.Fatal(err)
		}
		if c.patches != 0 || len(x.ranSpecs) != 0 || !strings.Contains(log.String(), "someone-else") {
			t.Fatalf("patches %d runs %d", c.patches, len(x.ranSpecs))
		}
	})
	t.Run("another runner's run needs --take-over", func(t *testing.T) {
		p := policy(t, daily+catalog)
		c := newCluster()
		c.add("req", "audit-v2", now.Add(-time.Hour), func(r *Request) {
			r.Status = Status{Phase: PhaseHeld, Reason: "Interrupted", Runner: "runner-b"}
		})
		x := &script{members: []string{"cp-a"}}
		r, _ := reconciler(t, p, c, x, now)
		r.Pass(context.Background())
		if st := c.status("req"); st.Reason != "OtherRunner" || len(x.ranSpecs) != 0 {
			t.Fatalf("%+v", st)
		}
		r.TakeOver = true
		r.Pass(context.Background())
		if st := c.status("req"); st.Phase != PhaseSucceeded || st.Runner != "runner-a" {
			t.Fatalf("%+v", st)
		}
	})
	t.Run("catalog spec edited after admission", func(t *testing.T) {
		p := policy(t, daily+catalog)
		c := newCluster()
		c.add("waiting", "audit-v2", now.Add(-time.Hour), func(r *Request) {
			r.Status = Status{Phase: PhaseScheduled, SpecSHA256: "old"}
		})
		c.add("midway", "audit-v2", now.Add(-time.Hour), func(r *Request) {
			r.Status = Status{Phase: PhaseHeld, Reason: "WindowClosed", SpecSHA256: "old", Runner: "runner-a"}
		})
		x := &script{members: []string{"cp-a"}}
		r, _ := reconciler(t, p, c, x, now)
		r.Pass(context.Background())
		if st := c.status("waiting"); st.Phase != PhaseRejected || st.Reason != "SpecChanged" {
			t.Fatalf("waiting: %+v", st)
		}
		if st := c.status("midway"); st.Phase != PhaseFailed || st.Reason != "SpecChanged" {
			t.Fatalf("midway: %+v", st)
		}
		if len(x.ranSpecs) != 0 {
			t.Fatal("nothing runs on an edited spec")
		}
	})
	t.Run("request deleted mid-run", func(t *testing.T) {
		p := policy(t, daily+catalog)
		c := newCluster()
		c.add("req", "audit-v2", now.Add(-time.Hour), nil)
		x := &script{members: []string{"cp-a", "cp-b"}}
		r, log := reconciler(t, p, c, x, now)
		calls := 0
		inner := r.Exec
		r.Exec = execFunc(func(ctx context.Context, s *spec.Spec, opt rollout.Options) (*journal.Journal, error) {
			before := opt.BeforeMember
			opt.BeforeMember = func(ctx context.Context, j *journal.Journal, m *journal.Member) error {
				if calls++; calls == 2 {
					delete(c.reqs, "req")
				}
				return before(ctx, j, m)
			}
			return inner.Run(ctx, s, opt)
		})
		r.Pass(context.Background())
		if !strings.Contains(log.String(), "Deleted") || x.j.Members[1].State != journal.StatePending {
			t.Fatalf("must stop before the next member:\n%s", log.String())
		}
	})
}

type execFunc func(ctx context.Context, s *spec.Spec, opt rollout.Options) (*journal.Journal, error)

func (f execFunc) Run(ctx context.Context, s *spec.Spec, opt rollout.Options) (*journal.Journal, error) {
	return f(ctx, s, opt)
}

func TestReviewFixes(t *testing.T) {
	now := at("2026-12-09T20:00:00Z")
	t.Run("an overlapping pass on the same state directory does nothing", func(t *testing.T) {
		p := policy(t, daily+catalog)
		c := newCluster()
		c.add("req", "audit-v2", now.Add(-time.Hour), nil)
		r, log := reconciler(t, p, c, &script{members: []string{"cp-a"}}, now)
		f, _ := os.OpenFile(filepath.Join(r.StateDir, ".reconcile.lock"), os.O_CREATE|os.O_RDWR, 0o600)
		defer f.Close()
		if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
			t.Fatal(err)
		}
		if err := r.Pass(context.Background()); err != nil {
			t.Fatal(err)
		}
		if c.lists != 0 || c.patches != 0 || !strings.Contains(log.String(), "another reconcile pass") {
			t.Fatalf("lists %d patches %d\n%s", c.lists, c.patches, log.String())
		}
	})
	t.Run("lease identity is per pass, status names the runner", func(t *testing.T) {
		p := policy(t, daily+catalog)
		c := newCluster()
		c.add("req", "audit-v2", now.Add(-time.Hour), nil)
		var ids []string
		lc := &leaseSpy{fakeCluster: c, ids: &ids}
		r, _ := reconciler(t, p, lc, &script{members: []string{"cp-a"}}, now)
		r.Pass(context.Background())
		host, _ := os.Hostname()
		if len(ids) == 0 || !strings.HasPrefix(ids[0], "runner-a#"+host+":") || c.status("req").Runner != "runner-a" {
			t.Fatalf("lease ids %v, runner %q", ids, c.status("req").Runner)
		}
	})
	t.Run("a lost final write is recovered from the journal, not re-run", func(t *testing.T) {
		p := policy(t, daily+catalog)
		c := newCluster()
		c.add("req", "audit-v2", now.Add(-time.Hour), nil)
		x := &script{members: []string{"cp-a", "cp-b"}}
		r, _ := reconciler(t, p, c, x, now)
		r.Pass(context.Background())
		// Pretend the Succeeded write never landed: the status still says Running.
		st := c.status("req")
		st.Phase, st.Reason, st.FinishedAt = PhaseRunning, "Running", nil
		c.reqs["req"].Status = st
		r.Pass(context.Background())
		if s := c.status("req"); s.Phase != PhaseSucceeded || len(x.ranSpecs) != 1 {
			t.Fatalf("want Succeeded without a second run: %+v runs %d", s, len(x.ranSpecs))
		}
	})
	t.Run("an unfinished run blocks new requests until archived", func(t *testing.T) {
		p := policy(t, daily+catalog)
		c := newCluster()
		c.add("gone", "audit-v2", now.Add(-2*time.Hour), nil)
		x := &script{members: []string{"cp-a", "cp-b"}}
		r, _ := reconciler(t, p, c, x, now)
		calls := 0
		inner := r.Exec
		r.Exec = execFunc(func(ctx context.Context, s *spec.Spec, opt rollout.Options) (*journal.Journal, error) {
			before := opt.BeforeMember
			opt.BeforeMember = func(ctx context.Context, j *journal.Journal, m *journal.Member) error {
				if calls++; calls == 2 {
					delete(c.reqs, "gone") // the tenant deletes it between members
				}
				return before(ctx, j, m)
			}
			return inner.Run(ctx, s, opt)
		})
		r.Pass(context.Background())
		c.add("next", "audit-v2", now.Add(-time.Hour), nil)
		x.j = nil
		r.Exec = inner
		r.Pass(context.Background())
		if s := c.status("next"); s.Phase != PhasePending || s.Reason != "Blocked" || !strings.Contains(s.Message, "archive") {
			t.Fatalf("next must wait for the half-done run: %+v", s)
		}
		abs, _ := filepath.Abs(r.StateDir)
		dirs, _ := filepath.Glob(filepath.Join(abs, "*_gone_*"))
		files, _ := filepath.Glob(filepath.Join(dirs[0], "*.json"))
		if len(files) != 1 || os.WriteFile(files[0], []byte(`{"runID": "2026`), 0o600) != nil {
			t.Fatalf("journal %v", files)
		}
		r.Pass(context.Background())
		if s := c.status("next"); s.Phase != PhasePending || s.Reason != "Blocked" || !strings.Contains(s.Message, dirs[0]) {
			t.Fatalf("a journal that cannot be read may be a half-done run: %+v", s)
		}
		os.MkdirAll(filepath.Join(abs, "archive"), 0o700)
		if len(dirs) != 1 || os.Rename(dirs[0], filepath.Join(abs, "archive", filepath.Base(dirs[0]))) != nil {
			t.Fatalf("archive %v", dirs)
		}
		r.Pass(context.Background())
		if s := c.status("next"); s.Phase != PhaseSucceeded {
			t.Fatalf("after archiving: %+v", s)
		}
	})
	t.Run("take-over without the journal refuses to start over", func(t *testing.T) {
		p := policy(t, daily+catalog)
		c := newCluster()
		c.add("req", "audit-v2", now.Add(-time.Hour), func(r *Request) {
			r.Status = Status{Phase: PhaseHeld, Reason: "Interrupted", Runner: "runner-b", Journal: "/elsewhere/x",
				Members: []MemberStatus{{Node: "cp-a", State: "done"}, {Node: "cp-b", State: "pending"}}}
		})
		x := &script{members: []string{"cp-a", "cp-b"}}
		r, _ := reconciler(t, p, c, x, now)
		r.TakeOver = true
		r.Pass(context.Background())
		if s := c.status("req"); s.Reason != "JournalMissing" || len(x.ranSpecs) != 0 {
			t.Fatalf("%+v", s)
		}
	})
	t.Run("removing a running change from the catalog keeps the queue blocked", func(t *testing.T) {
		p := policy(t, daily+catalog)
		c := newCluster()
		c.add("running", "retired", now.Add(-2*time.Hour), func(r *Request) {
			r.Status = Status{Phase: PhaseHeld, Reason: "WindowClosed", Runner: "runner-a"}
		})
		c.add("next", "audit-v2", now.Add(-time.Hour), nil)
		x := &script{members: []string{"cp-a"}}
		r, _ := reconciler(t, p, c, x, now)
		r.Pass(context.Background())
		if s := c.status("running"); s.Phase != PhaseHeld || s.Reason != "ChangeUnavailable" {
			t.Fatalf("running: %+v", s)
		}
		if s := c.status("next"); s.Reason != "Queued" || len(x.ranSpecs) != 0 {
			t.Fatalf("next: %+v", s)
		}
	})
	t.Run("an unhealthy cluster holds without flapping", func(t *testing.T) {
		p := policy(t, daily+catalog)
		c := newCluster()
		c.add("req", "audit-v2", now.Add(-time.Hour), nil)
		x := &script{members: []string{"cp-a", "cp-b"}}
		r, _ := reconciler(t, p, c, x, now)
		inner := r.Exec
		unhealthy := false
		r.Exec = execFunc(func(ctx context.Context, s *spec.Spec, opt rollout.Options) (*journal.Journal, error) {
			if unhealthy {
				return x.j, &rollout.Error{Code: rollout.ExitGate, Msg: "not starting cp-b, the cluster is not healthy"}
			}
			before := opt.BeforeMember
			opt.BeforeMember = func(ctx context.Context, j *journal.Journal, m *journal.Member) error {
				if m.Node == "cp-b" {
					unhealthy = true
					return nil
				}
				return before(ctx, j, m)
			}
			j, err := inner.Run(ctx, s, opt)
			if unhealthy {
				x.j.Members[1].State = journal.StatePending
				x.j.Done = nil
				x.j.Save()
				return x.j, &rollout.Error{Code: rollout.ExitGate, Msg: "not starting cp-b, the cluster is not healthy"}
			}
			return j, err
		})
		r.Pass(context.Background())
		if s := c.status("req"); s.Phase != PhaseHeld || s.Reason != "Unhealthy" {
			t.Fatalf("%+v", s)
		}
		events := len(c.events)
		r.Pass(context.Background())
		r.Pass(context.Background())
		if s := c.status("req"); s.Reason != "Unhealthy" || len(c.events) != events {
			t.Fatalf("a held, still-unhealthy request must not emit events every pass: %d -> %d (%v)", events, len(c.events), c.events)
		}
	})
	t.Run("requests are read again under the lease", func(t *testing.T) {
		p := policy(t, daily+catalog)
		c := newCluster()
		c.add("req", "audit-v2", now.Add(-time.Hour), nil)
		lc := &leaseSpy{fakeCluster: c, ids: new([]string), onLease: func() {
			// Another runner finished it after our first read, before our lease.
			c.reqs["req"].Status = Status{Phase: PhaseSucceeded, Reason: "Succeeded"}
		}}
		x := &script{members: []string{"cp-a"}}
		r, _ := reconciler(t, p, lc, x, now)
		r.Pass(context.Background())
		if len(x.ranSpecs) != 0 || c.status("req").Phase != PhaseSucceeded {
			t.Fatalf("a stale read re-ran a finished request: runs %d %+v", len(x.ranSpecs), c.status("req"))
		}
	})
	t.Run("losing the lease stops the run", func(t *testing.T) {
		p := policy(t, daily+catalog)
		c := newCluster()
		c.add("req", "audit-v2", now.Add(-time.Hour), nil)
		calls := 0
		lc := &leaseSpy{fakeCluster: c, ids: new([]string), failAfter: 2, calls: &calls}
		x := &script{members: []string{"cp-a", "cp-b"}}
		r, _ := reconciler(t, p, lc, x, now)
		r.Pass(context.Background())
		if s := c.status("req"); s.Phase != PhaseHeld || s.Reason != "LeaseLost" || s.Progress != "1/2" {
			t.Fatalf("%+v", s)
		}
	})
}

// leaseSpy records lease identities and can start refusing renewals.
type leaseSpy struct {
	*fakeCluster
	ids       *[]string
	failAfter int
	calls     *int
	onLease   func()
}

func (l *leaseSpy) Lease(ctx context.Context, holder string, ttl time.Duration) error {
	if l.onLease != nil {
		l.onLease()
		l.onLease = nil
	}
	*l.ids = append(*l.ids, holder)
	if l.calls != nil {
		*l.calls++
		if l.failAfter > 0 && *l.calls > l.failAfter {
			return &LeaseHeldError{Holder: "thief", Until: time.Now().Add(time.Hour)}
		}
	}
	return l.fakeCluster.Lease(ctx, holder, ttl)
}

func TestRegressionFixes(t *testing.T) {
	now := at("2026-12-09T20:00:00Z")
	t.Run("a fresh request stopped before preflight passes stays ours", func(t *testing.T) {
		p := policy(t, daily+catalog)
		c := newCluster()
		c.add("req", "audit-v2", now.Add(-time.Hour), nil)
		x := &script{members: []string{"cp-a"}}
		r, _ := reconciler(t, p, c, x, now)
		inner := r.Exec
		r.Exec = execFunc(func(context.Context, *spec.Spec, rollout.Options) (*journal.Journal, error) {
			return nil, &rollout.Error{Code: rollout.ExitError, Msg: "list nodes: connection refused"}
		})
		r.Pass(context.Background())
		if s := c.status("req"); s.Phase != PhaseHeld || s.Reason != "Error" || s.Runner != "runner-a" {
			t.Fatalf("%+v", s)
		}
		r.Exec = inner
		r.Pass(context.Background())
		if s := c.status("req"); s.Phase != PhaseSucceeded {
			t.Fatalf("the next pass must run it, not call it another runner's: %+v", s)
		}
	})
	t.Run("a never-started active request with no runner is not OtherRunner", func(t *testing.T) {
		p := policy(t, daily+catalog)
		c := newCluster()
		c.add("req", "audit-v2", now.Add(-time.Hour), func(r *Request) { r.Status = Status{Phase: PhaseHeld, Reason: "Interrupted"} })
		x := &script{members: []string{"cp-a"}}
		r, _ := reconciler(t, p, c, x, now)
		r.Pass(context.Background())
		if s := c.status("req"); s.Phase != PhaseSucceeded {
			t.Fatalf("%+v", s)
		}
	})
	t.Run("a transient renewal error before a member is retried", func(t *testing.T) {
		p := policy(t, daily+catalog)
		c := newCluster()
		c.add("req", "audit-v2", now.Add(-time.Hour), nil)
		flaky := &flakyLease{fakeCluster: c, failOn: 2}
		x := &script{members: []string{"cp-a", "cp-b"}}
		r, _ := reconciler(t, p, flaky, x, now)
		r.Pass(context.Background())
		if s := c.status("req"); s.Phase != PhaseSucceeded {
			t.Fatalf("one failed renewal must not stop the run: %+v", s)
		}
	})
	t.Run("a dead pass's lease on this machine is reclaimed", func(t *testing.T) {
		p := policy(t, daily+catalog)
		c := newCluster()
		c.add("req", "audit-v2", now.Add(-time.Hour), nil)
		cmd := exec.Command("true")
		if err := cmd.Run(); err != nil {
			t.Skip(err)
		}
		dead := cmd.Process.Pid
		host, _ := os.Hostname()
		c.held, c.heldBy = true, fmt.Sprintf("runner-a#%s:%d-dead", host, dead)
		x := &script{members: []string{"cp-a"}}
		r, log := reconciler(t, p, c, x, now)
		r.Pass(context.Background())
		if s := c.status("req"); s.Phase != PhaseSucceeded || !strings.Contains(log.String(), "reclaimed") {
			t.Fatalf("%+v\n%s", s, log.String())
		}
		c2 := newCluster()
		c2.add("req", "audit-v2", now.Add(-time.Hour), nil)
		c2.held, c2.heldBy = true, fmt.Sprintf("runner-a#%s:%d-live", host, os.Getppid())
		r2, _ := reconciler(t, p, c2, &script{members: []string{"cp-a"}}, now)
		r2.Pass(context.Background())
		if c2.patches != 0 {
			t.Fatal("a live pass's lease must not be taken")
		}
		c3 := newCluster()
		c3.add("req", "audit-v2", now.Add(-time.Hour), nil)
		c3.held, c3.heldBy = true, fmt.Sprintf("runner-b#%s:%d-x", host, dead)
		r3, _ := reconciler(t, p, c3, &script{members: []string{"cp-a"}}, now)
		r3.Pass(context.Background())
		if c3.patches != 0 {
			t.Fatal("another runner's lease must never be reclaimed by pid")
		}
		c4 := newCluster()
		c4.add("req", "audit-v2", now.Add(-time.Hour), nil)
		c4.held, c4.heldBy = true, fmt.Sprintf("runner-a#other-machine:%d-x", dead)
		r4, _ := reconciler(t, p, c4, &script{members: []string{"cp-a"}}, now)
		r4.Pass(context.Background())
		if c4.patches != 0 {
			t.Fatal("the same --holder on another machine must not be reclaimed")
		}
	})
}

// flakyLease fails the failOn-th lease call with a plain API error.
type flakyLease struct {
	*fakeCluster
	n, failOn int
}

func (f *flakyLease) Lease(ctx context.Context, holder string, ttl time.Duration) error {
	f.n++
	if f.n == f.failOn {
		return fmt.Errorf("etcdserver: request timed out")
	}
	return f.fakeCluster.Lease(ctx, holder, ttl)
}
