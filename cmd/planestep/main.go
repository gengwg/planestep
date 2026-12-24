// Command planestep changes a Kubernetes control plane one member at a time, with a
// snapshot, a diff gate and a restart check around each member.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"os/user"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/gengwg/planestep/deploy"
	"github.com/gengwg/planestep/internal/execx"
	"github.com/gengwg/planestep/internal/journal"
	"github.com/gengwg/planestep/internal/measure"
	"github.com/gengwg/planestep/internal/report"
	"github.com/gengwg/planestep/internal/rollout"
	"github.com/gengwg/planestep/internal/selfservice"
	"github.com/gengwg/planestep/internal/spec"
)

var version = "dev"

const usage = `planestep: gated, one-member-at-a-time changes to a Kubernetes control plane.

Usage:
  planestep plan    -f SPEC [--resume RUN]  preflight and show what run would do (read-only)
  planestep run     -f SPEC [--retry-failed] [--resume RUN] [--lease NS/NAME]
                                            apply to the next member(s); resumes a held run
  planestep report  -f SPEC [--json]        render the run's journal
  planestep measure -f SPEC [--from T --to T | --settled]
                                            audit volume per member over a window (read-only)
  planestep reconcile -p POLICY [--watch D] [--holder ID] [--take-over]
                                            self-service: admit, schedule and run
                                            ControlPlaneChange requests (one pass, or every D)
  planestep manifests                       print the ControlPlaneChange CRD and RBAC
  planestep version

Common flags:
  -f SPEC       rollout spec (YAML)
  --state DIR   journal and apply logs (default .planestep)

Exit codes: 0 done, 1 error, 2 preflight or gate refused, 3 held between members.
`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(1)
	}
	cmd, args := os.Args[1], os.Args[2:]
	if cmd == "version" {
		fmt.Println(version)
		return
	}
	if cmd == "-h" || cmd == "--help" || cmd == "help" {
		fmt.Print(usage)
		return
	}
	if cmd == "manifests" {
		fmt.Print(deploy.CRD + "---\n" + deploy.RBAC)
		return
	}
	if cmd == "reconcile" {
		exit(runReconcile(args))
	}
	fs := flag.NewFlagSet(cmd, flag.ExitOnError)
	file := fs.String("f", "", "rollout spec")
	state := fs.String("state", ".planestep", "state directory")
	retry := fs.Bool("retry-failed", false, "retry a member whose earlier attempt failed")
	resume := fs.String("resume", "", "go on with this unfinished run under a spec edited since it started: every member again, against the run's original snapshots")
	lease := fs.String("lease", "", "run: hold this cluster Lease (NAMESPACE/NAME, e.g. planestep-system/planestep) so self-service passes wait")
	asJSON := fs.Bool("json", false, "print JSON")
	from := fs.String("from", "", "window start, RFC3339")
	to := fs.String("to", "", "window end, RFC3339")
	settled := fs.Bool("settled", false, "the first whole hour after the run's last member finished")
	_ = fs.Parse(args)
	if *file == "" {
		fmt.Fprintln(os.Stderr, "-f SPEC is required")
		os.Exit(1)
	}
	s, err := spec.Load(*file)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	opt := rollout.Options{StateDir: *state, Log: os.Stdout, Stdin: os.Stdin, RetryFailed: *retry, Resume: *resume}
	leaveLease := func(bool) {}
	if cmd == "run" && *lease != "" {
		if leaveLease, err = holdLease(s, *lease, &opt); err != nil {
			exit(err)
		}
	}
	eng := rollout.New(s, execx.OS{}, opt)

	switch cmd {
	case "plan":
		exit(eng.Plan(ctx))
	case "run":
		err := eng.Run(ctx)
		leaveLease(eng.PartWay())
		exit(err)
	case "report":
		j, err := eng.Journal()
		if err != nil {
			exit(err)
		}
		if *asJSON {
			b, _ := json.MarshalIndent(j, "", "  ")
			fmt.Println(string(b))
			return
		}
		fmt.Print(report.Markdown(j))
	case "measure":
		exit(runMeasure(ctx, eng, s, *from, *to, *settled, *asJSON))
	default:
		fmt.Fprint(os.Stderr, usage)
		os.Exit(1)
	}
}

func runMeasure(ctx context.Context, eng *rollout.Engine, s *spec.Spec, from, to string, settled, asJSON bool) error {
	j, err := eng.Journal()
	var hosts []string
	if err == nil {
		for _, m := range j.Members {
			hosts = append(hosts, m.Host)
		}
	} else {
		for _, n := range s.Members.Nodes {
			hosts = append(hosts, s.HostFor(n))
		}
	}
	if len(hosts) == 0 {
		return fmt.Errorf("no hosts: run first, or list members.nodes in the spec")
	}
	var f, t time.Time
	switch {
	case settled:
		if j == nil || j.Done == nil {
			return fmt.Errorf("--settled needs a finished run")
		}
		f = j.Done.Truncate(time.Hour).Add(time.Hour)
		t = f.Add(time.Hour)
		if now := time.Now(); now.Before(t) {
			return fmt.Errorf("the settled hour %s-%s UTC is not over yet; rerun after %s", f.Format("15:04"), t.Format("15:04"), t.Local().Format("15:04 MST"))
		}
	default:
		if f, err = time.Parse(time.RFC3339, from); err != nil {
			return fmt.Errorf("--from: %w", err)
		}
		if t, err = time.Parse(time.RFC3339, to); err != nil {
			return fmt.Errorf("--to: %w", err)
		}
	}
	res := measure.Run(ctx, eng.Remote(), hosts, s.Measure.AuditDir, s.Measure.Manifest, f, t)
	if asJSON {
		b, _ := json.MarshalIndent(res, "", "  ")
		fmt.Println(string(b))
		return res.Failed()
	}
	fmt.Print(res.Markdown(s.Measure.Top))
	return res.Failed()
}

func exit(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "planestep:", err)
	}
	os.Exit(rollout.Code(err))
}

func runReconcile(args []string) error {
	fs := flag.NewFlagSet("reconcile", flag.ExitOnError)
	policy := fs.String("p", "", "self-service policy (YAML)")
	state := fs.String("state", ".planestep", "state directory; use the same one for every pass on this machine")
	watch := fs.Duration("watch", 0, "run a pass every D until stopped (default: one pass)")
	holder := fs.String("holder", defaultHolder(), "this runner's name in request status and on the lease; one per machine")
	takeOver := fs.Bool("take-over", false, "resume a request another runner or state directory started; copy its journal directory into --state first")
	_ = fs.Parse(args)
	if *policy == "" {
		return fmt.Errorf("-p POLICY is required")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	for {
		// Reload each pass: the policy lives in git and may change between passes.
		p, err := selfservice.LoadPolicy(*policy)
		if err != nil {
			if *watch == 0 {
				return err
			}
			fmt.Fprintln(os.Stderr, "planestep: policy does not load; skipping this pass:", err)
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(*watch):
			}
			continue
		}
		r := &selfservice.Reconciler{
			Policy: p, Cluster: selfservice.NewKubectl(p, execx.OS{}, time.Now), Exec: selfservice.Engine{Runner: execx.OS{}},
			StateDir: *state, Holder: *holder, TakeOver: *takeOver, Log: os.Stdout, Now: time.Now,
		}
		if err := r.Pass(ctx); err != nil {
			if *watch == 0 {
				return err
			}
			fmt.Fprintln(os.Stderr, "planestep: pass failed:", err)
		}
		if *watch == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(*watch):
		}
	}
}

func defaultHolder() string {
	h, _ := os.Hostname()
	u := "unknown"
	if cu, err := user.Current(); err == nil {
		u = cu.Username
	}
	return "planestep@" + h + "/" + u
}

// holdLease makes a run hold the cluster Lease and renew it before each member. The run
// takes it only once nothing in its state directory refuses it, and leave does nothing
// before that, so a refused run cannot clear the Lease of the run it was refused for.
//
// leave gives the Lease back, unless the run is part-way: whether it is held, refused or
// interrupted, no other runner may start on a partly changed control plane. The next run
// from the same state directory renews it; it lapses on its own after 2h.
func holdLease(s *spec.Spec, ref string, opt *rollout.Options) (leave func(partWay bool), err error) {
	ns, name, ok := strings.Cut(ref, "/")
	if !ok || ns == "" || name == "" {
		return nil, fmt.Errorf("--lease wants NAMESPACE/NAME, got %q", ref)
	}
	dir, err := filepath.Abs(opt.StateDir)
	if err != nil {
		return nil, err
	}
	const ttl = 2 * time.Hour
	holder := defaultHolder() + ":" + dir // a run is its state directory, not its user
	l := selfservice.NewLease(s.Kube, ns, name, execx.OS{}, time.Now)
	taken := false
	opt.Start = func(ctx context.Context) error {
		if err := l.Lease(ctx, holder, ttl); err != nil {
			return &rollout.Error{Code: rollout.ExitGate, Msg: "lease " + ref + ": " + err.Error()}
		}
		taken = true
		return nil
	}
	opt.BeforeMember = func(ctx context.Context, _ *journal.Journal, _ *journal.Member) error {
		return l.Lease(ctx, holder, ttl)
	}
	return func(partWay bool) {
		if !taken {
			return
		}
		if partWay {
			fmt.Fprintf(os.Stderr, "planestep: keeping lease %s while this run is part-way; go on with the same --state and --lease within 2h\n", ref)
			return
		}
		c, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := l.ReleaseLease(c, holder); err != nil {
			fmt.Fprintln(os.Stderr, "planestep: release lease:", err)
		}
	}, nil
}
