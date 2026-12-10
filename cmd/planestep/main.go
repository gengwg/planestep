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
	"syscall"
	"time"

	"github.com/gengwg/planestep/internal/execx"
	"github.com/gengwg/planestep/internal/measure"
	"github.com/gengwg/planestep/internal/report"
	"github.com/gengwg/planestep/internal/rollout"
	"github.com/gengwg/planestep/internal/spec"
)

var version = "dev"

const usage = `planestep: gated, one-member-at-a-time changes to a Kubernetes control plane.

Usage:
  planestep plan    -f SPEC                 preflight and show what run would do (read-only)
  planestep run     -f SPEC [--retry-failed] apply to the next member(s); resumes a held run
  planestep report  -f SPEC [--json]        render the run's journal
  planestep measure -f SPEC [--from T --to T | --settled]
                                            audit volume per member over a window (read-only)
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
	fs := flag.NewFlagSet(cmd, flag.ExitOnError)
	file := fs.String("f", "", "rollout spec")
	state := fs.String("state", ".planestep", "state directory")
	retry := fs.Bool("retry-failed", false, "retry a member whose earlier attempt failed")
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
	eng := rollout.New(s, execx.OS{}, rollout.Options{StateDir: *state, Log: os.Stdout, Stdin: os.Stdin, RetryFailed: *retry})

	switch cmd {
	case "plan":
		exit(eng.Plan(ctx))
	case "run":
		exit(eng.Run(ctx))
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
	if s.Measure.AuditDir == "" {
		return fmt.Errorf("measure.auditDir is not set in the spec")
	}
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
		return nil
	}
	fmt.Print(res.Markdown(s.Measure.Top))
	return nil
}

func exit(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "planestep:", err)
	}
	os.Exit(rollout.Code(err))
}
