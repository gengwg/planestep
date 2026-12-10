// Package selfservice lets a cluster's tenant request a control-plane change from a
// catalog the operator keeps in git, and runs admitted requests inside the operator's
// maintenance windows with the rollout engine.
package selfservice

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"
	_ "time/tzdata" // window time zones must resolve on hosts without zoneinfo

	"gopkg.in/yaml.v3"

	"github.com/gengwg/planestep/internal/spec"
)

// Policy is the operator's side of self-service for one cluster: what may be
// requested, when it may run and with how much notice. It lives in git; the
// tenant never edits it.
type Policy struct {
	// Enabled must be true for anything to run. A missing or disabled policy
	// runs nothing (fail closed).
	Enabled bool `yaml:"enabled"`
	// Kube names the cluster: kubeconfig and context. It replaces those two in
	// every catalog spec.
	Kube spec.Kube `yaml:"kube"`
	// Namespace holds the ControlPlaneChange requests and the lease. Default
	// planestep-system.
	Namespace string `yaml:"namespace"`
	// Lease serializes runners on the cluster. If you rename it, change the
	// runner Role's resourceNames to match. Default planestep, 2h.
	Lease struct {
		Name     string        `yaml:"name"`
		Duration spec.Duration `yaml:"duration"`
	} `yaml:"lease"`
	// TimeZone for windows, an IANA name. Default UTC.
	TimeZone string `yaml:"timeZone"`
	// Notice is the minimum time from a request's creation to its start.
	Notice spec.Duration `yaml:"notice"`
	// MinWindowLeft: a request starts only with at least this much of the window
	// left. Default 1h.
	MinWindowLeft spec.Duration `yaml:"minWindowLeft"`
	// MemberWindowLeft: the next member starts only with at least this much of the
	// window left; otherwise the run holds until the next window. Default 15m.
	MemberWindowLeft spec.Duration     `yaml:"memberWindowLeft"`
	Windows          []Window          `yaml:"windows"`
	Exclusions       []Exclusion       `yaml:"exclusions"`
	Changes          map[string]Change `yaml:"changes"`

	Path string         `yaml:"-"`
	loc  *time.Location `yaml:"-"`
}

// Window is a recurring maintenance window: on each listed day, from Start for
// Duration (it may run past midnight).
type Window struct {
	Days     []string      `yaml:"days"`
	Start    string        `yaml:"start"`
	Duration spec.Duration `yaml:"duration"`

	days  map[time.Weekday]bool
	start time.Duration
}

// Exclusion is a one-off period when nothing starts, whatever the windows say.
// Times without an offset are UTC, not the policy's timeZone.
type Exclusion struct {
	From   time.Time `yaml:"from"`
	To     time.Time `yaml:"to"`
	Reason string    `yaml:"reason"`
}

// Change is one catalog entry a tenant may request by name.
type Change struct {
	// Spec is a planestep rollout spec, relative to the policy file. Its kube
	// settings and hold are replaced by the policy's: self-service runs straight
	// through inside the window.
	Spec        string `yaml:"spec"`
	Description string `yaml:"description"`
	// Approval means the request runs only once spec.approved is true: the
	// operator proposes, the tenant approves.
	Approval bool `yaml:"approval"`
}

var changeName = regexp.MustCompile(`^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$`)

var weekdays = map[string]time.Weekday{
	"sun": time.Sunday, "mon": time.Monday, "tue": time.Tuesday, "wed": time.Wednesday,
	"thu": time.Thursday, "fri": time.Friday, "sat": time.Saturday,
}

var fullDays = map[string]time.Weekday{
	"sunday": time.Sunday, "monday": time.Monday, "tuesday": time.Tuesday, "wednesday": time.Wednesday,
	"thursday": time.Thursday, "friday": time.Friday, "saturday": time.Saturday,
}

// LoadPolicy reads and validates a policy file.
func LoadPolicy(path string) (*Policy, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var p Policy
	dec := yaml.NewDecoder(bytes.NewReader(b))
	dec.KnownFields(true)
	if err := dec.Decode(&p); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	p.Path = path
	if err := p.init(); err != nil {
		return nil, fmt.Errorf("%s: invalid policy:\n  - %s", path, strings.ReplaceAll(err.Error(), "\n", "\n  - "))
	}
	return &p, nil
}

func (p *Policy) init() error {
	var problems []string
	add := func(f string, a ...any) { problems = append(problems, fmt.Sprintf(f, a...)) }
	p.Kube.Kubeconfig = spec.ExpandHome(p.Kube.Kubeconfig)
	if p.Namespace == "" {
		p.Namespace = "planestep-system"
	}
	if p.Lease.Name == "" {
		p.Lease.Name = "planestep"
	}
	if p.Lease.Duration.Duration == 0 {
		p.Lease.Duration.Duration = 2 * time.Hour
	}
	if p.MinWindowLeft.Duration == 0 {
		p.MinWindowLeft.Duration = time.Hour
	}
	if p.MemberWindowLeft.Duration == 0 {
		p.MemberWindowLeft.Duration = 15 * time.Minute
	}
	if p.TimeZone == "" {
		p.TimeZone = "UTC"
	}
	loc, err := time.LoadLocation(p.TimeZone)
	if err != nil {
		add("timeZone %q: %v", p.TimeZone, err)
		loc = time.UTC
	}
	p.loc = loc
	if p.Notice.Duration < 0 || p.MinWindowLeft.Duration < 0 || p.MemberWindowLeft.Duration < 0 {
		add("notice, minWindowLeft and memberWindowLeft must not be negative")
	}
	if p.MemberWindowLeft.Duration > p.MinWindowLeft.Duration {
		add("memberWindowLeft (%s) must not exceed minWindowLeft (%s): a run would start and hold at once", p.MemberWindowLeft.Duration, p.MinWindowLeft.Duration)
	}
	if p.Lease.Duration.Duration < 10*time.Minute {
		add("lease.duration must be at least 10m (it is renewed every quarter of it)")
	}
	if p.Kube.Namespace != "" {
		add("kube.namespace is not used here: set the control-plane namespace in the catalog specs")
	}
	if len(p.Windows) == 0 {
		add("at least one window is required (for any time, use days: [daily], start: \"00:00\", duration: 24h)")
	}
	for i := range p.Windows {
		w := &p.Windows[i]
		w.days = map[time.Weekday]bool{}
		for _, d := range w.Days {
			d = strings.ToLower(strings.TrimSpace(d))
			if d == "daily" {
				for _, wd := range weekdays {
					w.days[wd] = true
				}
				continue
			}
			wd, ok := weekdays[d]
			if !ok {
				wd, ok = fullDays[d]
			}
			if !ok {
				add("windows[%d]: unknown day %q", i, d)
				continue
			}
			w.days[wd] = true
		}
		if len(w.days) == 0 {
			add("windows[%d]: no days", i)
		}
		st, err := time.Parse("15:04", w.Start)
		if err != nil {
			add("windows[%d]: start %q is not HH:MM", i, w.Start)
		}
		w.start = time.Duration(st.Hour())*time.Hour + time.Duration(st.Minute())*time.Minute
		if w.Duration.Duration < time.Minute || w.Duration.Duration > 7*24*time.Hour {
			add("windows[%d]: duration must be between 1m and 168h", i)
		}
		if w.Duration.Duration < p.MinWindowLeft.Duration {
			add("windows[%d]: duration %s is shorter than minWindowLeft %s, so nothing could ever start", i, w.Duration.Duration, p.MinWindowLeft.Duration)
		}
	}
	for i, x := range p.Exclusions {
		if !x.To.After(x.From) {
			add("exclusions[%d]: to must be after from", i)
		}
	}
	if len(p.Changes) == 0 {
		add("changes: the catalog is empty")
	}
	for _, name := range p.ChangeNames() {
		c := p.Changes[name]
		if !changeName.MatchString(name) || len(name) > 63 {
			add("changes.%s: name must be lower-case letters, digits, '-' and '.'", name)
		}
		if c.Spec == "" {
			add("changes.%s: spec is required", name)
			continue
		}
		if _, err := p.LoadChange(name); err != nil {
			add("changes.%s: %v", name, err)
		}
	}
	if len(problems) > 0 {
		return fmt.Errorf("%s", strings.Join(problems, "\n"))
	}
	return nil
}

// ChangeNames returns the catalog names, sorted.
func (p *Policy) ChangeNames() []string {
	names := make([]string, 0, len(p.Changes))
	for n := range p.Changes {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

// LoadChange loads a catalog entry's rollout spec with the policy's cluster and a
// straight-through hold applied.
func (p *Policy) LoadChange(name string) (*spec.Spec, error) {
	c, ok := p.Changes[name]
	if !ok {
		return nil, fmt.Errorf("no change %q in the catalog", name)
	}
	path := c.Spec
	if !filepath.IsAbs(path) {
		path = filepath.Join(filepath.Dir(p.Path), path)
	}
	s, err := spec.Load(path)
	if err != nil {
		return nil, err
	}
	// The policy names the cluster; the spec keeps the rest of its kube settings
	// (the control-plane namespace, for one).
	s.Kube.Kubeconfig, s.Kube.Context = p.Kube.Kubeconfig, p.Kube.Context
	s.Hold = spec.Hold{Mode: spec.HoldNone}
	return s, nil
}
