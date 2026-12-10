package selfservice

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const minimalSpec = `
remote: {ansible: {inventory: inv}}
apply: {argv: [true, "{{host}}"]}
expect: {files: [{path: /a, change: required}]}
`

// policy writes a policy plus one change spec to a temp dir and loads it.
func policy(t *testing.T, body string) *Policy {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "change.yaml"), []byte(minimalSpec), 0o644); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "policy.yaml")
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	p, err := LoadPolicy(path)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

const catalog = `
changes:
  audit-v2: {spec: change.yaml, description: two more audit rules}
  flag-x: {spec: change.yaml, approval: true}
`

func at(s string) time.Time {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		panic(err)
	}
	return t
}

func TestWindowsAndExclusions(t *testing.T) {
	// 2026-12-08 is a Tuesday.
	p := policy(t, `
enabled: true
timeZone: America/Los_Angeles
minWindowLeft: 1h
windows:
  - {days: [Tue, thursday], start: "14:00", duration: 3h}
  - {days: [Sat], start: "22:00", duration: 4h}
exclusions:
  - {from: 2026-12-10T23:30:00Z, to: 2026-12-11T00:30:00Z, reason: launch}
`+catalog)
	cases := []struct {
		at        string
		open      bool
		end       string
		canStart  bool
		nextStart string
	}{
		// Tue 13:59 PT: closed; next start 14:00 PT.
		{"2026-12-08T21:59:00Z", false, "", false, "2026-12-08T22:00:00Z"},
		// Tue 14:00 PT: open until 17:00 PT.
		{"2026-12-08T22:00:00Z", true, "2026-12-09T01:00:00Z", true, "2026-12-08T22:00:00Z"},
		// Tue 16:30 PT: open, but only 30m left: no start; next is Thu 14:00 PT.
		{"2026-12-09T00:30:00Z", true, "2026-12-09T01:00:00Z", false, "2026-12-10T22:00:00Z"},
		// Thu 15:00 PT: open, but the exclusion at 15:30 PT clips the slot to 30m,
		// and after it ends only 30m of window remain: next start is Saturday.
		{"2026-12-10T23:00:00Z", true, "2026-12-10T23:30:00Z", false, "2026-12-13T06:00:00Z"},
		// Thu 15:45 PT: inside the exclusion; it ends 16:30 PT with 30m of window left,
		// too little, so the next start is Saturday 22:00 PT.
		{"2026-12-10T23:45:00Z", false, "", false, "2026-12-13T06:00:00Z"},
		// Sun 01:00 PT: Saturday's window runs past midnight until 02:00 PT.
		{"2026-12-13T09:00:00Z", true, "2026-12-13T10:00:00Z", true, "2026-12-13T09:00:00Z"},
	}
	for _, c := range cases {
		open, end := p.Slot(at(c.at))
		if open != c.open || (c.open && !end.Equal(at(c.end))) {
			t.Errorf("%s: slot %v %s, want %v %s", c.at, open, end.UTC().Format(time.RFC3339), c.open, c.end)
		}
		if got := p.CanStart(at(c.at)); got != c.canStart {
			t.Errorf("%s: canStart %v", c.at, got)
		}
		if got := p.NextStart(at(c.at)); !got.Equal(at(c.nextStart)) {
			t.Errorf("%s: next start %s, want %s", c.at, got.UTC().Format(time.RFC3339), c.nextStart)
		}
	}
}

func TestDailyAndNoWindow(t *testing.T) {
	p := policy(t, "enabled: true\nwindows: [{days: [daily], start: \"00:00\", duration: 24h}]\n"+catalog)
	now := at("2026-12-09T23:30:00Z")
	if !p.CanStart(now) {
		t.Fatal("a daily 24h window is always open")
	}
	if _, end := p.Slot(now); end.Sub(now) < 7*24*time.Hour {
		t.Fatalf("back-to-back windows form one slot, ends %s", end)
	}
	p = policy(t, "enabled: true\nwindows: [{days: [mon], start: \"10:00\", duration: 2h}]\nexclusions: [{from: 2026-12-01T00:00:00Z, to: 2027-03-01T00:00:00Z, reason: freeze}]\n"+catalog)
	if n := p.NextStart(now); !n.IsZero() {
		t.Fatalf("no start within 60 days during a long freeze, got %s", n)
	}
}

func TestPolicyValidation(t *testing.T) {
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "change.yaml"), []byte(minimalSpec), 0o644)
	bad := map[string]string{
		"no windows":       "enabled: true\n" + catalog,
		"bad day":          "windows: [{days: [funday], start: \"10:00\", duration: 2h}]\n" + catalog,
		"bad start":        "windows: [{days: [mon], start: \"10am\", duration: 2h}]\n" + catalog,
		"too short":        "windows: [{days: [mon], start: \"10:00\", duration: 30m}]\n" + catalog,
		"empty catalog":    "windows: [{days: [mon], start: \"10:00\", duration: 2h}]\n",
		"bad name":         "windows: [{days: [mon], start: \"10:00\", duration: 2h}]\nchanges: {Audit_V2: {spec: change.yaml}}\n",
		"missing spec":     "windows: [{days: [mon], start: \"10:00\", duration: 2h}]\nchanges: {a: {spec: nope.yaml}}\n",
		"unknown field":    "windwos: []\n",
		"bad zone":         "timeZone: Mars/Olympus\nwindows: [{days: [mon], start: \"10:00\", duration: 2h}]\n" + catalog,
		"inverted exclude": "windows: [{days: [mon], start: \"10:00\", duration: 2h}]\nexclusions: [{from: 2026-12-02T00:00:00Z, to: 2026-12-01T00:00:00Z}]\n" + catalog,
	}
	for name, body := range bad {
		path := filepath.Join(dir, "p.yaml")
		os.WriteFile(path, []byte(body), 0o644)
		if _, err := LoadPolicy(path); err == nil {
			t.Errorf("%s: want an error", name)
		}
	}
	p := policy(t, "windows: [{days: [mon], start: \"10:00\", duration: 2h}]\nkube: {context: tenant-a}\n"+catalog)
	if p.Enabled || p.Namespace != "planestep-system" || p.Lease.Name != "planestep" || p.MinWindowLeft.Duration != time.Hour {
		t.Fatalf("defaults: %+v", p)
	}
	s, err := p.LoadChange("audit-v2")
	if err != nil || s.Kube.Context != "tenant-a" || s.Kube.Namespace != "kube-system" || s.Hold.Mode != "none" {
		t.Fatalf("a catalog spec runs on the policy's cluster without holds: %+v %v", s, err)
	}
	if _, err := p.LoadChange("nope"); err == nil || !strings.Contains(err.Error(), "catalog") {
		t.Fatal(err)
	}
}

func TestShippedPoliciesLoad(t *testing.T) {
	for _, path := range []string{"../../e2e/selfservice/policy.yaml", "../../examples/selfservice-policy.yaml"} {
		p, err := LoadPolicy(path)
		if err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		for _, n := range p.ChangeNames() {
			if _, err := p.LoadChange(n); err != nil {
				t.Fatalf("%s: %s: %v", path, n, err)
			}
		}
	}
}

func TestWindowStartsByWallClockAcrossDST(t *testing.T) {
	// US daylight saving starts Sunday 2027-03-14 at 02:00 local.
	p := policy(t, "enabled: true\ntimeZone: America/New_York\nwindows: [{days: [sun], start: \"14:00\", duration: 2h}]\n"+catalog)
	if got := p.NextStart(at("2027-03-14T05:00:00Z")); !got.Equal(at("2027-03-14T18:00:00Z")) {
		t.Fatalf("14:00 EDT is 18:00Z, got %s", got.UTC())
	}
	if open, _ := p.Slot(at("2027-03-14T17:30:00Z")); open {
		t.Fatal("13:30 EDT is before the window")
	}
}

func TestDailyWindowSeamlessAcrossFallBack(t *testing.T) {
	// US daylight saving ends Sunday 2026-11-01; that day has 25 hours.
	p := policy(t, "enabled: true\ntimeZone: America/Los_Angeles\nwindows: [{days: [daily], start: \"00:00\", duration: 24h}]\n"+catalog)
	for _, ts := range []string{"2026-11-02T07:30:00Z", "2026-11-01T07:30:00Z", "2026-11-01T09:30:00Z"} {
		if open, _ := p.Slot(at(ts)); !open {
			t.Errorf("%s: an always-open policy must not close for an hour at fall-back", ts)
		}
	}
	p = policy(t, "enabled: true\ntimeZone: America/Los_Angeles\nwindows: [{days: [sun], start: \"00:30\", duration: 3h}]\n"+catalog)
	if _, end := p.Slot(at("2026-11-01T08:00:00Z")); !end.Equal(at("2026-11-01T11:30:00Z")) {
		t.Errorf("00:30-03:30 by the wall clock ends 03:30 PST, got %s", end.UTC())
	}
}

func TestMoreValidation(t *testing.T) {
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "change.yaml"), []byte(minimalSpec), 0o644)
	win := "windows: [{days: [mon], start: \"10:00\", duration: 2h}]\n"
	for name, body := range map[string]string{
		"member > min": "memberWindowLeft: 2h\n" + win + catalog,
		"negative":     "minWindowLeft: -1h\n" + win + catalog,
		"monkey":       "windows: [{days: [monkey], start: \"10:00\", duration: 2h}]\n" + catalog,
		"namespace":    "kube: {namespace: kube-system}\n" + win + catalog,
		"short lease":  "lease: {duration: 1m}\n" + win + catalog,
		"tiny window":  "minWindowLeft: 1s\nmemberWindowLeft: 1s\nwindows: [{days: [mon], start: \"10:00\", duration: 10s}]\n" + catalog,
	} {
		path := filepath.Join(dir, "p.yaml")
		os.WriteFile(path, []byte(body), 0o644)
		if _, err := LoadPolicy(path); err == nil {
			t.Errorf("%s: want an error", name)
		}
	}
	path := filepath.Join(dir, "p.yaml")
	os.WriteFile(path, []byte("windows: [{days: [Monday, sat], start: \"10:00\", duration: 2h}]\n"+catalog), 0o644)
	if _, err := LoadPolicy(path); err != nil {
		t.Errorf("full and short day names: %v", err)
	}
}
