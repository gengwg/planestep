package gate

import (
	"reflect"
	"strings"
	"testing"

	"github.com/gengwg/planestep/internal/spec"
)

func load(t *testing.T, files string) *spec.Spec {
	t.Helper()
	s, err := spec.Parse([]byte(`
remote: {ansible: {inventory: inv}}
apply: {argv: [true, "{{host}}"]}
expect:
  files:
` + files))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

const manifest = `spec:
  containers:
  - command:
    - kube-apiserver
    - --audit-log-maxbackup=10
    - --audit-log-maxsize=100
    - --etcd-certfile=/etc/ssl/etcd/node-a.pem
`

func TestDiff(t *testing.T) {
	a := strings.Split("x\ny\nz", "\n")
	b := strings.Split("x\nY\nz\nw", "\n")
	add, rm := Diff(a, b)
	if !reflect.DeepEqual(add, []string{"Y", "w"}) || !reflect.DeepEqual(rm, []string{"y"}) {
		t.Fatalf("add %q rm %q", add, rm)
	}
	add, rm = Diff(nil, nil)
	if add != nil || rm != nil {
		t.Fatalf("empty diff: %q %q", add, rm)
	}
}

func TestAllowedFlagChangePasses(t *testing.T) {
	s := load(t, `
  - path: /etc/kubernetes/manifests/kube-apiserver.yaml
    change: required
    allow: ['^\s*- --audit-log-maxbackup=\d+$']
`)
	after := strings.Replace(manifest, "maxbackup=10", "maxbackup=30", 1)
	r := Check(&s.Expect.Files[0], manifest, after)
	if len(r.Problems) != 0 {
		t.Fatalf("problems: %v", r.Problems)
	}
	if !r.Changed || len(r.Added) != 1 || len(r.Removed) != 1 {
		t.Fatalf("diff: %+v", r)
	}
}

func TestUndeclaredFlagChangeRefused(t *testing.T) {
	s := load(t, `
  - path: /etc/kubernetes/manifests/kube-apiserver.yaml
    change: allowed
    allow: ['^\s*- --audit-log-maxbackup=\d+$']
`)
	after := strings.Replace(manifest, "node-a.pem", "node-b.pem", 1)
	r := Check(&s.Expect.Files[0], manifest, after)
	if len(r.Problems) != 2 {
		t.Fatalf("want 2 problems (added and removed etcd line), got %v", r.Problems)
	}
	if !strings.Contains(r.Problems[0], "etcd-certfile") {
		t.Fatalf("problem should name the line: %v", r.Problems)
	}
}

func TestUnchangedFileThatChangesIsRefused(t *testing.T) {
	s := load(t, `
  - path: /etc/kubernetes/manifests/kube-scheduler.yaml
`)
	r := Check(&s.Expect.Files[0], "a\n", "b\n")
	if len(r.Problems) != 1 || !strings.Contains(r.Problems[0], "expected unchanged") {
		t.Fatalf("problems: %v", r.Problems)
	}
}

func TestRequiredChangeMissingIsRefused(t *testing.T) {
	s := load(t, `
  - path: /etc/kubernetes/audit-policy.yaml
    change: required
`)
	r := Check(&s.Expect.Files[0], "rules: []\n", "rules: []\n")
	if len(r.Problems) != 1 || !strings.Contains(r.Problems[0], "required") {
		t.Fatalf("problems: %v", r.Problems)
	}
}

func TestCountAndSHA(t *testing.T) {
	s := load(t, `
  - path: /etc/kubernetes/audit-policy.yaml
    change: required
    sha256: dededededededededededededededededededededededededededededededede
    count: {pattern: '^\s*- level:', before: 2, after: 3}
`)
	before := "rules:\n  - level: None\n  - level: Metadata\n"
	after := before + "  - level: Request\n"
	r := Check(&s.Expect.Files[0], before, after)
	if *r.CountBefore != 2 || *r.CountAfter != 3 {
		t.Fatalf("counts %d %d", *r.CountBefore, *r.CountAfter)
	}
	if len(r.Problems) != 1 || !strings.Contains(r.Problems[0], "sha256") {
		t.Fatalf("want only the sha problem, got %v", r.Problems)
	}
	if p := CheckBefore(&s.Expect.Files[0], after); len(p) != 1 {
		t.Fatalf("CheckBefore on the already-changed file should refuse: %v", p)
	}
}

func TestSummaryAndOK(t *testing.T) {
	s := load(t, `
  - path: /a
    change: allowed
  - path: /b
`)
	res := Result{Files: []FileResult{Check(&s.Expect.Files[0], "1\n", "2\n"), Check(&s.Expect.Files[1], "x\n", "x\n")}}
	if !res.OK() {
		t.Fatalf("problems: %v", res.Problems())
	}
	sum := res.Summary()
	if len(sum) != 2 || !strings.Contains(sum[0], "+1/-1") || !strings.Contains(sum[1], "unchanged") {
		t.Fatalf("summary %q", sum)
	}
}

func TestCheckInMissingFiles(t *testing.T) {
	none, empty, pod := map[string]string{}, map[string]string{"/x": ""}, map[string]string{"/x": "kind: Pod\n"}
	for _, tc := range []struct {
		change        string
		before, after map[string]string
		problem       string
	}{
		{spec.ChangeAllowed, none, pod, ""},
		{spec.ChangeRequired, none, pod, ""},
		{spec.ChangeUnchanged, none, pod, "created but expected unchanged"},
		{spec.ChangeUnchanged, none, empty, "created but expected unchanged"},
		{spec.ChangeAllowed, none, none, "does not exist before or after"},
		{spec.ChangeRequired, none, none, "a change was required"},
		{spec.ChangeUnchanged, none, none, ""},
		{spec.ChangeUnchanged, pod, none, "removed"},
		{spec.ChangeAllowed, pod, none, "removed"},
		{spec.ChangeAllowed, empty, none, "removed"},
	} {
		r := CheckIn(&spec.FileExpect{Path: "/x", Change: tc.change}, tc.before, tc.after)
		got := strings.Join(r.Problems, "; ")
		if (tc.problem == "") != (got == "") || !strings.Contains(got, tc.problem) {
			t.Errorf("%s %v -> %v: %q, want %q", tc.change, tc.before, tc.after, got, tc.problem)
		}
	}
}
