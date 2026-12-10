package spec

import (
	"strings"
	"testing"
	"time"
)

const minimal = `
remote: {ansible: {inventory: inv.ini}}
apply: {argv: [ansible-playbook, cluster.yml, "--limit={{host}}"]}
expect:
  files:
    - path: /etc/kubernetes/manifests/kube-apiserver.yaml
      change: allowed
      allow: ['--audit-log-maxbackup=']
`

func TestDefaults(t *testing.T) {
	s, err := Parse([]byte(minimal))
	if err != nil {
		t.Fatal(err)
	}
	if s.Hold.Mode != HoldExit || s.Kube.Namespace != "kube-system" || s.Apply.Timeout.Duration != 40*time.Minute {
		t.Fatalf("defaults: %+v", s)
	}
	if s.HostFor("cp-1") != "cp-1" {
		t.Fatal("host default")
	}
	id := s.RunID(time.Date(2026, 12, 10, 1, 0, 0, 0, time.UTC))
	if id != "20261210-010000-"+s.Hash[:8] {
		t.Fatalf("run id %q", id)
	}
	if s.SnapshotPath(id) != "/root/planestep-"+id {
		t.Fatal(s.SnapshotPath(id))
	}
}

func TestValidation(t *testing.T) {
	bad := []struct{ name, yaml, want string }{
		{"no member in apply", `
remote: {ansible: {inventory: i}}
apply: {argv: [ansible-playbook, cluster.yml]}
expect: {files: [{path: /a}]}`, "{{host}} or {{node}}"},
		{"no files", `
remote: {ansible: {inventory: i}}
apply: {argv: [x, "{{host}}"]}`, "expect.files is required"},
		{"relative path", `
remote: {ansible: {inventory: i}}
apply: {argv: [x, "{{host}}"]}
expect: {files: [{path: etc/x}]}`, "absolute path"},
		{"bad regexp", `
remote: {ansible: {inventory: i}}
apply: {argv: [x, "{{host}}"]}
expect: {files: [{path: /a, change: allowed, allow: ["("]}]}`, "missing closing"},
		{"allow on unchanged", `
remote: {ansible: {inventory: i}}
apply: {argv: [x, "{{host}}"]}
expect: {files: [{path: /a, allow: [x]}]}`, "need change allowed"},
		{"unknown field", `
remote: {ansible: {inventory: i}}
apply: {argv: [x, "{{host}}"]}
expect: {files: [{path: /a}]}
typo: 1`, "field typo not found"},
		{"hold command without argv", `
remote: {ansible: {inventory: i}}
apply: {argv: [x, "{{host}}"]}
expect: {files: [{path: /a}]}
hold: {mode: command}`, "hold.command.argv"},
		{"ansible without inventory", `
apply: {argv: [x, "{{host}}"]}
expect: {files: [{path: /a}]}`, "inventory is required"},
	}
	for _, c := range bad {
		t.Run(c.name, func(t *testing.T) {
			_, err := Parse([]byte(c.yaml))
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("want error containing %q, got %v", c.want, err)
			}
		})
	}
}

func TestExpand(t *testing.T) {
	got := Expand([]string{"--limit={{host}}", "{{node}}-{{run}}"}, map[string]string{"host": "h1", "node": "n1", "run": "r"})
	if got[0] != "--limit=h1" || got[1] != "n1-r" {
		t.Fatal(got)
	}
}

func TestHashChangesWithContent(t *testing.T) {
	a, _ := Parse([]byte(minimal))
	b, _ := Parse([]byte(minimal + "\nname: other\n"))
	if a.Hash == b.Hash {
		t.Fatal("hash should change with the spec")
	}
}
