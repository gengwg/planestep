package remote

import (
	"context"
	"strings"
	"testing"

	"github.com/gengwg/planestep/internal/execx"
	"github.com/gengwg/planestep/internal/spec"
)

func TestParseAdhoc(t *testing.T) {
	out := "[WARNING]: something\ncp-1 | CHANGED | rc=0 >>\nline one\nline two\n"
	got, err := parseAdhoc(out, "cp-1")
	if err != nil || got != "line one\nline two" {
		t.Fatalf("got %q %v", got, err)
	}
	if _, err := parseAdhoc("cp-1 | FAILED | rc=2 >>\nboom\n", "cp-1"); err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("failed result: %v", err)
	}
	if _, err := parseAdhoc("cp-1 | UNREACHABLE! => {\"msg\": \"ssh\"}\n", "cp-1"); err == nil {
		t.Fatal("unreachable should error")
	}
	if _, err := parseAdhoc("other | CHANGED | rc=0 >>\nx\n", "cp-1"); err == nil {
		t.Fatal("a result for another host must not count")
	}
	got, err = parseAdhoc("cp-1 | CHANGED | rc=0 >>\nmine\ncp-10 | CHANGED | rc=0 >>\ntheirs\n", "cp-1")
	if err != nil || got != "mine" {
		t.Fatalf("body must stop at the next host's header: %q %v", got, err)
	}
}

func TestAnsibleArgv(t *testing.T) {
	s, err := spec.Parse([]byte(`
remote: {ansible: {inventory: /inv.ini, args: ["-e", "x=1"], dir: /ks}}
apply: {argv: [true, "{{host}}"]}
expect: {files: [{path: /a}]}`))
	if err != nil {
		t.Fatal(err)
	}
	f := &execx.Fake{Fn: func(c execx.Cmd) (execx.Result, error) {
		return execx.Result{Stdout: []byte("cp-1 | CHANGED | rc=0 >>\nok\n")}, nil
	}}
	out, err := New(s, f).Shell(context.Background(), "cp-1", "echo ok")
	if err != nil || out != "ok" {
		t.Fatalf("%q %v", out, err)
	}
	c := f.Ran()[0]
	want := "ansible -i /inv.ini cp-1 -b -m ansible.builtin.shell -a echo ok -e x=1"
	if strings.Join(c.Argv, " ") != want || c.Dir != "/ks" {
		t.Fatalf("argv %q dir %q", strings.Join(c.Argv, " "), c.Dir)
	}
}

func TestAnsibleRawNoBecome(t *testing.T) {
	s, err := spec.Parse([]byte(`
remote: {ansible: {inventory: inv, module: ansible.builtin.raw, become: false}}
apply: {argv: [true, "{{host}}"]}
expect: {files: [{path: /a}]}`))
	if err != nil {
		t.Fatal(err)
	}
	f := &execx.Fake{Fn: func(c execx.Cmd) (execx.Result, error) {
		return execx.Result{Stdout: []byte("h | CHANGED | rc=0 >>\nok\n")}, nil
	}}
	if _, err := New(s, f).Shell(context.Background(), "h", "true"); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(f.Ran()[0].Argv, " "); got != "ansible -i inv h -m ansible.builtin.raw -a true" {
		t.Fatalf("%q", got)
	}
}

func TestSSHQuoting(t *testing.T) {
	s, _ := spec.Parse([]byte(`
remote: {kind: ssh, ssh: {user: admin}}
apply: {argv: [true, "{{host}}"]}
expect: {files: [{path: /a}]}`))
	f := &execx.Fake{Fn: func(c execx.Cmd) (execx.Result, error) { return execx.Result{Stdout: []byte("x")}, nil }}
	if _, err := New(s, f).Shell(context.Background(), "h", "echo 'a'"); err != nil {
		t.Fatal(err)
	}
	argv := f.Ran()[0].Argv
	if argv[len(argv)-3] != "--" || argv[len(argv)-2] != "admin@h" || argv[len(argv)-1] != `sudo -n sh -c 'echo '\''a'\'''` {
		t.Fatalf("%q", argv)
	}
}

func TestResolve(t *testing.T) {
	s, _ := spec.Parse([]byte(`
remote: {ansible: {inventory: inv}}
apply: {argv: [true, "{{host}}"]}
expect: {files: [{path: /a}]}`))
	out := "  hosts (1):\n    cp-1\n"
	f := &execx.Fake{Fn: func(c execx.Cmd) (execx.Result, error) { return execx.Result{Stdout: []byte(out)}, nil }}
	r := New(s, f)
	if err := r.Resolve(context.Background(), "cp-1"); err != nil {
		t.Fatal(err)
	}
	out = "  hosts (2):\n    cp-1\n    cp-2\n"
	if err := r.Resolve(context.Background(), "control"); err == nil || !strings.Contains(err.Error(), "matches 2") {
		t.Fatalf("a group must be refused: %v", err)
	}
}
