package main

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"testing"
)

// The tests run this binary as planestep itself, against a fake kubectl, ssh and
// apply on PATH that keep a three-member cluster in files.
func TestMain(m *testing.M) {
	if os.Getenv("FAKE") != "" {
		main()
		return
	}
	os.Exit(m.Run())
}

const fakeKubectl = `#!/bin/sh
case "$*" in
*" get --raw /readyz"*) echo ok ;;
*" get namespace kube-system "*) cat "$FAKE/cluster" ;;
*" get nodes "*) cat "$FAKE/nodes.json" ;;
*" get pod "*)
  n=$(echo "$*" | sed 's/.*kube-apiserver-\([a-z-]*\) .*/\1/')
  printf '{"status":{"containerStatuses":[{"ready":true,"state":{"running":{"startedAt":"%s"}}}]}}' "$(cat "$FAKE/$n/started")" ;;
*" get lease "*) cat "$FAKE/lease.json" 2>/dev/null || true ;;
*" create -f -" | *" replace -f -") cat > "$FAKE/lease.new"; mv "$FAKE/lease.new" "$FAKE/lease.json" ;;
*) echo "unexpected: $*" >&2; exit 1 ;;
esac
`

// ssh runs the script here, with /etc and /root moved under the host's directory.
const fakeSSH = `#!/bin/sh
while [ "$1" != -- ]; do shift; done
R=$FAKE/$2
[ ! -e "$R/down" ] || { echo "connect to host $2: No route to host" >&2; exit 255; }
S=$(printf '%s' "$3" | sed "s#/etc/#$R/etc/#g; s#/root/#$R/root/#g")
O=$(sh -c "$S"); rc=$?
printf '%s\n' "$O" | sed "s#$R/#/#g"
exit $rc
`

const fakeApply = `#!/bin/sh
M=$FAKE/$1/etc/kubernetes/manifests
sed -i 's/maxbackup=10/maxbackup=30/; s#/pki/#/other/#' "$M/kube-apiserver.yaml"
[ ! -e "$FAKE/hook" ] || . "$FAKE/hook"
date -u +%Y-%m-%dT%H:%M:%SZ > "$FAKE/$1/started"
echo "$1" >> "$FAKE/applied"
`

type cluster struct {
	t   *testing.T
	dir string
}

func newCluster(t *testing.T) *cluster {
	c := &cluster{t, t.TempDir()}
	for name, body := range map[string]string{"kubectl": fakeKubectl, "ssh": fakeSSH, "apply": fakeApply} {
		c.write("bin/"+name, body)
		os.Chmod(filepath.Join(c.dir, "bin", name), 0o755)
	}
	var items []string
	for _, n := range []string{"cp-a", "cp-b", "cp-c"} {
		items = append(items, fmt.Sprintf(`{"metadata":{"name":%q},"status":{"conditions":[{"type":"Ready","status":"True"}]}}`, n))
		c.write(n+"/started", "2026-01-01T00:00:00Z")
		c.write(n+"/etc/kubernetes/manifests/kube-apiserver.yaml",
			"    - --audit-log-path="+c.dir+"/"+n+"/audit.log\n    - --audit-log-maxbackup=10\n    - --etcd-certfile=/pki/x.pem\n")
		c.write(n+"/etc/kubernetes/manifests/etcd.yaml", "    - etcd\n")
	}
	c.write("cluster", "uid-1")
	c.write("nodes.json", `{"items":[`+strings.Join(items, ",")+`]}`)
	return c
}

func (c *cluster) write(name, body string) string {
	c.t.Helper()
	p := filepath.Join(c.dir, name)
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		c.t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		c.t.Fatal(err)
	}
	return p
}

func (c *cluster) read(name string) string {
	b, _ := os.ReadFile(filepath.Join(c.dir, name))
	return string(b)
}

// run runs planestep and fails the test unless it exits with code.
func (c *cluster) run(code int, args ...string) string {
	c.t.Helper()
	got, out := c.exec(args...)
	if got != code {
		c.t.Fatalf("planestep %s: exit %d, want %d\n%s", strings.Join(args, " "), got, code, out)
	}
	return out
}

func (c *cluster) exec(args ...string) (code int, out string) {
	cmd := exec.Command(os.Args[0], args...)
	cmd.Dir = c.dir
	cmd.Env = append(os.Environ(), "FAKE="+c.dir, "PATH="+filepath.Join(c.dir, "bin")+":"+os.Getenv("PATH"), "KUBECONFIG=/dev/null")
	b, _ := cmd.CombinedOutput()
	return cmd.ProcessState.ExitCode(), string(b)
}

func (c *cluster) holder() string {
	var l struct {
		Spec struct{ HolderIdentity string }
	}
	json.Unmarshal([]byte(c.read("lease.json")), &l)
	return l.Spec.HolderIdentity
}

const lease = "planestep-system/planestep"

const cliSpec = `
name: cli test
remote: {kind: ssh, ssh: {sudo: false}}
apply: {argv: [apply, "{{host}}"]}
expect:
  files:
    - path: /etc/kubernetes/manifests/kube-apiserver.yaml
      change: required
      allow: [%s]
      count: {pattern: 'maxbackup=10', before: 1, after: 0}
  restart: [kube-apiserver]
`

func TestRepairWithEditedSpec(t *testing.T) {
	c := newCluster(t)
	s := c.write("spec.yaml", fmt.Sprintf(cliSpec, `audit-log-maxbackup`))
	if out := c.run(2, "run", "-f", s); !strings.Contains(out, "etcd-certfile") {
		t.Fatal(out)
	}
	c.write("spec.yaml", fmt.Sprintf(cliSpec, `audit-log-maxbackup, etcd-certfile`))
	out := c.run(2, "run", "-f", s, "--retry-failed")
	m := regexp.MustCompile(`--resume (\S+)\. `).FindStringSubmatch(out)
	if m == nil || c.read("applied") != "cp-a\n" {
		t.Fatalf("want a refusal that says how to go on:\n%s", out)
	}
	c.run(0, "plan", "-f", s, "--resume", m[1])
	c.run(3, "run", "-f", s, "--resume", m[1])
	c.run(3, "run", "-f", s)
	c.run(0, "run", "-f", s)
	if got := c.read("applied"); got != "cp-a\ncp-a\ncp-b\ncp-c\n" {
		t.Fatalf("applied %q", got)
	}
	orig := c.read("cp-a/root/planestep-" + m[1] + "/etc_kubernetes_manifests_kube-apiserver.yaml.pre")
	if !strings.Contains(orig, "maxbackup=10") || !strings.Contains(orig, "/pki/") {
		t.Fatalf("original lost: %q", orig)
	}
	if out := c.run(0, "report", "-f", s); !strings.Contains(out, "Spec edited during the run") || !strings.Contains(out, "etcd.yaml: unchanged") {
		t.Fatal(out)
	}
}

func TestMeasureReportsHostsItCouldNotRead(t *testing.T) {
	c := newCluster(t)
	s := c.write("spec.yaml", "members: {nodes: [cp-a, cp-b, cp-c]}\n"+fmt.Sprintf(cliSpec, `maxbackup`))
	for _, n := range []string{"cp-a", "cp-b", "cp-c"} {
		c.write(n+"/audit.log", `{"user":{"username":"alice"},"stageTimestamp":"2026-01-01T00:30:00.000000Z"}`+"\n")
	}
	args := []string{"measure", "-f", s, "--from", "2026-01-01T00:00:00Z", "--to", "2026-01-01T01:00:00Z"}
	c.run(0, args...)
	c.write("cp-b/down", "")
	if out := c.run(1, args...); !strings.Contains(out, "| total of 2 of 3 members | 2 |") || !strings.Contains(out, "cp-b") {
		t.Fatal(out)
	}
	c.run(1, append(args, "--json")...)
}

func TestLeaseBelongsToOneRun(t *testing.T) {
	c := newCluster(t)
	s := c.write("spec.yaml", fmt.Sprintf(cliSpec, `audit-log-maxbackup, etcd-certfile`))
	c.write("cp-a/down", "")
	c.run(2, "run", "-f", s, "--state", "a", "--lease", lease)
	if h := c.holder(); h != "" || c.read("lease.json") == "" {
		t.Fatalf("a run that started no member gives the lease back: %q", h)
	}
	os.Remove(filepath.Join(c.dir, "cp-a", "down"))
	other := c.write("other.yaml", fmt.Sprintf(cliSpec, `maxbackup, certfile`))
	c.run(3, "run", "-f", s, "--state", "a", "--lease", lease)
	mine := c.holder()
	if mine == "" {
		t.Fatal("a held run keeps the lease")
	}
	if out := c.run(2, "run", "-f", s, "--state", "b", "--lease", lease); !strings.Contains(out, "lease held by") {
		t.Fatalf("another state directory is another run:\n%s", out)
	}
	c.run(2, "run", "-f", other, "--state", "a", "--lease", lease) // refused: a run is part-way
	if c.holder() != mine {
		t.Fatalf("a refused run cleared the lease: %q", c.holder())
	}
	f, err := os.Open(filepath.Join(c.dir, "a", ".lock"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		t.Fatal(err)
	}
	c.run(1, "run", "-f", s, "--state", "a", "--lease", lease) // refused: that directory is in use
	if c.holder() != mine {
		t.Fatalf("a refused run cleared the lease: %q", c.holder())
	}
	syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	c.run(3, "run", "-f", s, "--state", "a", "--lease", lease)
	c.run(0, "run", "-f", s, "--state", "a", "--lease", lease)
	if h := c.holder(); h != "" {
		t.Fatalf("a finished run gives the lease back: %q", h)
	}
}

// However a run stops, its Lease keeps other state directories out for as long as a
// member is part-way, and lets the run itself go on.
func TestLeaseKeptWhilePartWay(t *testing.T) {
	wide, narrow := fmt.Sprintf(cliSpec, `audit-log-maxbackup, etcd-certfile`), fmt.Sprintf(cliSpec, `audit-log-maxbackup`)
	resume := func(c *cluster, s string) []string {
		runs, _ := filepath.Glob(filepath.Join(c.dir, "a", "*.json"))
		if len(runs) != 1 {
			t.Fatalf("journals %v", runs)
		}
		return []string{"run", "-f", s, "--state", "a", "--lease", lease, "--resume", strings.TrimSuffix(filepath.Base(runs[0]), ".json")}
	}
	for name, stop := range map[string]func(c *cluster, s string){
		"gate refusal": func(c *cluster, s string) {
			c.write("spec.yaml", narrow)
			c.run(2, "run", "-f", s, "--state", "a", "--lease", lease)
			c.write("spec.yaml", wide)
		},
		"apply fails": func(c *cluster, s string) {
			c.write("hook", "exit 1")
			c.run(1, "run", "-f", s, "--state", "a", "--lease", lease)
		},
		"interrupt": func(c *cluster, s string) {
			c.write("hook", "kill -INT $(ps -o ppid= -p $$); sleep 5")
			if out := c.run(1, "run", "-f", s, "--state", "a", "--lease", lease); !strings.Contains(out, "interrupted during apply") {
				t.Fatal(out)
			}
		},
		"held, then the edited spec fails preflight": func(c *cluster, s string) {
			c.run(3, "run", "-f", s, "--state", "a", "--lease", lease)
			c.write("spec.yaml", strings.Replace(wide, "before: 1", "before: 7", 1))
			if out := c.run(2, resume(c, s)...); !strings.Contains(out, "preflight found") {
				t.Fatal(out)
			}
			c.write("spec.yaml", wide)
		},
		"held, then unhealthy": func(c *cluster, s string) {
			c.run(3, "run", "-f", s, "--state", "a", "--lease", lease)
			nodes := c.read("nodes.json")
			c.write("nodes.json", strings.Replace(nodes, "True", "False", 1))
			c.write("spec.yaml", "# edited\n"+wide) // preflight does not retry for a minute
			c.run(2, resume(c, s)...)
			c.write("nodes.json", nodes)
		},
	} {
		t.Run(name, func(t *testing.T) {
			c := newCluster(t)
			s := c.write("spec.yaml", wide)
			stop(c, s)
			os.Remove(filepath.Join(c.dir, "hook"))
			mine, applied := c.holder(), c.read("applied")
			if mine == "" {
				t.Fatal("the lease was given up with a member part-way")
			}
			if out := c.run(2, "run", "-f", s, "--state", "b", "--lease", lease); !strings.Contains(out, "lease held by") || c.read("applied") != applied {
				t.Fatalf("another state directory must wait:\n%s", out)
			}
			args := resume(c, s)
			if name == "apply fails" {
				args = append(args, "--retry-failed")
			}
			for code, out := 3, ""; code != 0; {
				if code, out = c.exec(args...); code != 0 && code != 3 {
					t.Fatalf("the run itself must go on: exit %d\n%s", code, out)
				}
			}
			if h := c.holder(); h != "" || !strings.HasSuffix(c.read("applied"), "cp-a\ncp-b\ncp-c\n") {
				t.Fatalf("holder %q, applied %q", h, c.read("applied"))
			}
		})
	}
}
