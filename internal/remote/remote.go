// Package remote runs a shell script as root on one control-plane host, through
// Ansible (the inventory the cluster was built with) or plain SSH.
package remote

import (
	"context"
	"fmt"
	"regexp"
	"strings"

	"github.com/gengwg/planestep/internal/execx"
	"github.com/gengwg/planestep/internal/spec"
)

type Remote interface {
	// Shell runs script with sh as root on host and returns its stdout. A non-zero
	// exit is an error carrying the output.
	Shell(ctx context.Context, host, script string) (string, error)
	// Resolve checks that host names exactly one machine, so a "member" can never
	// be a group or a pattern that fans out.
	Resolve(ctx context.Context, host string) error
}

func New(s *spec.Spec, r execx.Runner) Remote {
	if s.Remote.Kind == spec.RemoteSSH {
		return &SSH{cfg: s.Remote.SSH, run: r}
	}
	return &Ansible{cfg: s.Remote.Ansible, run: r}
}

type Ansible struct {
	cfg spec.AnsibleRemote
	run execx.Runner
}

// The ad hoc default callback prints "host | CHANGED | rc=0 >>" then stdout.
var adhocHead = regexp.MustCompile(`^(\S+) \| ([A-Z!]+) \| rc=(-?\d+) >>$`)

// anyHead matches the first line of any host's result, to end the previous body.
var anyHead = regexp.MustCompile(`^\S+ \| [A-Z!]+( \| rc=-?\d+ >>| => \{)`)

// Resolve runs ansible --list-hosts and requires exactly host.
func (a *Ansible) Resolve(ctx context.Context, host string) error {
	argv := []string{a.cfg.Binary, "-i", a.cfg.Inventory, host, "--list-hosts"}
	argv = append(argv, a.cfg.Args...)
	res, err := a.run.Run(ctx, execx.Cmd{Argv: argv, Dir: a.cfg.Dir, Env: map[string]string{"ANSIBLE_NOCOLOR": "1"}})
	if err != nil {
		return fmt.Errorf("%s: ansible --list-hosts: %v", host, err)
	}
	var hosts []string
	for _, l := range strings.Split(string(res.Stdout), "\n") {
		l = strings.TrimSpace(l)
		if l == "" || strings.HasPrefix(l, "hosts (") || strings.HasPrefix(l, "[WARNING]") {
			continue
		}
		hosts = append(hosts, l)
	}
	if len(hosts) != 1 || hosts[0] != host {
		return fmt.Errorf("%s matches %d inventory hosts %v, not exactly itself; refusing to treat it as one member", host, len(hosts), hosts)
	}
	return nil
}

func (a *Ansible) Shell(ctx context.Context, host, script string) (string, error) {
	argv := []string{a.cfg.Binary, "-i", a.cfg.Inventory, host}
	if *a.cfg.Become {
		argv = append(argv, "-b")
	}
	argv = append(argv, "-m", a.cfg.Module, "-a", script)
	argv = append(argv, a.cfg.Args...)
	env := map[string]string{"ANSIBLE_STDOUT_CALLBACK": "default", "ANSIBLE_LOAD_CALLBACK_PLUGINS": "1", "ANSIBLE_NOCOLOR": "1"}
	for k, v := range a.cfg.Env {
		env[k] = v
	}
	res, err := a.run.Run(ctx, execx.Cmd{Argv: argv, Dir: a.cfg.Dir, Env: env})
	out, perr := parseAdhoc(string(res.Stdout), host)
	if perr == nil {
		return out, nil
	}
	if err != nil {
		return out, fmt.Errorf("%s: %v (%v)", host, perr, err)
	}
	return out, fmt.Errorf("%s: %v", host, perr)
}

// parseAdhoc returns the module stdout for host, or an error for a failed,
// unreachable or unparsable result.
func parseAdhoc(out, host string) (string, error) {
	lines := strings.Split(strings.TrimRight(out, "\n"), "\n")
	for i, l := range lines {
		m := adhocHead.FindStringSubmatch(l)
		if m == nil || m[1] != host {
			if strings.HasPrefix(l, host+" | UNREACHABLE") || strings.HasPrefix(l, host+" | FAILED") {
				return strings.Join(lines[i:], "\n"), fmt.Errorf("%s", firstLine(strings.Join(lines[i:], "\n")))
			}
			continue
		}
		end := len(lines)
		for k := i + 1; k < len(lines); k++ {
			if anyHead.MatchString(lines[k]) {
				end = k
				break
			}
		}
		body := strings.Join(lines[i+1:end], "\n")
		if (m[2] != "CHANGED" && m[2] != "SUCCESS") || m[3] != "0" {
			return body, fmt.Errorf("%s rc=%s: %s", m[2], m[3], firstLine(body))
		}
		return body, nil
	}
	return out, fmt.Errorf("no result for host in ansible output: %s", firstLine(out))
}

func firstLine(s string) string {
	s = strings.TrimSpace(s)
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		s = s[:i]
	}
	if len(s) > 300 {
		s = s[:300]
	}
	return s
}

type SSH struct {
	cfg spec.SSHRemote
	run execx.Runner
}

// Resolve has nothing to resolve for SSH: the host is one name.
func (s *SSH) Resolve(context.Context, string) error { return nil }

func (s *SSH) Shell(ctx context.Context, host, script string) (string, error) {
	target := host
	if s.cfg.User != "" {
		target = s.cfg.User + "@" + host
	}
	argv := append([]string{"ssh", "-o", "BatchMode=yes"}, s.cfg.Args...)
	remoteCmd := "sh -c " + quote(script)
	if *s.cfg.Sudo {
		remoteCmd = "sudo -n " + remoteCmd
	}
	argv = append(argv, "--", target, remoteCmd)
	res, err := s.run.Run(ctx, execx.Cmd{Argv: argv})
	if err != nil {
		return string(res.Stdout), fmt.Errorf("%s: %v", host, err)
	}
	return string(res.Stdout), nil
}

// quote wraps s in single quotes for a POSIX shell.
func quote(s string) string { return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'" }

// Quote is exported for scripts built elsewhere.
func Quote(s string) string { return quote(s) }
