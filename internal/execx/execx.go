// Package execx runs external commands (kubectl, ansible, ssh, the apply command)
// behind an interface so the rollout logic can be tested without them.
package execx

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"
)

type Cmd struct {
	Argv  []string
	Dir   string
	Env   map[string]string
	Stdin []byte
	// Stream copies stdout and stderr here as they arrive, in addition to capturing them.
	Stream io.Writer
}

type Result struct {
	Stdout   []byte
	Stderr   []byte
	ExitCode int
}

type Runner interface {
	Run(ctx context.Context, c Cmd) (Result, error)
}

// OS runs commands for real.
type OS struct{}

func (OS) Run(ctx context.Context, c Cmd) (Result, error) {
	if len(c.Argv) == 0 {
		return Result{}, fmt.Errorf("empty command")
	}
	cmd := exec.CommandContext(ctx, c.Argv[0], c.Argv[1:]...)
	// Run in its own process group and stop the whole group on cancel: ansible-playbook
	// leaves SSH and worker children that would otherwise keep changing a node after
	// a timeout, and keep the output pipes open.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		pid := cmd.Process.Pid
		_ = syscall.Kill(-pid, syscall.SIGTERM)
		time.AfterFunc(20*time.Second, func() { _ = syscall.Kill(-pid, syscall.SIGKILL) })
		return nil
	}
	cmd.WaitDelay = 30 * time.Second
	cmd.Dir = c.Dir
	cmd.Env = os.Environ()
	keys := make([]string, 0, len(c.Env))
	for k := range c.Env {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		cmd.Env = append(cmd.Env, k+"="+c.Env[k])
	}
	if c.Stdin != nil {
		cmd.Stdin = bytes.NewReader(c.Stdin)
	}
	var out, errb bytes.Buffer
	if c.Stream != nil {
		cmd.Stdout = io.MultiWriter(&out, c.Stream)
		cmd.Stderr = io.MultiWriter(&errb, c.Stream)
	} else {
		cmd.Stdout = &out
		cmd.Stderr = &errb
	}
	err := cmd.Run()
	r := Result{Stdout: out.Bytes(), Stderr: errb.Bytes()}
	if cmd.ProcessState != nil {
		r.ExitCode = cmd.ProcessState.ExitCode()
	}
	if err != nil {
		if ctx.Err() != nil {
			return r, fmt.Errorf("%s: %w", c.Argv[0], ctx.Err())
		}
		return r, fmt.Errorf("%s exited %d: %s", c.Argv[0], r.ExitCode, lastLine(errb.String()))
	}
	return r, nil
}

func lastLine(s string) string {
	s = strings.TrimSpace(s)
	if i := strings.LastIndex(s, "\n"); i >= 0 {
		s = s[i+1:]
	}
	if len(s) > 300 {
		s = s[:300]
	}
	return s
}

// Fake answers commands from a function; tests record what ran. Safe for
// concurrent use (the node watch runs beside the apply).
type Fake struct {
	Fn  func(c Cmd) (Result, error)
	mu  sync.Mutex
	ran []Cmd
}

func (f *Fake) Run(_ context.Context, c Cmd) (Result, error) {
	f.mu.Lock()
	f.ran = append(f.ran, c)
	f.mu.Unlock()
	return f.Fn(c)
}

// Ran returns a copy of every command run so far.
func (f *Fake) Ran() []Cmd {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]Cmd(nil), f.ran...)
}
