package execx

import (
	"context"
	"os/exec"
	"testing"
	"time"
)

// TestCancelKillsProcessGroup checks that a cancelled command takes its children
// with it and returns promptly, the way a timed-out ansible-playbook must.
func TestCancelKillsProcessGroup(t *testing.T) {
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skip("no sh")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	// The child sleep keeps stdout open; without the group kill Run would block ~60s.
	_, err := OS{}.Run(ctx, Cmd{Argv: []string{"sh", "-c", "sleep 60 & sleep 60; wait"}})
	if err == nil {
		t.Fatal("want an error from a cancelled command")
	}
	if d := time.Since(start); d > 10*time.Second {
		t.Fatalf("cancel took %s; children kept the pipes open", d)
	}
}

func TestEnvAndStdin(t *testing.T) {
	r, err := OS{}.Run(context.Background(), Cmd{Argv: []string{"sh", "-c", "printf %s-%s \"$X\" \"$(cat)\""}, Env: map[string]string{"X": "a"}, Stdin: []byte("b")})
	if err != nil || string(r.Stdout) != "a-b" {
		t.Fatalf("%q %v", r.Stdout, err)
	}
}
