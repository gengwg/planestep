package selfservice

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/gengwg/planestep/internal/execx"
)

func TestPatchStatusReplacesWholeStatus(t *testing.T) {
	p := policy(t, daily+"kube: {kubeconfig: kc, context: ctx}\n"+catalog)
	f := &execx.Fake{Fn: func(execx.Cmd) (execx.Result, error) { return execx.Result{}, nil }}
	k := NewKubectl(p, f, time.Now)
	if err := k.PatchStatus(context.Background(), "req", Status{Phase: PhaseSucceeded}); err != nil {
		t.Fatal(err)
	}
	argv := f.Ran()[0].Argv
	joined := strings.Join(argv, " ")
	if !strings.Contains(joined, "--context ctx") || !strings.Contains(joined, "-n planestep-system") ||
		!strings.Contains(joined, "--subresource=status") || !strings.Contains(joined, "--type=json") {
		t.Fatalf("argv %v", argv)
	}
	var ops []struct {
		Op, Path string
		Value    map[string]any
	}
	if err := json.Unmarshal([]byte(argv[len(argv)-1]), &ops); err != nil || len(ops) != 1 || ops[0].Op != "add" || ops[0].Path != "/status" {
		t.Fatalf("patch %s: %v", argv[len(argv)-1], err)
	}
	if _, has := ops[0].Value["scheduledFor"]; has || ops[0].Value["phase"] != PhaseSucceeded {
		t.Fatalf("a cleared field must be absent from the replacement: %v", ops[0].Value)
	}
}

func TestLeaseTakeRenewAndRefuse(t *testing.T) {
	p := policy(t, daily+catalog)
	now := at("2026-12-09T20:00:00Z")
	var lease string // JSON as the API server holds it
	f := &execx.Fake{Fn: func(c execx.Cmd) (execx.Result, error) {
		args := strings.Join(c.Argv, " ")
		switch {
		case strings.Contains(args, "get lease"):
			return execx.Result{Stdout: []byte(lease)}, nil
		case strings.Contains(args, "create -f -"), strings.Contains(args, "replace -f -"):
			var obj map[string]any
			json.Unmarshal(c.Stdin, &obj)
			if strings.Contains(args, "replace") && obj["metadata"].(map[string]any)["resourceVersion"] != "7" {
				return execx.Result{Stderr: []byte("Conflict")}, errors.New("exit status 1")
			}
			obj["metadata"].(map[string]any)["resourceVersion"] = "7"
			b, _ := json.Marshal(obj)
			lease = string(b)
		}
		return execx.Result{}, nil
	}}
	clock := now
	k := NewKubectl(p, f, func() time.Time { return clock })
	if err := k.Lease(context.Background(), "a", time.Hour); err != nil {
		t.Fatalf("take a missing lease: %v", err)
	}
	if err := k.Lease(context.Background(), "a", time.Hour); err != nil {
		t.Fatalf("renew own lease: %v", err)
	}
	err := k.Lease(context.Background(), "b", time.Hour)
	var held *LeaseHeldError
	if err == nil || !errors.As(err, &held) || held.Holder != "a" {
		t.Fatalf("b must be refused while a holds it: %v", err)
	}
	clock = now.Add(2 * time.Hour)
	if err := k.Lease(context.Background(), "b", time.Hour); err != nil {
		t.Fatalf("b takes an expired lease: %v", err)
	}
	if err := k.ReleaseLease(context.Background(), "a"); err != nil || !strings.Contains(lease, `"holderIdentity":"b"`) {
		t.Fatalf("a's release must not clear b's lease: %v %s", err, lease)
	}
	if err := k.ReleaseLease(context.Background(), "b"); err != nil || !strings.Contains(lease, `"holderIdentity":""`) {
		t.Fatalf("release: %v %s", err, lease)
	}
}
