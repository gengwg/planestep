package selfservice

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/gengwg/planestep/internal/execx"
	"github.com/gengwg/planestep/internal/spec"
)

const (
	Group    = "planestep.dev"
	Version  = "v1alpha1"
	Kind     = "ControlPlaneChange"
	Resource = "controlplanechanges." + Group
)

// Request is a ControlPlaneChange as the runner sees it.
type Request struct {
	Metadata struct {
		Name              string    `json:"name"`
		Namespace         string    `json:"namespace"`
		UID               string    `json:"uid"`
		Generation        int64     `json:"generation"`
		CreationTimestamp time.Time `json:"creationTimestamp"`
	} `json:"metadata"`
	Spec   RequestSpec `json:"spec"`
	Status Status      `json:"status"`
}

type RequestSpec struct {
	Change    string     `json:"change"`
	NotBefore *time.Time `json:"notBefore,omitempty"`
	Approved  bool       `json:"approved,omitempty"`
	Suspend   bool       `json:"suspend,omitempty"`
	Note      string     `json:"note,omitempty"`
}

// Phases of a request. Rejected, Succeeded and Failed are final.
const (
	PhasePending   = "Pending"
	PhaseScheduled = "Scheduled"
	PhaseRunning   = "Running"
	PhaseHeld      = "Held"
	PhaseSucceeded = "Succeeded"
	PhaseFailed    = "Failed"
	PhaseRejected  = "Rejected"
)

type Status struct {
	Phase              string         `json:"phase,omitempty"`
	Reason             string         `json:"reason,omitempty"`
	Message            string         `json:"message,omitempty"`
	ObservedGeneration int64          `json:"observedGeneration,omitempty"`
	SpecSHA256         string         `json:"specSHA256,omitempty"`
	ScheduledFor       *time.Time     `json:"scheduledFor,omitempty"`
	StartedAt          *time.Time     `json:"startedAt,omitempty"`
	FinishedAt         *time.Time     `json:"finishedAt,omitempty"`
	Runner             string         `json:"runner,omitempty"`
	Journal            string         `json:"journal,omitempty"`
	RunID              string         `json:"runID,omitempty"`
	Progress           string         `json:"progress,omitempty"`
	Members            []MemberStatus `json:"members,omitempty"`
}

type MemberStatus struct {
	Node       string     `json:"node"`
	State      string     `json:"state"`
	FinishedAt *time.Time `json:"finishedAt,omitempty"`
	Message    string     `json:"message,omitempty"`
}

func (r *Request) Final() bool {
	switch r.Status.Phase {
	case PhaseRejected, PhaseSucceeded, PhaseFailed:
		return true
	}
	return false
}

// Active means the request has started and not finished: only one may be active.
func (r *Request) Active() bool {
	return r.Status.Phase == PhaseRunning || r.Status.Phase == PhaseHeld
}

func (r *Request) Key() string { return r.Metadata.Namespace + "/" + r.Metadata.Name }

// Cluster is what the reconciler needs from the API server.
type Cluster interface {
	List(ctx context.Context) ([]Request, error)
	Get(ctx context.Context, name string) (*Request, error)
	PatchStatus(ctx context.Context, name string, st Status) error
	Event(ctx context.Context, r *Request, typ, reason, msg string)
	Lease(ctx context.Context, holder string, ttl time.Duration) error
	// StealLease takes the lease from holder `from`, only if it still holds it.
	StealLease(ctx context.Context, from, to string, ttl time.Duration) error
	ReleaseLease(ctx context.Context, holder string) error
}

// ErrNotFound is returned by Get for a request that no longer exists.
var ErrNotFound = errors.New("not found")

// LeaseHeldError means another runner holds the cluster's lease.
type LeaseHeldError struct {
	Holder string
	Until  time.Time
}

func (e *LeaseHeldError) Error() string {
	return fmt.Sprintf("lease held by %s until %s", e.Holder, e.Until.Format(time.RFC3339))
}

// Kubectl implements Cluster with kubectl, like the rest of planestep.
type Kubectl struct {
	kube      spec.Kube
	ns, lease string
	run       execx.Runner
	now       func() time.Time
}

func NewKubectl(p *Policy, r execx.Runner, now func() time.Time) *Kubectl {
	return &Kubectl{kube: p.Kube, ns: p.Namespace, lease: p.Lease.Name, run: r, now: now}
}

// NewLease returns a client for one cluster Lease only, for `planestep run
// --lease`, so manual runs and self-service passes exclude each other.
func NewLease(kube spec.Kube, namespace, name string, r execx.Runner, now func() time.Time) *Kubectl {
	return &Kubectl{kube: kube, ns: namespace, lease: name, run: r, now: now}
}

func (k *Kubectl) kubectl(ctx context.Context, stdin []byte, args ...string) ([]byte, error) {
	argv := []string{"kubectl"}
	if k.kube.Kubeconfig != "" {
		argv = append(argv, "--kubeconfig", k.kube.Kubeconfig)
	}
	if k.kube.Context != "" {
		argv = append(argv, "--context", k.kube.Context)
	}
	argv = append(argv, "--request-timeout=20s", "-n", k.ns)
	argv = append(argv, args...)
	res, err := k.run.Run(ctx, execx.Cmd{Argv: argv, Stdin: stdin})
	if err != nil {
		return res.Stdout, fmt.Errorf("kubectl %s: %w: %s", strings.Join(args[:min(2, len(args))], " "), err, strings.TrimSpace(string(res.Stderr)))
	}
	return res.Stdout, nil
}

func (k *Kubectl) List(ctx context.Context) ([]Request, error) {
	b, err := k.kubectl(ctx, nil, "get", Resource, "-o", "json")
	if err != nil {
		return nil, err
	}
	var l struct {
		Items []Request `json:"items"`
	}
	if err := json.Unmarshal(b, &l); err != nil {
		return nil, fmt.Errorf("parse requests: %w", err)
	}
	sort.SliceStable(l.Items, func(i, j int) bool {
		a, b := l.Items[i].Metadata, l.Items[j].Metadata
		if !a.CreationTimestamp.Equal(b.CreationTimestamp) {
			return a.CreationTimestamp.Before(b.CreationTimestamp)
		}
		return a.Name < b.Name
	})
	return l.Items, nil
}

func (k *Kubectl) Get(ctx context.Context, name string) (*Request, error) {
	b, err := k.kubectl(ctx, nil, "get", Resource, name, "-o", "json", "--ignore-not-found")
	if err != nil {
		return nil, err
	}
	if len(strings.TrimSpace(string(b))) == 0 {
		return nil, ErrNotFound
	}
	var r Request
	if err := json.Unmarshal(b, &r); err != nil {
		return nil, err
	}
	return &r, nil
}

// PatchStatus replaces the whole status. A JSON patch "add" on /status replaces
// it when present and creates it when not; a merge patch could not remove a
// field the new status leaves out (a cleared scheduledFor, say).
func (k *Kubectl) PatchStatus(ctx context.Context, name string, st Status) error {
	b, _ := json.Marshal([]map[string]any{{"op": "add", "path": "/status", "value": st}})
	_, err := k.kubectl(ctx, nil, "patch", Resource, name, "--subresource=status", "--type=json", "-p", string(b))
	return err
}

// Event records a Kubernetes Event on the request, so `kubectl describe` shows
// the history. Failures are not fatal: the status carries the same facts.
func (k *Kubectl) Event(ctx context.Context, r *Request, typ, reason, msg string) {
	now := k.now().UTC().Format(time.RFC3339)
	ev := map[string]any{
		"apiVersion": "v1", "kind": "Event",
		"metadata": map[string]any{"name": fmt.Sprintf("%s.%x", r.Metadata.Name, k.now().UnixNano()), "namespace": r.Metadata.Namespace},
		"involvedObject": map[string]any{
			"apiVersion": Group + "/" + Version, "kind": Kind,
			"name": r.Metadata.Name, "namespace": r.Metadata.Namespace, "uid": r.Metadata.UID,
		},
		"type": typ, "reason": reason, "message": msg, "count": 1,
		"firstTimestamp": now, "lastTimestamp": now,
		"source": map[string]any{"component": "planestep"},
	}
	b, _ := json.Marshal(ev)
	_, _ = k.kubectl(ctx, b, "create", "-f", "-")
}

type leaseObj struct {
	APIVersion string         `json:"apiVersion"`
	Kind       string         `json:"kind"`
	Metadata   map[string]any `json:"metadata"`
	Spec       struct {
		HolderIdentity       string `json:"holderIdentity"`
		LeaseDurationSeconds int    `json:"leaseDurationSeconds"`
		AcquireTime          string `json:"acquireTime,omitempty"`
		RenewTime            string `json:"renewTime,omitempty"`
	} `json:"spec"`
}

const microTime = "2006-01-02T15:04:05.000000Z07:00"

// Lease takes or renews the cluster's coordination Lease for holder. The write
// carries the resourceVersion it read, so two runners racing for a free lease
// cannot both win.
func (k *Kubectl) Lease(ctx context.Context, holder string, ttl time.Duration) error {
	b, err := k.kubectl(ctx, nil, "get", "lease", k.lease, "-o", "json", "--ignore-not-found")
	if err != nil {
		return err
	}
	now := k.now().UTC()
	var l leaseObj
	if len(strings.TrimSpace(string(b))) == 0 {
		l.APIVersion, l.Kind = "coordination.k8s.io/v1", "Lease"
		l.Metadata = map[string]any{"name": k.lease, "namespace": k.ns}
		l.Spec.HolderIdentity, l.Spec.LeaseDurationSeconds = holder, int(ttl.Seconds())
		l.Spec.AcquireTime, l.Spec.RenewTime = now.Format(microTime), now.Format(microTime)
		out, _ := json.Marshal(l)
		_, err := k.kubectl(ctx, out, "create", "-f", "-")
		return err
	}
	if err := json.Unmarshal(b, &l); err != nil {
		return fmt.Errorf("parse lease: %w", err)
	}
	if h := l.Spec.HolderIdentity; h != "" && h != holder {
		renew, _ := time.Parse(time.RFC3339Nano, l.Spec.RenewTime)
		until := renew.Add(time.Duration(l.Spec.LeaseDurationSeconds) * time.Second)
		if now.Before(until) {
			return &LeaseHeldError{Holder: h, Until: until}
		}
	}
	if l.Spec.HolderIdentity != holder {
		l.Spec.AcquireTime = now.Format(microTime)
	}
	l.Spec.HolderIdentity, l.Spec.LeaseDurationSeconds, l.Spec.RenewTime = holder, int(ttl.Seconds()), now.Format(microTime)
	keep := map[string]any{"name": k.lease, "namespace": k.ns, "resourceVersion": l.Metadata["resourceVersion"]}
	l.Metadata = keep
	out, _ := json.Marshal(l)
	_, err = k.kubectl(ctx, out, "replace", "-f", "-")
	return err
}

// StealLease hands the lease from `from` to `to`, only if `from` still holds it
// (the write carries the resourceVersion it read).
func (k *Kubectl) StealLease(ctx context.Context, from, to string, ttl time.Duration) error {
	b, err := k.kubectl(ctx, nil, "get", "lease", k.lease, "-o", "json")
	if err != nil {
		return err
	}
	var l leaseObj
	if err := json.Unmarshal(b, &l); err != nil {
		return err
	}
	if l.Spec.HolderIdentity != from {
		return fmt.Errorf("lease is now held by %q", l.Spec.HolderIdentity)
	}
	now := k.now().UTC().Format(microTime)
	l.Spec.HolderIdentity, l.Spec.LeaseDurationSeconds, l.Spec.AcquireTime, l.Spec.RenewTime = to, int(ttl.Seconds()), now, now
	l.Metadata = map[string]any{"name": k.lease, "namespace": k.ns, "resourceVersion": l.Metadata["resourceVersion"]}
	out, _ := json.Marshal(l)
	_, err = k.kubectl(ctx, out, "replace", "-f", "-")
	return err
}

// ReleaseLease clears the holder if it is still holder.
func (k *Kubectl) ReleaseLease(ctx context.Context, holder string) error {
	b, err := k.kubectl(ctx, nil, "get", "lease", k.lease, "-o", "json", "--ignore-not-found")
	if err != nil || len(strings.TrimSpace(string(b))) == 0 {
		return err
	}
	var l leaseObj
	if err := json.Unmarshal(b, &l); err != nil {
		return err
	}
	if l.Spec.HolderIdentity != holder {
		return nil
	}
	l.Spec.HolderIdentity = ""
	l.Metadata = map[string]any{"name": k.lease, "namespace": k.ns, "resourceVersion": l.Metadata["resourceVersion"]}
	out, _ := json.Marshal(l)
	_, err = k.kubectl(ctx, out, "replace", "-f", "-")
	return err
}
