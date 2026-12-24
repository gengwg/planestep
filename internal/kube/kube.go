// Package kube reads cluster state through kubectl. Every call is read-only.
package kube

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/gengwg/planestep/internal/execx"
	"github.com/gengwg/planestep/internal/spec"
)

type Client struct {
	cfg spec.Kube
	run execx.Runner
}

func New(cfg spec.Kube, r execx.Runner) *Client { return &Client{cfg: cfg, run: r} }

func (c *Client) kubectl(ctx context.Context, args ...string) ([]byte, error) {
	argv := []string{"kubectl"}
	if c.cfg.Kubeconfig != "" {
		argv = append(argv, "--kubeconfig", c.cfg.Kubeconfig)
	}
	if c.cfg.Context != "" {
		argv = append(argv, "--context", c.cfg.Context)
	}
	argv = append(argv, "--request-timeout=20s")
	argv = append(argv, args...)
	res, err := c.run.Run(ctx, execx.Cmd{Argv: argv})
	if err != nil {
		return res.Stdout, err
	}
	return res.Stdout, nil
}

type Node struct {
	Name          string
	Ready         bool
	Unschedulable bool
	Labels        map[string]string
}

type nodeList struct {
	Items []struct {
		Metadata struct {
			Name   string            `json:"name"`
			Labels map[string]string `json:"labels"`
		} `json:"metadata"`
		Spec struct {
			Unschedulable bool `json:"unschedulable"`
		} `json:"spec"`
		Status struct {
			Conditions []struct {
				Type   string `json:"type"`
				Status string `json:"status"`
			} `json:"conditions"`
		} `json:"status"`
	} `json:"items"`
}

// Nodes lists every node, optionally filtered by a label selector.
func (c *Client) Nodes(ctx context.Context, selector string) ([]Node, error) {
	args := []string{"get", "nodes", "-o", "json"}
	if selector != "" {
		args = append(args, "-l", selector)
	}
	b, err := c.kubectl(ctx, args...)
	if err != nil {
		return nil, err
	}
	return parseNodes(b)
}

func parseNodes(b []byte) ([]Node, error) {
	var l nodeList
	if err := json.Unmarshal(b, &l); err != nil {
		return nil, fmt.Errorf("parse nodes: %w", err)
	}
	out := make([]Node, 0, len(l.Items))
	for _, it := range l.Items {
		n := Node{Name: it.Metadata.Name, Unschedulable: it.Spec.Unschedulable, Labels: it.Metadata.Labels}
		for _, cd := range it.Status.Conditions {
			if cd.Type == "Ready" {
				n.Ready = cd.Status == "True"
			}
		}
		out = append(out, n)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// NodeSummary counts nodes by state, for the watch and the report.
type NodeSummary struct {
	Ready         int      `json:"ready"`
	NotReady      int      `json:"notReady"`
	Unschedulable int      `json:"unschedulable"`
	NotReadyNames []string `json:"notReadyNames,omitempty"`
}

func Summarize(ns []Node) NodeSummary {
	var s NodeSummary
	for _, n := range ns {
		if n.Ready {
			s.Ready++
		} else {
			s.NotReady++
			s.NotReadyNames = append(s.NotReadyNames, n.Name)
		}
		if n.Unschedulable {
			s.Unschedulable++
		}
	}
	return s
}

func (s NodeSummary) String() string {
	out := fmt.Sprintf("%d Ready, %d NotReady, %d cordoned", s.Ready, s.NotReady, s.Unschedulable)
	if len(s.NotReadyNames) > 0 {
		out += " (NotReady: " + strings.Join(s.NotReadyNames, ", ") + ")"
	}
	return out
}

// StaticPod is the state of a control-plane static pod's first container.
type StaticPod struct {
	Name      string
	Found     bool
	Ready     bool
	StartedAt time.Time
}

// StaticPod reads <component>-<node> in the control-plane namespace.
func (c *Client) StaticPod(ctx context.Context, component, node string) (StaticPod, error) {
	name := component + "-" + node
	b, err := c.kubectl(ctx, "get", "pod", "-n", c.cfg.Namespace, name, "-o", "json", "--ignore-not-found")
	if err != nil {
		return StaticPod{Name: name}, err
	}
	return parsePod(name, b)
}

func parsePod(name string, b []byte) (StaticPod, error) {
	p := StaticPod{Name: name}
	if len(strings.TrimSpace(string(b))) == 0 {
		return p, nil
	}
	var pod struct {
		Status struct {
			ContainerStatuses []struct {
				Ready bool `json:"ready"`
				State struct {
					Running *struct {
						StartedAt time.Time `json:"startedAt"`
					} `json:"running"`
				} `json:"state"`
			} `json:"containerStatuses"`
		} `json:"status"`
	}
	if err := json.Unmarshal(b, &pod); err != nil {
		return p, fmt.Errorf("parse pod %s: %w", name, err)
	}
	p.Found = true
	if len(pod.Status.ContainerStatuses) > 0 {
		cs := pod.Status.ContainerStatuses[0]
		p.Ready = cs.Ready
		if cs.State.Running != nil {
			p.StartedAt = cs.State.Running.StartedAt
		}
	}
	return p, nil
}

// LeaseHolder returns the holderIdentity of a Lease, or "" when it does not exist.
func (c *Client) LeaseHolder(ctx context.Context, ref spec.LeaseRef) (string, error) {
	b, err := c.kubectl(ctx, "get", "lease", "-n", ref.Namespace, ref.Name, "-o", "jsonpath={.spec.holderIdentity}", "--ignore-not-found")
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(b)), nil
}

// ClusterID is the UID of the kube-system namespace. It names the cluster itself, where
// a kubeconfig path or context can be renamed or reused.
func (c *Client) ClusterID(ctx context.Context) (string, error) {
	b, err := c.kubectl(ctx, "get", "namespace", "kube-system", "-o", "jsonpath={.metadata.uid}")
	if err != nil {
		return "", err
	}
	id := strings.TrimSpace(string(b))
	if id == "" {
		return "", fmt.Errorf("namespace kube-system has no UID")
	}
	return id, nil
}

// Readyz asks the API server (through whatever endpoint the kubeconfig names).
func (c *Client) Readyz(ctx context.Context) error {
	b, err := c.kubectl(ctx, "get", "--raw", "/readyz")
	if err != nil {
		return err
	}
	if strings.TrimSpace(string(b)) != "ok" {
		return fmt.Errorf("readyz: %s", strings.TrimSpace(string(b)))
	}
	return nil
}
