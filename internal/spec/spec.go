// Package spec defines the rollout file: what to change on the control plane,
// how to apply it to one member, and what a correct result looks like.
package spec

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"regexp"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Change values for FileExpect.Change.
const (
	ChangeUnchanged = "unchanged"
	ChangeAllowed   = "allowed"
	ChangeRequired  = "required"
)

// Hold modes: what happens between two members.
const (
	HoldNone    = "none"    // go straight to the next member
	HoldPrompt  = "prompt"  // ask on the terminal
	HoldExit    = "exit"    // stop with exit code 3; rerun the same command to continue
	HoldCommand = "command" // run hold.command; exit 0 continues, anything else stops
)

// Remote kinds: how planestep runs read-only shell on a control-plane node.
const (
	RemoteAnsible = "ansible"
	RemoteSSH     = "ssh"
)

type Spec struct {
	// Name labels the run in the journal and report. Free text.
	Name string `yaml:"name"`

	Kube    Kube     `yaml:"kube"`
	Remote  Remote   `yaml:"remote"`
	Members Members  `yaml:"members"`
	Prepare *Command `yaml:"prepare,omitempty"`
	Apply   Command  `yaml:"apply"`
	Expect  Expect   `yaml:"expect"`
	Hold    Hold     `yaml:"hold"`
	Watch   Watch    `yaml:"watch"`
	Hooks   Hooks    `yaml:"hooks"`
	Measure Measure  `yaml:"measure"`

	// Snapshot is where the pre-change copies go on each member.
	// Default /root/planestep-<runID>.
	SnapshotDir string `yaml:"snapshotDir"`

	// Filled by Load.
	Path string `yaml:"-"`
	Hash string `yaml:"-"`
}

type Kube struct {
	Kubeconfig string `yaml:"kubeconfig"`
	Context    string `yaml:"context"`
	// Namespace of the static control-plane pods. Default kube-system.
	Namespace string `yaml:"namespace"`
}

type Remote struct {
	Kind    string        `yaml:"kind"` // ansible (default) or ssh
	Ansible AnsibleRemote `yaml:"ansible"`
	SSH     SSHRemote     `yaml:"ssh"`
}

type AnsibleRemote struct {
	Inventory string            `yaml:"inventory"`
	Dir       string            `yaml:"dir"` // working dir, for ansible.cfg
	Args      []string          `yaml:"args"`
	Env       map[string]string `yaml:"env"`
	Binary    string            `yaml:"binary"` // default "ansible"
	// Module runs the script: ansible.builtin.shell (default) or ansible.builtin.raw
	// for hosts without Python.
	Module string `yaml:"module"`
	// Become adds -b. Default true.
	Become *bool `yaml:"become"`
}

type SSHRemote struct {
	Args []string `yaml:"args"`
	User string   `yaml:"user"`
	// Sudo prefixes the remote command with "sudo -n". Default true.
	Sudo *bool `yaml:"sudo"`
}

type Members struct {
	// Nodes lists the control-plane Kubernetes node names. Empty means every node
	// carrying Selector.
	Nodes    []string `yaml:"nodes"`
	Selector string   `yaml:"selector"` // default node-role.kubernetes.io/control-plane
	// Host maps a node name to the remote host name; {{node}} is replaced.
	// Default "{{node}}".
	Host  string   `yaml:"host"`
	First []string `yaml:"first"`
	Last  []string `yaml:"last"`
	// LeaseLast moves the holder of this Lease (a kube-vip VIP, for example) to the end.
	LeaseLast *LeaseRef `yaml:"leaseLast"`
}

type LeaseRef struct {
	Namespace string `yaml:"namespace"`
	Name      string `yaml:"name"`
}

type Command struct {
	Argv    []string          `yaml:"argv"`
	Dir     string            `yaml:"dir"`
	Env     map[string]string `yaml:"env"`
	Timeout Duration          `yaml:"timeout"`
}

type Expect struct {
	Files []FileExpect `yaml:"files"`
	// Restart lists static-pod components (kube-apiserver, ...) that must come back
	// Ready with a start time at or after the last write to a changed file.
	Restart []string `yaml:"restart"`
	// RestartTimeout bounds the wait for each restarted component. Default 5m.
	RestartTimeout Duration `yaml:"restartTimeout"`
}

type FileExpect struct {
	Path string `yaml:"path"`
	// Change is unchanged (default), allowed or required.
	Change string `yaml:"change"`
	// Allow lists regular expressions; every added or removed line must match one.
	// Empty with change allowed/required means any line may change.
	Allow []string `yaml:"allow"`
	// SHA256 of the file after the apply, if known.
	SHA256 string `yaml:"sha256"`
	Count  *Count `yaml:"count"`

	allow []*regexp.Regexp
}

// Count checks how many lines match Pattern before and after the apply.
type Count struct {
	Pattern string `yaml:"pattern"`
	Before  *int   `yaml:"before"`
	After   *int   `yaml:"after"`

	re *regexp.Regexp
}

type Hold struct {
	Mode    string   `yaml:"mode"`
	Command *Command `yaml:"command"`
}

type Watch struct {
	// Nodes whose apply is watched: node Ready counts and the LeaseLast holder are
	// sampled every Interval. "last" (default) watches the final member only.
	Nodes          []string `yaml:"nodes"`
	Interval       Duration `yaml:"interval"`
	FailOnNotReady bool     `yaml:"failOnNotReady"`
}

type Hooks struct {
	// Event receives one JSON object per event on stdin. A failing hook is logged,
	// never fatal.
	Event *Command `yaml:"event"`
}

type Measure struct {
	// AuditDir overrides the directory of the apiserver's --audit-log-path. Empty
	// reads --audit-log-path from Manifest; files are matched by its base name, so
	// rotated copies count too.
	AuditDir string `yaml:"auditDir"`
	// Manifest is read for the --audit-log-max* flags. Default
	// /etc/kubernetes/manifests/kube-apiserver.yaml.
	Manifest string `yaml:"manifest"`
	Top      int    `yaml:"top"`
}

// Duration is a time.Duration that reads "5m" from YAML.
type Duration struct{ time.Duration }

func (d *Duration) UnmarshalYAML(n *yaml.Node) error {
	if n.Value == "" {
		return nil
	}
	v, err := time.ParseDuration(n.Value)
	if err != nil {
		return fmt.Errorf("line %d: %w", n.Line, err)
	}
	d.Duration = v
	return nil
}

func (d Duration) MarshalYAML() (any, error) { return d.String(), nil }

// Load reads, defaults and validates a spec file.
func Load(path string) (*Spec, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	s, err := Parse(b)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	s.Path = path
	return s, nil
}

// Parse defaults and validates spec bytes. Hash covers the bytes as given.
func Parse(b []byte) (*Spec, error) {
	var s Spec
	dec := yaml.NewDecoder(strings.NewReader(string(b)))
	dec.KnownFields(true)
	if err := dec.Decode(&s); err != nil {
		return nil, err
	}
	sum := sha256.Sum256(b)
	s.Hash = hex.EncodeToString(sum[:])
	s.defaults()
	if err := s.validate(); err != nil {
		return nil, err
	}
	return &s, nil
}

func ExpandHome(p string) string {
	if strings.HasPrefix(p, "~/") {
		if h, err := os.UserHomeDir(); err == nil {
			return h + p[1:]
		}
	}
	return p
}

func (s *Spec) defaults() {
	s.Kube.Kubeconfig = ExpandHome(s.Kube.Kubeconfig)
	s.Remote.Ansible.Inventory = ExpandHome(s.Remote.Ansible.Inventory)
	if s.Kube.Namespace == "" {
		s.Kube.Namespace = "kube-system"
	}
	if s.Remote.Kind == "" {
		s.Remote.Kind = RemoteAnsible
	}
	if s.Remote.Ansible.Binary == "" {
		s.Remote.Ansible.Binary = "ansible"
	}
	if s.Remote.Ansible.Module == "" {
		s.Remote.Ansible.Module = "ansible.builtin.shell"
	}
	if s.Remote.Ansible.Become == nil {
		t := true
		s.Remote.Ansible.Become = &t
	}
	if s.Remote.SSH.Sudo == nil {
		t := true
		s.Remote.SSH.Sudo = &t
	}
	if s.Members.Selector == "" {
		s.Members.Selector = "node-role.kubernetes.io/control-plane"
	}
	if s.Members.Host == "" {
		s.Members.Host = "{{node}}"
	}
	if s.Members.LeaseLast != nil && s.Members.LeaseLast.Namespace == "" {
		s.Members.LeaseLast.Namespace = "kube-system"
	}
	if s.Apply.Timeout.Duration == 0 {
		s.Apply.Timeout.Duration = 40 * time.Minute
	}
	if s.Prepare != nil && s.Prepare.Timeout.Duration == 0 {
		s.Prepare.Timeout.Duration = 20 * time.Minute
	}
	if s.Expect.RestartTimeout.Duration == 0 {
		s.Expect.RestartTimeout.Duration = 5 * time.Minute
	}
	if s.Hold.Mode == "" {
		s.Hold.Mode = HoldExit
	}
	if s.Watch.Interval.Duration == 0 {
		s.Watch.Interval.Duration = 10 * time.Second
	}
	if len(s.Watch.Nodes) == 0 {
		s.Watch.Nodes = []string{"last"}
	}
	if s.Measure.Top == 0 {
		s.Measure.Top = 8
	}
	if s.Measure.Manifest == "" {
		s.Measure.Manifest = "/etc/kubernetes/manifests/kube-apiserver.yaml"
	}
	for i := range s.Expect.Files {
		if s.Expect.Files[i].Change == "" {
			s.Expect.Files[i].Change = ChangeUnchanged
		}
	}
}

var safePath = regexp.MustCompile(`^/[A-Za-z0-9._/@+-]+$`)

func (s *Spec) validate() error {
	var errs []string
	add := func(f string, a ...any) { errs = append(errs, fmt.Sprintf(f, a...)) }

	switch s.Remote.Kind {
	case RemoteAnsible:
		if s.Remote.Ansible.Inventory == "" {
			add("remote.ansible.inventory is required")
		}
		switch s.Remote.Ansible.Module {
		case "ansible.builtin.shell", "ansible.builtin.raw", "shell", "raw":
		default:
			add("remote.ansible.module must be ansible.builtin.shell or ansible.builtin.raw, not %q", s.Remote.Ansible.Module)
		}
	case RemoteSSH:
	default:
		add("remote.kind must be ansible or ssh, not %q", s.Remote.Kind)
	}
	if len(s.Apply.Argv) == 0 {
		add("apply.argv is required")
	}
	if !strings.Contains(strings.Join(s.Apply.Argv, " "), "{{host}}") &&
		!strings.Contains(strings.Join(s.Apply.Argv, " "), "{{node}}") {
		add("apply.argv must name the member with {{host}} or {{node}}, so one run touches one member")
	}
	if len(s.Expect.Files) == 0 {
		add("expect.files is required: the gate needs at least one file to compare")
	}
	seen := map[string]bool{}
	for i := range s.Expect.Files {
		f := &s.Expect.Files[i]
		if !safePath.MatchString(f.Path) {
			add("expect.files[%d].path %q must be an absolute path of plain characters", i, f.Path)
		}
		if seen[f.Path] {
			add("expect.files[%d].path %q is listed twice", i, f.Path)
		}
		seen[f.Path] = true
		switch f.Change {
		case ChangeUnchanged, ChangeAllowed, ChangeRequired:
		default:
			add("expect.files[%d].change must be unchanged, allowed or required, not %q", i, f.Change)
		}
		if f.SHA256 != "" && !regexp.MustCompile(`^[0-9a-fA-F]{64}$`).MatchString(f.SHA256) {
			add("expect.files[%d].sha256 must be the full 64-character hex digest", i)
		}
		if f.Change == ChangeUnchanged && (len(f.Allow) > 0 || f.SHA256 != "") {
			add("expect.files[%d]: allow and sha256 need change allowed or required", i)
		}
		for _, a := range f.Allow {
			re, err := regexp.Compile(a)
			if err != nil {
				add("expect.files[%d].allow %q: %v", i, a, err)
				continue
			}
			f.allow = append(f.allow, re)
		}
		if f.Count != nil {
			re, err := regexp.Compile(f.Count.Pattern)
			if err != nil || f.Count.Pattern == "" {
				add("expect.files[%d].count.pattern %q is not a valid expression", i, f.Count.Pattern)
			}
			f.Count.re = re
		}
	}
	if s.SnapshotDir != "" && !safePath.MatchString(s.SnapshotDir) {
		add("snapshotDir %q must be an absolute path of plain characters", s.SnapshotDir)
	}
	switch s.Hold.Mode {
	case HoldNone, HoldPrompt, HoldExit:
	case HoldCommand:
		if s.Hold.Command == nil || len(s.Hold.Command.Argv) == 0 {
			add("hold.mode command needs hold.command.argv")
		}
	default:
		add("hold.mode must be none, prompt, exit or command, not %q", s.Hold.Mode)
	}
	for _, c := range s.Expect.Restart {
		if !regexp.MustCompile(`^[a-z0-9-]+$`).MatchString(c) {
			add("expect.restart %q must be a component name such as kube-apiserver", c)
		}
	}
	if !safePath.MatchString(s.Measure.Manifest) {
		add("measure.manifest %q must be an absolute path of plain characters", s.Measure.Manifest)
	}
	dup := map[string]bool{}
	for _, n := range s.Members.Nodes {
		if dup[n] {
			add("members.nodes lists %q twice", n)
		}
		dup[n] = true
	}
	inFirst := map[string]bool{}
	for _, n := range s.Members.First {
		inFirst[n] = true
	}
	for _, n := range s.Members.Last {
		if inFirst[n] {
			add("%q is in both members.first and members.last", n)
		}
	}
	if s.Measure.AuditDir != "" && !safePath.MatchString(s.Measure.AuditDir) {
		add("measure.auditDir %q must be an absolute path of plain characters", s.Measure.AuditDir)
	}
	if len(errs) > 0 {
		return fmt.Errorf("invalid spec:\n  - %s", strings.Join(errs, "\n  - "))
	}
	return nil
}

// AllowRegexps returns the compiled allow expressions.
func (f *FileExpect) AllowRegexps() []*regexp.Regexp { return f.allow }

// Regexp returns the compiled count pattern.
func (c *Count) Regexp() *regexp.Regexp { return c.re }

// RunID names a new run of this spec: start time plus the spec hash. Resuming is
// done by finding the spec's unfinished journal, never by recomputing the ID.
func (s *Spec) RunID(now time.Time) string {
	return now.UTC().Format("20060102-150405") + "-" + s.Hash[:8]
}

// SnapshotPath returns the snapshot directory for a run.
func (s *Spec) SnapshotPath(runID string) string {
	if s.SnapshotDir != "" {
		return s.SnapshotDir
	}
	return "/root/planestep-" + runID
}

// HostFor maps a node name to its remote host name.
func (s *Spec) HostFor(node string) string {
	return strings.ReplaceAll(s.Members.Host, "{{node}}", node)
}

// Expand replaces {{node}}, {{host}} and {{run}} in each argument.
func Expand(argv []string, vars map[string]string) []string {
	out := make([]string, len(argv))
	for i, a := range argv {
		for k, v := range vars {
			a = strings.ReplaceAll(a, "{{"+k+"}}", v)
		}
		out[i] = a
	}
	return out
}
