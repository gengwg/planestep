// Package journal keeps the state of a run in a JSON file, so a run that holds
// between members (or stops on a failed gate) resumes where it left off.
package journal

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/gengwg/planestep/internal/gate"
	"github.com/gengwg/planestep/internal/kube"
)

const (
	StatePending = "pending"
	StateRunning = "running"
	StateDone    = "done"
	StateFailed  = "failed"
)

type Member struct {
	Node      string               `json:"node"`
	Host      string               `json:"host"`
	State     string               `json:"state"`
	Started   *time.Time           `json:"started,omitempty"`
	Finished  *time.Time           `json:"finished,omitempty"`
	NodeClock *time.Time           `json:"nodeClock,omitempty"` // node time at the first snapshot; nil means the originals are not saved yet
	Files     []string             `json:"files,omitempty"`     // every path covered by the first snapshot; none in a member an older version started
	Absent    []string             `json:"absent,omitempty"`    // those of Files that did not exist then
	Gate      *gate.Result         `json:"gate,omitempty"`
	Restarted map[string]time.Time `json:"restarted,omitempty"`
	Watch     []WatchSample        `json:"watch,omitempty"`
	Error     string               `json:"error,omitempty"`
	ApplyLog  string               `json:"applyLog,omitempty"`
}

type WatchSample struct {
	At          time.Time        `json:"at"`
	Nodes       kube.NodeSummary `json:"nodes"`
	LeaseHolder string           `json:"leaseHolder,omitempty"`
	Err         string           `json:"err,omitempty"`
}

// SpecEdit records that the run went on under an edited spec.
type SpecEdit struct {
	At   time.Time `json:"at"`
	From string    `json:"from"` // sha256 of the spec until then
}

type Journal struct {
	Name        string           `json:"name"`
	RunID       string           `json:"runID"`
	SpecPath    string           `json:"specPath"`
	SpecSHA256  string           `json:"specSHA256"`
	SnapshotDir string           `json:"snapshotDir"`
	SpecEdits   []SpecEdit       `json:"specEdits,omitempty"`
	Cluster     string           `json:"cluster,omitempty"` // see kube.ClusterID; empty if it could not be read
	Created     time.Time        `json:"created"`
	Updated     time.Time        `json:"updated"`
	Before      kube.NodeSummary `json:"nodesBefore"`
	LeaseHolder string           `json:"leaseHolderBefore,omitempty"`
	Prepared    *time.Time       `json:"prepared,omitempty"`
	Members     []*Member        `json:"members"`
	Done        *time.Time       `json:"done,omitempty"`

	path string
}

// Path returns where a run's journal lives under dir.
func Path(dir, runID string) string { return filepath.Join(dir, runID+".json") }

// Load reads a journal; a missing file returns (nil, nil).
func Load(path string) (*Journal, error) {
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var j Journal
	if err := json.Unmarshal(b, &j); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if j.RunID == "" || len(j.Members) == 0 {
		return nil, fmt.Errorf("%s: not a run journal", path)
	}
	j.path = path
	return &j, nil
}

// List reads every journal in dir, oldest run first. The error covers the files it
// could not read; any of them may be a run that changed members.
func List(dir string) ([]*Journal, error) {
	files, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []*Journal
	var errs []error
	for _, f := range files {
		if f.IsDir() || !strings.HasSuffix(f.Name(), ".json") {
			continue
		}
		j, err := Load(filepath.Join(dir, f.Name()))
		if err != nil {
			errs = append(errs, err)
		} else if j != nil {
			out = append(out, j)
		}
	}
	return out, errors.Join(errs...)
}

func New(path string) *Journal { return &Journal{path: path} }

// Save writes atomically: a crash mid-write never leaves a torn journal.
func (j *Journal) Save() error {
	j.Updated = time.Now().UTC()
	if err := os.MkdirAll(filepath.Dir(j.path), 0o700); err != nil {
		return err
	}
	b, err := json.MarshalIndent(j, "", "  ")
	if err != nil {
		return err
	}
	tmp := j.path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, j.path)
}

func (j *Journal) File() string { return j.path }

// Started lists the members the run may have changed. One that a resume queued again
// is pending but still counts.
func (j *Journal) Started() []string {
	var out []string
	for _, m := range j.Members {
		if m.State != StatePending || m.Started != nil {
			out = append(out, m.Node)
		}
	}
	return out
}

// Member returns the run's record of node, or nil.
func (j *Journal) Member(node string) *Member {
	for _, m := range j.Members {
		if m.Node == node {
			return m
		}
	}
	return nil
}

// Next returns the first member not done, or nil when every member is done.
func (j *Journal) Next() *Member {
	for _, m := range j.Members {
		if m.State != StateDone {
			return m
		}
	}
	return nil
}

// Previous returns the last member that finished, or nil.
func (j *Journal) Previous() *Member {
	var p *Member
	for _, m := range j.Members {
		if m.State == StateDone {
			p = m
		}
	}
	return p
}
