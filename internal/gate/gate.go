// Package gate compares a member's files before and after the apply against what
// the spec says may change. Any change nobody declared stops the rollout.
package gate

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/gengwg/planestep/internal/spec"
)

// FileResult is the gate's verdict on one file.
type FileResult struct {
	Path        string   `json:"path"`
	Changed     bool     `json:"changed"`
	Missing     bool     `json:"missing,omitempty"` // neither before nor after
	Created     bool     `json:"created,omitempty"`
	Deleted     bool     `json:"deleted,omitempty"`
	Added       []string `json:"added,omitempty"`
	Removed     []string `json:"removed,omitempty"`
	SHA256After string   `json:"sha256After"`
	CountBefore *int     `json:"countBefore,omitempty"`
	CountAfter  *int     `json:"countAfter,omitempty"`
	Problems    []string `json:"problems,omitempty"`
}

type Result struct {
	Files []FileResult `json:"files"`
}

func (r Result) OK() bool {
	for _, f := range r.Files {
		if len(f.Problems) > 0 {
			return false
		}
	}
	return true
}

// Problems lists every file problem, prefixed with its path.
func (r Result) Problems() []string {
	var out []string
	for _, f := range r.Files {
		for _, p := range f.Problems {
			out = append(out, f.Path+": "+p)
		}
	}
	return out
}

// Summary is one line per changed file, for logs and the report.
func (r Result) Summary() []string {
	var out []string
	for _, f := range r.Files {
		switch {
		case f.Missing:
			out = append(out, fmt.Sprintf("%s: still does not exist", f.Path))
		case f.Deleted:
			out = append(out, fmt.Sprintf("%s: removed", f.Path))
		case !f.Changed:
			out = append(out, fmt.Sprintf("%s: unchanged", f.Path))
		default:
			how := ""
			if f.Created {
				how = "created, "
			}
			s := fmt.Sprintf("%s: %s+%d/-%d lines, sha256 %s", f.Path, how, len(f.Added), len(f.Removed), short(f.SHA256After))
			if f.CountBefore != nil && f.CountAfter != nil {
				s += fmt.Sprintf(", count %d -> %d", *f.CountBefore, *f.CountAfter)
			}
			out = append(out, s)
		}
	}
	return out
}

// Created lists the files the apply created. The snapshots cannot undo those.
func (r Result) Created() []string {
	var out []string
	for _, f := range r.Files {
		if f.Created {
			out = append(out, f.Path)
		}
	}
	return out
}

func short(s string) string {
	if len(s) > 8 {
		return s[:8]
	}
	return s
}

// CheckIn is Check for a file that may be missing from before or after. A file the spec
// lets change may be created; its old content counts as empty. None may be removed.
func CheckIn(fe *spec.FileExpect, before, after map[string]string) FileResult {
	b, had := before[fe.Path]
	a, has := after[fe.Path]
	r := Check(fe, b, a)
	switch {
	case had && has:
		return r
	case had:
		r.Deleted = true
		r.Problems = []string{"removed by the apply"}
	case has:
		r.Created = true
		if fe.Change == spec.ChangeUnchanged {
			r.Problems = []string{"created but expected unchanged" + describe(r)}
		}
	default:
		r.Missing = true
		// Most likely a mistyped path: the file that did change was never looked at.
		if fe.Change == spec.ChangeAllowed {
			r.Problems = []string{"does not exist before or after the apply; correct the path or take it out"}
		}
	}
	r.Changed = had || has
	if !has {
		r.SHA256After = ""
	}
	return r
}

// Check evaluates one file. before and after are the full file contents.
func Check(fe *spec.FileExpect, before, after string) FileResult {
	r := FileResult{Path: fe.Path}
	sum := sha256.Sum256([]byte(after))
	r.SHA256After = hex.EncodeToString(sum[:])
	r.Added, r.Removed = Diff(lines(before), lines(after))
	r.Changed = before != after
	switch fe.Change {
	case spec.ChangeUnchanged:
		if r.Changed {
			r.Problems = append(r.Problems, "changed but expected unchanged"+describe(r))
		}
	case spec.ChangeRequired:
		if !r.Changed {
			r.Problems = append(r.Problems, "unchanged but a change was required")
		}
	}
	if fe.Change != spec.ChangeUnchanged && len(fe.AllowRegexps()) > 0 {
		for _, l := range r.Added {
			if !matchAny(fe, l) {
				r.Problems = append(r.Problems, "added line not allowed: "+strings.TrimSpace(l))
			}
		}
		for _, l := range r.Removed {
			if !matchAny(fe, l) {
				r.Problems = append(r.Problems, "removed line not allowed: "+strings.TrimSpace(l))
			}
		}
	}
	if fe.SHA256 != "" && r.SHA256After != strings.ToLower(fe.SHA256) {
		r.Problems = append(r.Problems, fmt.Sprintf("sha256 %s, expected %s", short(r.SHA256After), fe.SHA256))
	}
	if fe.Count != nil {
		b, a := count(fe.Count, before), count(fe.Count, after)
		r.CountBefore, r.CountAfter = &b, &a
		if fe.Count.Before != nil && b != *fe.Count.Before {
			r.Problems = append(r.Problems, fmt.Sprintf("%d lines match %q before, expected %d", b, fe.Count.Pattern, *fe.Count.Before))
		}
		if fe.Count.After != nil && a != *fe.Count.After {
			r.Problems = append(r.Problems, fmt.Sprintf("%d lines match %q after, expected %d", a, fe.Count.Pattern, *fe.Count.After))
		}
	}
	return r
}

// CheckBefore evaluates only the "before" expectations, for the preflight: a member
// whose files already differ from what the spec assumes is not touched.
func CheckBefore(fe *spec.FileExpect, before string) []string {
	var p []string
	if fe.Count != nil && fe.Count.Before != nil {
		if b := count(fe.Count, before); b != *fe.Count.Before {
			p = append(p, fmt.Sprintf("%d lines match %q, expected %d before the apply", b, fe.Count.Pattern, *fe.Count.Before))
		}
	}
	return p
}

func describe(r FileResult) string {
	var parts []string
	for i, l := range r.Added {
		if i == 3 {
			parts = append(parts, "...")
			break
		}
		parts = append(parts, "+"+strings.TrimSpace(l))
	}
	for i, l := range r.Removed {
		if i == 3 {
			parts = append(parts, "...")
			break
		}
		parts = append(parts, "-"+strings.TrimSpace(l))
	}
	if len(parts) == 0 {
		return ""
	}
	return " (" + strings.Join(parts, "; ") + ")"
}

func matchAny(fe *spec.FileExpect, l string) bool {
	for _, re := range fe.AllowRegexps() {
		if re.MatchString(l) {
			return true
		}
	}
	return false
}

func count(c *spec.Count, s string) int {
	n := 0
	for _, l := range lines(s) {
		if c.Regexp().MatchString(l) {
			n++
		}
	}
	return n
}

func lines(s string) []string {
	if s == "" {
		return nil
	}
	return strings.Split(strings.TrimRight(s, "\n"), "\n")
}

// Diff returns the lines added in b and removed from a, in order, using a longest
// common subsequence. Control-plane manifests and policies are small, so O(n*m) is fine.
func Diff(a, b []string) (added, removed []string) {
	n, m := len(a), len(b)
	lcs := make([][]int, n+1)
	for i := range lcs {
		lcs[i] = make([]int, m+1)
	}
	for i := n - 1; i >= 0; i-- {
		for j := m - 1; j >= 0; j-- {
			if a[i] == b[j] {
				lcs[i][j] = lcs[i+1][j+1] + 1
			} else if lcs[i+1][j] >= lcs[i][j+1] {
				lcs[i][j] = lcs[i+1][j]
			} else {
				lcs[i][j] = lcs[i][j+1]
			}
		}
	}
	i, j := 0, 0
	for i < n && j < m {
		switch {
		case a[i] == b[j]:
			i++
			j++
		case lcs[i+1][j] >= lcs[i][j+1]:
			removed = append(removed, a[i])
			i++
		default:
			added = append(added, b[j])
			j++
		}
	}
	removed = append(removed, a[i:]...)
	added = append(added, b[j:]...)
	return added, removed
}
