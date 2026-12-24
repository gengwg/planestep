// Package report renders a run's journal as Markdown, for a change record or a
// message to whoever asked for the change.
package report

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/gengwg/planestep/internal/journal"
)

func Markdown(j *journal.Journal) string {
	var b strings.Builder
	status := "in progress"
	if j.Done != nil {
		status = "done " + j.Done.Format("2006-01-02 15:04 UTC")
	}
	fmt.Fprintf(&b, "## %s (run %s, %s)\n\n", nonEmpty(j.Name, "control-plane rollout"), j.RunID, status)
	fmt.Fprintf(&b, "- Spec sha256 `%s`, snapshots in `%s` on each member.\n", short(j.SpecSHA256, 12), j.SnapshotDir)
	for _, ed := range j.SpecEdits {
		fmt.Fprintf(&b, "- Spec edited during the run, %s (was sha256 `%s`); every member was redone under the new one.\n", ed.At.Format("2006-01-02 15:04 UTC"), short(ed.From, 12))
	}
	fmt.Fprintf(&b, "- Nodes before: %s.\n", j.Before)
	if j.LeaseHolder != "" {
		fmt.Fprintf(&b, "- Lease holder before: %s (went last).\n", j.LeaseHolder)
	}
	b.WriteString("\n| # | member | state | finished (UTC) | restarted | gate |\n|---|---|---|---|---|---|\n")
	for i, m := range j.Members {
		fin := ""
		if m.Finished != nil {
			fin = m.Finished.Format("15:04:05")
		}
		var rs []string
		comps := make([]string, 0, len(m.Restarted))
		for c := range m.Restarted {
			comps = append(comps, c)
		}
		sort.Strings(comps)
		for _, c := range comps {
			rs = append(rs, c+" "+m.Restarted[c].UTC().Format("15:04:05"))
		}
		g := ""
		if m.Gate != nil {
			g = strings.Join(m.Gate.Summary(), "<br>")
		}
		if m.Error != "" {
			g += "<br>**" + m.Error + "**"
		}
		fmt.Fprintf(&b, "| %d | %s | %s | %s | %s | %s |\n", i+1, m.Node, m.State, fin, strings.Join(rs, ", "), g)
	}
	created := map[string][]string{}
	for _, m := range j.Members {
		paths := m.Absent // an apply that stopped before the gate may have created them
		if m.Gate != nil {
			paths = m.Gate.Created()
		}
		for _, p := range paths {
			created[p] = append(created[p], m.Node)
		}
	}
	paths := make([]string, 0, len(created))
	for p := range created {
		paths = append(paths, p)
	}
	sort.Strings(paths)
	for _, p := range paths {
		fmt.Fprintf(&b, "\n`%s` did not exist before on %s. The snapshots have no copy: to roll back, remove it.\n", p, strings.Join(created[p], ", "))
	}
	for _, m := range j.Members {
		if len(m.Watch) == 0 {
			continue
		}
		states := map[string]int{}
		var order []string
		for _, s := range m.Watch {
			k := s.Nodes.String()
			if s.Err != "" {
				k = "unreadable: " + s.Err
			}
			if s.LeaseHolder != "" {
				k += ", lease on " + s.LeaseHolder
			}
			if states[k] == 0 {
				order = append(order, k)
			}
			states[k]++
		}
		span := m.Watch[len(m.Watch)-1].At.Sub(m.Watch[0].At).Round(time.Second)
		fmt.Fprintf(&b, "\nWatch during %s (%d samples over %s):\n", m.Node, len(m.Watch), span)
		for _, k := range order {
			fmt.Fprintf(&b, "- %d x %s\n", states[k], k)
		}
	}
	return b.String()
}

func nonEmpty(s, d string) string {
	if s == "" {
		return d
	}
	return s
}

func short(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}
