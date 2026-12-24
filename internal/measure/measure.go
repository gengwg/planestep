// Package measure counts kube-apiserver audit events per member over a time window,
// by user, so a rollout can report what a policy change did to log volume and
// retention. The counting runs on the node with awk; logs never leave the host.
package measure

import (
	"bufio"
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/gengwg/planestep/internal/remote"
)

type Member struct {
	Host       string           `json:"host"`
	Events     int64            `json:"events"`
	Bytes      int64            `json:"bytes"`
	Users      map[string]int64 `json:"users"`
	MaxBackup  int              `json:"maxBackup,omitempty"`
	MaxSizeMB  int              `json:"maxSizeMB,omitempty"`
	MaxAgeDays int              `json:"maxAgeDays,omitempty"`
	FreeBytes  int64            `json:"freeBytes,omitempty"`
	LogPath    string           `json:"logPath,omitempty"`
	NoFiles    bool             `json:"noFiles,omitempty"`
	// KeptFrom is the oldest event left, set when it is after the window start: the
	// events before it have rotated out and are missing from the counts.
	KeptFrom *time.Time `json:"keptFrom,omitempty"`
	Err      string     `json:"error,omitempty"`
}

type Result struct {
	From    time.Time `json:"from"`
	To      time.Time `json:"to"`
	Members []Member  `json:"members"`
}

// Script returns the shell run on each member. It finds the audit log from the
// apiserver manifest's --audit-log-path (auditDir overrides the directory), reads
// the files written since from (find -newermt with an epoch, so the host's time zone
// cannot shift the window), keeps events whose stageTimestamp falls in [from, to),
// and prints totals, per-user counts, the rotation flags and free space. Rotated files
// may be gzipped (--audit-log-compress); while one is being compressed the plain file is
// still there, so its .gz is skipped. Older files are not read, but if there are none
// and the oldest event is after from, the start of the window is gone: "keptfrom".
func Script(auditDir, manifest string, from, to time.Time) string {
	f := from.UTC().Format("2006-01-02T15:04:05")
	t := to.UTC().Format("2006-01-02T15:04:05")
	return fmt.Sprintf(`set -eu
M=%[1]s
P=$(grep -oE -- '--audit-log-path=[^ "]+' "$M" 2>/dev/null | head -1 | cut -d= -f2 || true)
D=%[2]s
[ -n "$D" ] || D=$(dirname "${P:-/nonexistent/x}")
B=$(basename "${P:-}"); B=${B%%.log}
echo "path ${P:-unknown} dir $D"
F=$(find "$D" -maxdepth 1 -type f -name "${B}*" -newermt "@%[3]d" 2>/dev/null | sort || true)
OLD=$(find "$D" -maxdepth 1 -type f -name "${B}*" ! -newermt "@%[3]d" 2>/dev/null | head -1 || true)
if [ -n "$F" ]; then
for f in $F; do
  if [ "$f" != "${f%%.gz}" ] && [ -e "${f%%.gz}" ]; then continue; fi
  gzip -cdf < "$f" || printf '\n==UNREADABLE %%s\n' "$f"
done | awk -v s=%[4]q -v e=%[5]q -v old="${OLD:+1}" '
/^==UNREADABLE / { print "unreadable " substr($0, 14); next }
match($0, /"stageTimestamp":"[^"]+"/) {
  ts = substr($0, RSTART+18, RLENGTH-19)
  if (o == "" || ts < o) o = ts
  if (ts < s || ts >= e) next
  n++; b += length($0) + 1
  if (match($0, /"user":\{"username":"[^"]+"/)) u[substr($0, RSTART+20, RLENGTH-21)]++
}
END {
  printf "total %%d %%d\n", n, b; for (k in u) printf "user %%d %%s\n", u[k], k
  if (!old && substr(o, 1, 19) > s) print "keptfrom " o
}'
else echo "total 0 0"; echo "nofiles"; fi
for k in maxbackup maxsize maxage; do v=$(grep -oE -- "--audit-log-$k=[0-9]+" "$M" 2>/dev/null | head -1 | cut -d= -f2 || true); echo "flag $k ${v:--1}"; done
echo "free $(df -Pk "$D" 2>/dev/null | awk 'NR==2 {print $4*1024}')"
`, remote.Quote(manifest), remote.Quote(auditDir), from.Unix(), f, t)
}

// Parse reads the script's output for one member.
func Parse(host, out string) Member {
	m := Member{Host: host, Users: map[string]int64{}}
	sc := bufio.NewScanner(strings.NewReader(out))
	sc.Buffer(make([]byte, 1024*1024), 1024*1024)
	for sc.Scan() {
		f := strings.Fields(sc.Text())
		if len(f) == 0 {
			continue
		}
		switch f[0] {
		case "total":
			if len(f) == 3 {
				m.Events, _ = strconv.ParseInt(f[1], 10, 64)
				m.Bytes, _ = strconv.ParseInt(f[2], 10, 64)
			}
		case "user":
			if len(f) >= 3 {
				n, _ := strconv.ParseInt(f[1], 10, 64)
				m.Users[strings.Join(f[2:], " ")] = n
			}
		case "flag":
			if len(f) == 3 {
				v, _ := strconv.Atoi(f[2])
				switch f[1] {
				case "maxbackup":
					m.MaxBackup = v
				case "maxsize":
					m.MaxSizeMB = v
				case "maxage":
					m.MaxAgeDays = v
				}
			}
		case "path":
			if len(f) >= 2 {
				m.LogPath = f[1]
			}
		case "keptfrom":
			if t, err := time.Parse(time.RFC3339, strings.Join(f[1:], " ")); err == nil {
				m.KeptFrom = &t
			}
		case "unreadable":
			if m.Err != "" {
				m.Err += ", "
			}
			m.Err += "cannot read " + strings.Join(f[1:], " ")
		case "nofiles":
			m.NoFiles = true
		case "free":
			if len(f) == 2 {
				m.FreeBytes, _ = strconv.ParseInt(f[1], 10, 64)
			}
		}
	}
	return m
}

// Run measures every host. A failed host is recorded, not fatal.
func Run(ctx context.Context, r remote.Remote, hosts []string, auditDir, manifest string, from, to time.Time) Result {
	res := Result{From: from.UTC(), To: to.UTC()}
	for _, h := range hosts {
		out, err := r.Shell(ctx, h, Script(auditDir, manifest, from, to))
		m := Parse(h, out)
		if err != nil {
			m.Err = err.Error()
		}
		res.Members = append(res.Members, m)
	}
	return res
}

// Failed is an error naming the members that could not be measured, or nil.
func (r Result) Failed() error {
	var bad []string
	for _, m := range r.Members {
		if m.Err != "" {
			bad = append(bad, m.Host)
		}
	}
	if len(bad) == 0 {
		return nil
	}
	return fmt.Errorf("could not measure %d of %d members: %s", len(bad), len(r.Members), strings.Join(bad, ", "))
}

// kept is the part of the window m's log still covers, which its rates are based on.
func (r Result) kept(m Member) time.Duration {
	if m.KeptFrom != nil {
		return r.To.Sub(*m.KeptFrom)
	}
	return r.To.Sub(r.From)
}

// RetentionDays estimates how many days of audit log a member keeps at the measured
// rate: (maxbackup+1) files of maxsize MB, capped by maxage. A missing or zero
// maxbackup or maxsize means no file limit, so only maxage (or the disk) bounds it.
// 0 means unknown.
func (m Member) RetentionDays(window time.Duration) (days float64, bound string) {
	if m.MaxBackup <= 0 || m.MaxSizeMB <= 0 {
		if m.MaxAgeDays > 0 {
			return float64(m.MaxAgeDays), "maxage"
		}
		return 0, ""
	}
	if m.Bytes == 0 || window <= 0 {
		return 0, ""
	}
	perDay := float64(m.Bytes) * float64(24*time.Hour) / float64(window)
	ceiling := float64(m.MaxBackup+1) * float64(m.MaxSizeMB) * 1024 * 1024
	days = ceiling / perDay
	if m.MaxAgeDays > 0 && days > float64(m.MaxAgeDays) {
		return float64(m.MaxAgeDays), "maxage"
	}
	return days, "size"
}

// Markdown renders the result as a per-member table plus the top writers.
func (r Result) Markdown(top int) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Audit volume %s to %s UTC (%s)\n\n", r.From.Format("2006-01-02 15:04"), r.To.Format("15:04"), r.To.Sub(r.From))
	b.WriteString("| member | events | MB | MB/day | retention |\n|---|---:|---:|---:|---|\n")
	var te, tb, tday int64
	total, measured, warnings := "total", 0, ""
	users := map[string]int64{}
	for _, m := range r.Members {
		if m.Err != "" {
			fmt.Fprintf(&b, "| %s | error: %s | | | |\n", m.Host, m.Err)
			continue
		}
		w := r.kept(m)
		measured++
		te += m.Events
		tb += m.Bytes
		tday += perDay(m.Bytes, w)
		if m.KeptFrom != nil {
			warnings += fmt.Sprintf("Warning: the log on %s starts at %s UTC, after the window start, so its counts are low. MB/day and retention use the time the log covers.\n\n", m.Host, m.KeptFrom.UTC().Format("2006-01-02 15:04:05"))
		}
		for u, n := range m.Users {
			users[u] += n
		}
		days, bound := m.RetentionDays(w)
		ret := "unknown"
		if m.NoFiles {
			ret = "no audit files found at " + m.LogPath
		}
		if days > 0 {
			ret = fmt.Sprintf("%.0f days (%s-bound, %d files)", days, bound, m.MaxBackup+1)
		}
		fmt.Fprintf(&b, "| %s | %d | %.1f | %.0f | %s |\n", m.Host, m.Events, mb(m.Bytes), mb(perDay(m.Bytes, w)), ret)
	}
	if measured < len(r.Members) {
		total = fmt.Sprintf("total of %d of %d members", measured, len(r.Members))
	}
	fmt.Fprintf(&b, "| %s | %d | %.1f | %.0f | |\n\n%s", total, te, mb(tb), mb(tday), warnings)
	type kv struct {
		k string
		v int64
	}
	var list []kv
	for k, v := range users {
		list = append(list, kv{k, v})
	}
	sort.Slice(list, func(i, j int) bool {
		if list[i].v != list[j].v {
			return list[i].v > list[j].v
		}
		return list[i].k < list[j].k
	})
	if len(list) > 0 {
		b.WriteString("Top writers (events in the window, all members):\n\n")
		for i, e := range list {
			if i == top {
				break
			}
			fmt.Fprintf(&b, "- %d %s\n", e.v, e.k)
		}
	}
	return b.String()
}

func mb(b int64) float64 { return float64(b) / 1e6 }

func perDay(b int64, w time.Duration) int64 {
	if w <= 0 {
		return 0
	}
	return int64(float64(b) * float64(24*time.Hour) / float64(w))
}
