package measure

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestParseAndRetention(t *testing.T) {
	out := "total 1200 2400000\nuser 1000 system:serviceaccount:ns:op\nuser 200 kubernetes-admin\nflag maxbackup 30\nflag maxsize 100\nflag maxage 30\nfree 1000000000\n"
	m := Parse("cp-1", out)
	if m.Events != 1200 || m.Bytes != 2400000 || m.Users["kubernetes-admin"] != 200 || m.MaxBackup != 30 || m.FreeBytes != 1e9 {
		t.Fatalf("%+v", m)
	}
	days, bound := m.RetentionDays(time.Hour)
	if bound != "maxage" || days != 30 {
		t.Fatalf("2.4 MB/h into 3.2 GB should be maxage-bound: %v %v", days, bound)
	}
	m.Bytes = 1e9 // 24 GB/day
	days, bound = m.RetentionDays(time.Hour)
	if bound != "size" || days < 0.13 || days > 0.14 {
		t.Fatalf("size-bound: %v %v", days, bound)
	}
	md := Result{From: time.Unix(0, 0), To: time.Unix(3600, 0), Members: []Member{Parse("cp-1", out)}}.Markdown(5)
	if !strings.Contains(md, "| cp-1 | 1200 |") || !strings.Contains(md, "1000 system:serviceaccount:ns:op") {
		t.Fatal(md)
	}
}

// TestScriptOnRealFiles runs the generated shell against a temp audit dir laid out
// like Kubespray's (kube-apiserver-audit.log plus a rotated copy), so the awk offsets,
// the time window and the file matching are checked for real.
func TestScriptOnRealFiles(t *testing.T) {
	if _, err := exec.LookPath("awk"); err != nil {
		t.Skip("no awk")
	}
	dir := t.TempDir()
	ev := func(user, ts string) string {
		return `{"kind":"Event","user":{"username":"` + user + `"},"stageTimestamp":"` + ts + `"}`
	}
	current := []string{ev("alice", "2026-12-10T01:00:05.000001Z"), ev("bob", "2026-12-10T01:59:59.999999Z"), ev("alice", "2026-12-10T02:00:00.000000Z")}
	rotated := []string{ev("carol", "2026-12-10T00:59:59.000000Z"), ev("dave", "2026-12-10T01:10:00.000000Z")}
	other := []string{ev("eve", "2026-12-10T01:20:00.000000Z")}
	write := func(name string, lines []string) {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		mt := time.Date(2026, 12, 10, 2, 0, 0, 0, time.UTC)
		os.Chtimes(p, mt, mt)
	}
	write("kube-apiserver-audit.log", current)
	write("kube-apiserver-audit-2026-12-10T01-30-00.000.log", rotated)
	write("other.log", other)
	manifest := filepath.Join(dir, "kube-apiserver.yaml")
	os.WriteFile(manifest, []byte("    - --audit-log-path="+filepath.Join(dir, "kube-apiserver-audit.log")+"\n    - --audit-log-maxbackup=10\n    - --audit-log-maxsize=100\n"), 0o644)
	from := time.Date(2026, 12, 10, 1, 0, 0, 0, time.UTC)
	out, err := exec.Command("sh", "-c", Script("", manifest, from, from.Add(time.Hour))).CombinedOutput()
	if err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	m := Parse("local", string(out))
	if m.Events != 3 || m.Users["alice"] != 1 || m.Users["bob"] != 1 || m.Users["dave"] != 1 || m.Users["carol"] != 0 || m.Users["eve"] != 0 {
		t.Fatalf("want alice, bob (current) and dave (rotated) only: %+v\n%s", m, out)
	}
	if m.MaxBackup != 10 || m.MaxSizeMB != 100 || m.MaxAgeDays != -1 || !strings.HasSuffix(m.LogPath, "kube-apiserver-audit.log") {
		t.Fatalf("flags/path: %+v", m)
	}
	if want := int64(len(current[0]) + 1 + len(current[1]) + 1 + len(rotated[1]) + 1); m.Bytes != want {
		t.Fatalf("bytes %d want %d", m.Bytes, want)
	}
}

func TestRetentionUnlimitedBackups(t *testing.T) {
	m := Member{Bytes: 1e9, MaxBackup: 0, MaxSizeMB: 100, MaxAgeDays: 30}
	if d, b := m.RetentionDays(time.Hour); d != 30 || b != "maxage" {
		t.Fatalf("maxbackup 0 means no file limit: %v %v", d, b)
	}
	m.MaxAgeDays = -1
	if d, _ := m.RetentionDays(time.Hour); d != 0 {
		t.Fatalf("no limits at all: unknown, got %v", d)
	}
}
