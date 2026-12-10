package kube

import (
	"testing"
	"time"
)

func TestParseNodes(t *testing.T) {
	b := []byte(`{"items":[
 {"metadata":{"name":"b","labels":{"x":"1"}},"spec":{"unschedulable":true},"status":{"conditions":[{"type":"Ready","status":"True"}]}},
 {"metadata":{"name":"a"},"spec":{},"status":{"conditions":[{"type":"MemoryPressure","status":"False"},{"type":"Ready","status":"Unknown"}]}}]}`)
	ns, err := parseNodes(b)
	if err != nil || len(ns) != 2 || ns[0].Name != "a" || ns[0].Ready || !ns[1].Ready || !ns[1].Unschedulable {
		t.Fatalf("%+v %v", ns, err)
	}
	s := Summarize(ns)
	if s.Ready != 1 || s.NotReady != 1 || s.Unschedulable != 1 || s.NotReadyNames[0] != "a" {
		t.Fatalf("%+v", s)
	}
}

func TestParsePod(t *testing.T) {
	p, err := parsePod("kube-apiserver-a", []byte(`{"status":{"containerStatuses":[{"ready":true,"state":{"running":{"startedAt":"2026-12-10T00:21:13Z"}}}]}}`))
	if err != nil || !p.Found || !p.Ready || !p.StartedAt.Equal(time.Date(2026, 12, 10, 0, 21, 13, 0, time.UTC)) {
		t.Fatalf("%+v %v", p, err)
	}
	p, err = parsePod("x", []byte("  \n"))
	if err != nil || p.Found {
		t.Fatalf("missing pod: %+v %v", p, err)
	}
	p, _ = parsePod("x", []byte(`{"status":{"containerStatuses":[{"ready":false,"state":{"waiting":{}}}]}}`))
	if !p.Found || p.Ready || !p.StartedAt.IsZero() {
		t.Fatalf("waiting pod: %+v", p)
	}
}
