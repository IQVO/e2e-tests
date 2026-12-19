package sim

import (
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"
)

// statsFailureCap is the documented bound of CallStats.Failures ("first 50").
const statsFailureCap = 50

var (
	statsRoutes   = []string{"GET /orders", "POST /orders", "GET /orders/{id}", "POST /waves/{id}/release"}
	statsStatuses = []int{0, 100, 200, 201, 204, 299, 300, 404, 409, 422, 499, 500, 502, 503, 599}
	statsDetails  = []string{"", "boom", "connection refused", strings.Repeat("x", 299), strings.Repeat("y", 300), strings.Repeat("z", 301), strings.Repeat("é", 200)}
)

// statsModel is the report a reader expects after a series of answers: a plain log of every answer
// recorded, from which every getter is recomputed by brute force.
type statsModel struct {
	log []statsAnswer
}

type statsAnswer struct {
	route  string
	status int
	d      time.Duration
	detail string
}

// failing: a transport error (status 0) or a server error (5xx) is what the report keeps.
func statsFailing(status int) bool { return status == 0 || (status >= 500 && status <= 599) }

// statsCut is the documented truncation of a failure's detail: the first 300 bytes plus "…".
func statsCut(s string) string {
	if len(s) > 300 {
		return s[:300] + "…"
	}
	return s
}

func (m *statsModel) failures() []string {
	var out []string
	for _, a := range m.log {
		if statsFailing(a.status) && len(out) < statsFailureCap {
			out = append(out, a.route+" -> "+fmt.Sprint(a.status)+" "+statsCut(a.detail))
		}
	}
	return out
}

func (m *statsModel) count5xx() int {
	n := 0
	for _, a := range m.log {
		if statsFailing(a.status) {
			n++
		}
	}
	return n
}

func (m *statsModel) lines() []RouteLine {
	byRoute := map[string]*RouteLine{}
	total := map[string]time.Duration{}
	for _, a := range m.log {
		l := byRoute[a.route]
		if l == nil {
			l = &RouteLine{Route: a.route, Statuses: map[int]int{}}
			byRoute[a.route] = l
		}
		l.Calls++
		l.Statuses[a.status]++
		total[a.route] += a.d
	}
	out := []RouteLine{}
	for r, l := range byRoute {
		l.AvgMs = float64(total[r].Milliseconds()) / float64(l.Calls)
		out = append(out, *l)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Route < out[j].Route })
	return out
}

type statsHarness struct {
	s   *CallStats
	m   statsModel
	cov *modelCoverage
}

func (h *statsHarness) drawAnswer(t *rapid.T) statsAnswer {
	return statsAnswer{
		route:  rapid.SampledFrom(statsRoutes).Draw(t, "route"),
		status: rapid.SampledFrom(statsStatuses).Draw(t, "status"),
		d:      time.Duration(rapid.Int64Range(0, 5_000_000_000).Draw(t, "latency")),
		detail: rapid.SampledFrom(statsDetails).Draw(t, "detail"),
	}
}

func (h *statsHarness) record(t *rapid.T) {
	a := h.drawAnswer(t)
	h.s.Record(a.route, a.status, a.d, a.detail)
	h.m.log = append(h.m.log, a)
	if statsFailing(a.status) {
		h.cov.hit("record:failure")
	} else {
		h.cov.hit("record:ok")
	}
}

// burst records a run of failing answers in one step, so a run of the default 30 steps reaches the cap.
func (h *statsHarness) burst(t *rapid.T) {
	n := rapid.IntRange(1, 60).Draw(t, "burst")
	for range n {
		a := h.drawAnswer(t)
		a.status = rapid.SampledFrom([]int{0, 500, 503, 599}).Draw(t, "failStatus")
		h.s.Record(a.route, a.status, a.d, a.detail)
		h.m.log = append(h.m.log, a)
	}
	if h.m.count5xx() > statsFailureCap {
		h.cov.hit("burst:beyond-cap")
	}
}

// nilRecord: a Client built without statistics records into a nil *CallStats; that must not panic.
func (h *statsHarness) nilRecord(t *rapid.T) {
	a := h.drawAnswer(t)
	var none *CallStats
	none.Record(a.route, a.status, a.d, a.detail)
	h.cov.hit("record:nil")
}

func (h *statsHarness) failures(t *rapid.T) {
	got := h.s.Failures()
	want := h.m.failures()
	if !reflect.DeepEqual(got, want) && (len(got) != 0 || len(want) != 0) {
		t.Fatalf("Failures() =\n%q\nwant\n%q", got, want)
	}
	if len(got) > 0 { // the answer is a copy: writing to it changes nothing inside
		got[0] = "tampered"
		if again := h.s.Failures(); again[0] == "tampered" {
			t.Fatal("Failures() shares its slice with the statistics")
		}
	}
}

func (h *statsHarness) count5xx(t *rapid.T) {
	if got, want := h.s.Count5xx(), h.m.count5xx(); got != want {
		t.Fatalf("Count5xx() = %d, want %d", got, want)
	}
}

func (h *statsHarness) lines(t *rapid.T) {
	got := h.s.Lines()
	want := h.m.lines()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Lines() =\n%+v\nwant\n%+v", got, want)
	}
	for _, l := range got { // the per-route status maps are copies too
		for c := range l.Statuses {
			l.Statuses[c] = -1
		}
	}
	if !reflect.DeepEqual(h.s.Lines(), want) {
		t.Fatal("Lines() shares its status maps with the statistics")
	}
}

// check is the invariant: every answer is counted once in Lines, the failure list never grows past its
// cap, and it holds min(cap, failing answers) entries.
func (h *statsHarness) check(t *rapid.T) {
	calls := 0
	for _, l := range h.s.Lines() {
		calls += l.Calls
	}
	if calls != len(h.m.log) {
		t.Fatalf("Lines count %d calls, %d were recorded", calls, len(h.m.log))
	}
	if n := len(h.s.Failures()); n != min(statsFailureCap, h.m.count5xx()) {
		t.Fatalf("%d failures kept, want min(%d, %d)", n, statsFailureCap, h.m.count5xx())
	}
}

func (h *statsHarness) state() string {
	switch n := h.m.count5xx(); {
	case len(h.m.log) == 0:
		return "empty"
	case n == 0:
		return "no-failures"
	case n <= statsFailureCap:
		return "failures"
	default:
		return "capped"
	}
}

func runStatsModel(t *testing.T, cov *modelCoverage) {
	rapid.Check(t, func(t *rapid.T) {
		h := &statsHarness{s: NewCallStats(), cov: cov}
		cov.repeat(t, map[string]func(*rapid.T){
			"record":    h.record,
			"burst":     h.burst,
			"nilRecord": h.nilRecord,
			"failures":  h.failures,
			"count5xx":  h.count5xx,
			"lines":     h.lines,
		}, h.check, h.state)
	})
}

// TestCallStatsModelProp: after any series of answers (transport errors, 1xx-5xx, empty and over-long
// details, zero and long latencies, runs past the failure cap, records into a nil *CallStats), every
// getter agrees with a brute-force recount of the answer log: Failures keeps the first 50 transport
// errors and 5xx answers with the detail cut at 300 bytes, Count5xx counts all of them, Lines has one
// row per route sorted by route with exact status counts and the integer-millisecond average; answers
// are copies.
func TestCallStatsModelProp(t *testing.T) { runStatsModel(t, nil) }

// TestCallStatsModelPropCoverage: the generator reaches every state (no failures, failures, past the
// cap) and every action at the default 100 checks.
func TestCallStatsModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	runStatsModel(t, cov)
	cov.require(t, []string{"no-failures", "failures", "capped"}, "record:ok", "record:failure", "record:nil", "burst:beyond-cap")
}
