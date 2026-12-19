package transport

import (
	"context"
	"errors"
	"testing"
	"time"

	"pgregory.net/rapid"
)

// timelineModel keeps EVERY instant known per tracking number (observed or stamped); the line of a
// number is the newest of them. That is the documented contract ("Stamp never returns a time at or before
// the last one known for that tracking number") stated as a set, not the code's single running maximum.
type timelineModel struct {
	known map[string][]time.Time
}

func (m *timelineModel) newest(tn string) (time.Time, bool) {
	var best time.Time
	for i, at := range m.known[tn] {
		if i == 0 || at.Sub(best) > 0 {
			best = at
		}
	}
	return best, len(m.known[tn]) > 0
}

var timelineTNs = []string{"TN-1", "TN-2", "TN-3", ""}

type timelineHarness struct {
	tl   *Timeline
	m    timelineModel
	base time.Time
	cov  *modelCoverage
}

// drawAt draws an instant near the line of tn (equal, 1ns/1ms either side, a minute off), sometimes the
// zero time, and sometimes in another zone (Stamp must compare instants, not wall clocks).
func (h *timelineHarness) drawAt(t *rapid.T, tn string) time.Time {
	if rapid.IntRange(0, 9).Draw(t, "zeroOdds") == 0 {
		return time.Time{}
	}
	ref := h.base
	if last, ok := h.m.newest(tn); ok && !last.IsZero() {
		ref = last
	}
	at := ref.Add(rapid.SampledFrom([]time.Duration{0, 1, -1, time.Millisecond, -time.Millisecond, time.Minute, -time.Minute, 2 * time.Millisecond}).Draw(t, "offset"))
	if rapid.Bool().Draw(t, "zoned") {
		at = at.In(time.FixedZone("UTC-3", -3*3600))
	}
	return at
}

func (h *timelineHarness) observe(t *rapid.T) {
	tn := rapid.SampledFrom(timelineTNs).Draw(t, "tn")
	at := h.drawAt(t, tn)
	before, had := h.m.newest(tn)
	h.tl.Observe(tn, at)
	switch {
	case at.IsZero():
		h.cov.hit("observe:zero")
		return // a zero time carries no information and is never recorded
	case had && at.Sub(before) <= 0:
		h.cov.hit("observe:older")
	default:
		h.cov.hit("observe:raise")
	}
	h.m.known[tn] = append(h.m.known[tn], at)
}

func (h *timelineHarness) stamp(t *rapid.T) {
	tn := rapid.SampledFrom(timelineTNs).Draw(t, "tn")
	want := h.drawAt(t, tn)
	before, had := h.m.newest(tn)
	got := h.tl.Stamp(tn, want)
	expect := want
	if had && want.Sub(before) <= 0 {
		expect = before.Add(scanStep) // the first instant after the line, one scan step on
		h.cov.hit("stamp:lifted")
	} else {
		h.cov.hit("stamp:as-asked")
	}
	if !got.Equal(expect) {
		t.Fatalf("Stamp(%q, %s) = %s with line %s (known %v), want %s", tn, want, got, before, had, expect)
	}
	if expect.Equal(want) && got.Location() != want.Location() {
		t.Fatalf("Stamp(%q, %s) = %s: a time sent as asked keeps its zone", tn, want, got)
	}
	for _, k := range h.m.known[tn] {
		if got.Sub(k) <= 0 {
			t.Fatalf("Stamp(%q) = %s is not after the known %s", tn, got, k)
		}
	}
	h.m.known[tn] = append(h.m.known[tn], got)
}

func (h *timelineHarness) last(t *rapid.T) {
	tn := rapid.SampledFrom(timelineTNs).Draw(t, "tn")
	want, _ := h.m.newest(tn)
	if got := h.tl.Last(tn); !got.Equal(want) {
		t.Fatalf("Last(%q) = %s, want %s", tn, got, want)
	}
}

// check: the line of every number is the newest instant known for it, and an unknown number has none.
func (h *timelineHarness) check(t *rapid.T) {
	for _, tn := range append(timelineTNs, "never-seen") {
		want, _ := h.m.newest(tn)
		if got := h.tl.Last(tn); !got.Equal(want) {
			t.Fatalf("Last(%q) = %s, want the newest known %s", tn, got, want)
		}
	}
}

func (h *timelineHarness) state() string {
	most := 0
	for _, ts := range h.m.known {
		most = max(most, len(ts))
	}
	switch most {
	case 0:
		return "empty"
	case 1:
		return "one"
	default:
		return "many"
	}
}

func runTimelineModel(t *testing.T, cov *modelCoverage) {
	rapid.Check(t, func(t *rapid.T) {
		h := &timelineHarness{tl: NewTimeline(), m: timelineModel{known: map[string][]time.Time{}}, base: time.Date(2026, 12, 19, 10, 0, 0, 123456789, time.UTC), cov: cov}
		cov.repeat(t, map[string]func(*rapid.T){"observe": h.observe, "stamp": h.stamp, "last": h.last}, h.check, h.state)
	})
}

// TestTimelineModelProp: any interleaving of Observe (service-stamped times: older, equal, newer, zero,
// in another zone) and Stamp (actor-sent times) over a few tracking numbers. Stamp returns the asked time
// when it is after everything known for the number, else the line plus one scan step, and never a time at
// or before any time known for that number; Observe only raises the line and ignores the zero time; Last
// is the newest known instant; numbers never mix.
func TestTimelineModelProp(t *testing.T) { runTimelineModel(t, nil) }

// TestTimelineModelPropCoverage: every action and every outcome (lifted, as asked, raise, older, zero).
func TestTimelineModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	runTimelineModel(t, cov)
	cov.require(t, []string{"one", "many"}, "observe:zero", "observe:older", "observe:raise", "stamp:lifted", "stamp:as-asked")
}

// clockHarness drives the ManualClock: the model is just "now".
type clockHarness struct {
	c   *ManualClock
	now time.Time
	cov *modelCoverage
}

func (h *clockHarness) drawD(t *rapid.T) time.Duration {
	return rapid.SampledFrom([]time.Duration{0, 1, time.Millisecond, time.Second, 90 * time.Minute, -time.Second}).Draw(t, "d")
}

func (h *clockHarness) advance(t *rapid.T) {
	d := h.drawD(t)
	h.c.Advance(d)
	h.now = h.now.Add(d)
	h.cov.hit("advance")
}

func (h *clockHarness) sleep(t *rapid.T) {
	d := h.drawD(t)
	ctx, cancel := context.WithCancel(context.Background())
	done := rapid.IntRange(0, 3).Draw(t, "cancelOdds") == 0
	if done {
		cancel()
	}
	defer cancel()
	err := h.c.Sleep(ctx, d)
	if done { // a done context returns its error and moves nothing
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Sleep on a done context = %v, want context.Canceled", err)
		}
		h.cov.hit("sleep:cancelled")
		return
	}
	if err != nil {
		t.Fatalf("Sleep(%s) = %v", d, err)
	}
	h.now = h.now.Add(d)
	h.cov.hit("sleep:ok")
}

func (h *clockHarness) check(t *rapid.T) {
	if got := h.c.Now(); !got.Equal(h.now) {
		t.Fatalf("Now() = %s, want %s", got, h.now)
	}
}

func runClockModel(t *testing.T, cov *modelCoverage) {
	rapid.Check(t, func(t *rapid.T) {
		start := time.Date(2026, 12, 19, 23, 59, 0, 0, time.FixedZone("UTC-3", -3*3600))
		h := &clockHarness{c: NewManualClock(start), now: start, cov: cov}
		cov.repeat(t, map[string]func(*rapid.T){"advance": h.advance, "sleep": h.sleep}, h.check, func() string { return "running" })
	})
}

// TestManualClockModelProp: Now is the start plus every Advance and every Sleep on a live context; a
// Sleep on a done context returns context.Canceled and does not move the clock.
func TestManualClockModelProp(t *testing.T) { runClockModel(t, nil) }

// TestManualClockModelPropCoverage: both actions and both Sleep outcomes are generated.
func TestManualClockModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	runClockModel(t, cov)
	cov.require(t, nil, "advance", "sleep:ok", "sleep:cancelled")
}
