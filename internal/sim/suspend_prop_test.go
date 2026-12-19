package sim

import (
	"reflect"
	"testing"
	"time"

	"pgregory.net/rapid"
)

// TestSuspendWatchCoversProp: Covers(t, grace) is true exactly when t lies in some recorded window
// [From, To+grace], both ends included (checked against a linear scan that compares instants by their
// nanosecond distance, not with the Before/After calls the code uses); Snapshot returns the windows in
// the order they were recorded, as a copy.
func TestSuspendWatchCoversProp(t *testing.T) {
	base := time.Date(2026, 12, 19, 8, 0, 0, 0, time.UTC)
	rapid.Check(t, func(t *rapid.T) {
		w := &SuspendWatch{}
		var want []Suspension
		for range rapid.IntRange(0, 4).Draw(t, "windows") {
			from := base.Add(time.Duration(rapid.Int64Range(0, 100).Draw(t, "from")) * time.Second)
			to := from.Add(time.Duration(rapid.Int64Range(0, 60).Draw(t, "len")) * time.Second)
			w.windows = append(w.windows, Suspension{From: from, To: to})
			want = append(want, Suspension{From: from, To: to})
		}
		grace := time.Duration(rapid.Int64Range(0, 10).Draw(t, "grace")) * time.Second
		at := base.Add(time.Duration(rapid.Int64Range(-5, 175).Draw(t, "at")) * time.Second)
		if len(want) > 0 && rapid.Bool().Draw(t, "onEdge") { // the window ends, exactly and 1ns either side
			s := rapid.SampledFrom(want).Draw(t, "edgeOf")
			at = rapid.SampledFrom([]time.Time{s.From, s.From.Add(-1), s.To.Add(grace), s.To.Add(grace + 1)}).Draw(t, "edge")
		}
		in := false
		for _, s := range want {
			if at.Sub(s.From) >= 0 && s.To.Add(grace).Sub(at) >= 0 {
				in = true
			}
		}
		if got := w.Covers(at, grace); got != in {
			t.Fatalf("Covers(%s, %s) = %v over %v, want %v", at.Sub(base), grace, got, want, in)
		}
		snap := w.Snapshot()
		if len(snap) != len(want) || (len(want) > 0 && !reflect.DeepEqual(snap, want)) {
			t.Fatalf("Snapshot() = %v, want %v", snap, want)
		}
		if len(snap) > 0 {
			snap[0].From = time.Time{}
			if w.Snapshot()[0].From.IsZero() {
				t.Fatal("Snapshot() shares its slice with the watch")
			}
		}
	})
}
