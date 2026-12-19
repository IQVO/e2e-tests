package floor

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"
)

// floorLook is one scripted answer of the check a floor wait runs: the clock time the look takes, and
// its verdict ("wait", "again" = progress, "done", "fatal", "cancel" = the run's context is cancelled
// during the look, which then waits).
type floorLook struct {
	cost time.Duration
	kind string
	why  string
	n    int // "again" only: this many consecutive progress looks
}

var errFloorFatal = errors.New("fatal: the service refused")

func drawFloorScript(t *rapid.T) (Waits, []floorLook) {
	interval := rapid.SampledFrom([]time.Duration{time.Nanosecond, time.Millisecond, 2 * time.Second}).Draw(t, "interval")
	k := rapid.SampledFrom([]int{-1, 0, 1, 2, 3, 4, 6, 8}).Draw(t, "multiple")
	w := Waits{Interval: interval, Timeout: time.Duration(k)*interval + rapid.SampledFrom([]time.Duration{-1, 0, 0, 1}).Draw(t, "delta")}
	var script []floorLook
	patient := rapid.IntRange(0, 3).Draw(t, "patientOdds") == 0 // waits and progress only: the deadline decides
	for i := range rapid.IntRange(1, 8).Draw(t, "looks") {
		l := floorLook{why: fmt.Sprintf("look %d", i), kind: "wait", n: 1}
		kinds := []string{"wait", "again", "again", "done", "done", "fatal", "cancel"}
		if i == 0 { // a first look that finds nothing is the common case of a wait
			kinds = []string{"wait", "wait", "wait", "again", "done", "fatal", "cancel"}
		}
		if patient {
			kinds = []string{"wait", "wait", "again"}
		}
		l.kind = rapid.SampledFrom(kinds).Draw(t, "kind")
		if l.kind == "again" && rapid.IntRange(0, 2).Draw(t, "burstOdds") == 0 {
			// a long run of progress, on and around the bound of consecutive progress looks
			l.n = rapid.SampledFrom([]int{maxAgain - 1, maxAgain, maxAgain + 1, maxAgain + 1}).Draw(t, "burst")
		}
		if rapid.IntRange(0, 3).Draw(t, "slowOdds") == 0 {
			l.cost = rapid.SampledFrom([]time.Duration{1, interval / 2, interval, 3 * interval}).Draw(t, "cost")
		}
		script = append(script, l)
	}
	return w, script
}

// floorPrediction is what the documented contract of await says happens.
type floorPrediction struct {
	looks   int
	elapsed time.Duration // clock time from the start to the end of the wait
	outcome string        // done, fatal, cancelled, timeout, endless-progress
	last    string        // what the last waiting look said
}

// floorPredict plays the contract on the model's own clock. The timeout bounds waiting WITHOUT
// progress: idle is the clock time since the start or the last progress look; a waiting look at idle
// time i is followed by another one interval later only while i + interval <= timeout, else the wait
// times out naming the last reason. A progress look is followed at once by another, and more than
// maxAgain of them in a row give up. Looks past the script keep waiting.
func floorPredict(w Waits, script []floorLook) floorPrediction {
	var p floorPrediction
	var idle time.Duration
	run := 0 // consecutive progress looks
	for i := 0; ; i++ {
		l := floorLook{kind: "wait", why: "script over", n: 1}
		if i < len(script) {
			l = script[i]
		}
		for range l.n {
			p.looks++
			p.elapsed += l.cost
			idle += l.cost
			switch l.kind {
			case "done", "fatal":
				p.outcome = l.kind
				return p
			case "again":
				run++
				if run > maxAgain {
					p.outcome = "endless-progress"
					return p
				}
				idle = 0
				continue
			}
			run = 0
			p.last = l.why
			if idle+w.Interval > w.Timeout {
				p.outcome = "timeout"
				return p
			}
			if l.kind == "cancel" {
				p.outcome = "cancelled"
				return p
			}
			p.elapsed += w.Interval
			idle += w.Interval
		}
	}
}

func runFloorAwaitModel(t *testing.T, cov *modelCoverage) {
	rapid.Check(t, func(t *rapid.T) {
		w, script := drawFloorScript(t)
		want := floorPredict(w, script)
		start := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
		clock := newManualClock(start)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		looks, idx, left := 0, 0, 0
		err := await(ctx, clock, w, "order X: the thing", func(got context.Context) (verdict, string, error) {
			if got != ctx {
				t.Fatal("the check must run on the caller's context")
			}
			if left == 0 {
				left = 1
				if idx < len(script) {
					left = script[idx].n
				}
				idx++
			}
			l := floorLook{kind: "wait", why: "script over"}
			if idx-1 < len(script) {
				l = script[idx-1]
			}
			left--
			looks++
			if looks > want.looks+5 {
				t.Fatalf("still looking after %d looks, the model stops at %d", looks, want.looks)
			}
			clock.Advance(l.cost)
			switch l.kind {
			case "done":
				return vDone, "", nil
			case "fatal":
				return vWait, "ignored", errFloorFatal
			case "again":
				return vAgain, "progress is no reason", nil
			case "cancel":
				cancel()
			}
			return vWait, l.why, nil
		})
		if looks != want.looks {
			t.Fatalf("%d looks, want %d (waits %+v, err %v)", looks, want.looks, w, err)
		}
		if got := clock.Now().Sub(start); got != want.elapsed {
			t.Fatalf("the wait took %s of clock time, want %s", got, want.elapsed)
		}
		floorCheckOutcome(t, err, want, w)
		cov.hit(want.outcome)
		if want.outcome == "timeout" && want.elapsed > w.Timeout {
			cov.hit("timeout:after-progress") // only progress can stretch a wait past its timeout
		}
		if want.outcome == "done" && want.looks > 1 {
			cov.hit("done:after-waiting")
		}
	})
}

func floorCheckOutcome(t *rapid.T, err error, want floorPrediction, w Waits) {
	switch want.outcome {
	case "done":
		if err != nil {
			t.Fatalf("await = %v, want nil", err)
		}
	case "fatal":
		if !errors.Is(err, errFloorFatal) || IsTimeout(err) {
			t.Fatalf("await = %v, want the check's fatal error", err)
		}
	case "cancelled":
		if !errors.Is(err, context.Canceled) || IsTimeout(err) || !strings.Contains(err.Error(), "(last seen: "+want.last+")") {
			t.Fatalf("await = %v, want context.Canceled naming the last observation %q", err, want.last)
		}
	case "timeout":
		if !IsTimeout(err) || !strings.HasPrefix(err.Error(), "order X: the thing: ") ||
			!strings.Contains(err.Error(), "after "+w.Timeout.String()+" (last seen: "+want.last+")") {
			t.Fatalf("await = %v, want a timeout naming what, the timeout %s and the last observation %q", err, w.Timeout, want.last)
		}
	case "endless-progress":
		if !IsTimeout(err) || !strings.Contains(err.Error(), fmt.Sprint(maxAgain)) {
			t.Fatalf("await = %v, want the give-up after %d progress looks", err, maxAgain)
		}
	}
}

// TestFloorAwaitModelProp: the floor's bounded wait over scripted looks: slow looks, timeouts on and 1ns
// around a multiple of the interval, negative timeouts, progress looks (which restart the timeout and do
// not sleep) including runs of maxAgain-1, maxAgain and maxAgain+1, fatal answers and a context cancelled
// mid-wait. The number of looks, the clock time spent and the outcome (nil, the fatal error, a wrapped
// context.Canceled naming the last reason, a timeout naming what/the timeout/the last reason, or the
// give-up after maxAgain progress looks) match the contract played on the model's clock.
func TestFloorAwaitModelProp(t *testing.T) { runFloorAwaitModel(t, nil) }

// TestFloorAwaitModelPropCoverage: every outcome is generated, including a timeout that progress pushed
// past the timeout and the give-up after endless progress.
func TestFloorAwaitModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	runFloorAwaitModel(t, cov)
	cov.require(t, nil, "done", "done:after-waiting", "fatal", "cancelled", "timeout", "timeout:after-progress", "endless-progress")
}
