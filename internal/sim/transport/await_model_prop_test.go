package transport

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"
)

// awaitLook is one scripted answer of the check a poller runs: how much clock time the look itself takes
// (a slow service), and what it found.
type awaitLook struct {
	cost time.Duration
	kind string // "wait", "done", "fatal", "cancel" (the run's context is cancelled during the look)
	seen string
}

var errAwaitFatal = errors.New("fatal: the service refused")

// drawAwaitScript draws an interval, a timeout on and around a multiple of it, and a script of looks.
func drawAwaitScript(t *rapid.T) (timeout, interval time.Duration, script []awaitLook) {
	interval = rapid.SampledFrom([]time.Duration{time.Nanosecond, time.Millisecond, 2 * time.Second}).Draw(t, "interval")
	k := rapid.SampledFrom([]int{-1, 0, 1, 2, 3, 4, 5, 6, 8}).Draw(t, "multiple")
	timeout = time.Duration(k)*interval + rapid.SampledFrom([]time.Duration{-1, 0, 0, 1}).Draw(t, "delta")
	n := rapid.IntRange(1, 10).Draw(t, "looks")
	patient := rapid.IntRange(0, 2).Draw(t, "patientOdds") == 0 // only waits: the deadline decides, to the ns
	for i := range n {
		l := awaitLook{seen: fmt.Sprintf("look %d", i), kind: "wait"}
		if !patient {
			kinds := []string{"wait", "wait", "wait", "done", "done", "fatal", "cancel"}
			if i == 0 { // a first look that finds nothing is the common case of a wait
				kinds = []string{"wait", "wait", "wait", "wait", "done", "fatal", "cancel"}
			}
			l.kind = rapid.SampledFrom(kinds).Draw(t, "kind")
		}
		if rapid.IntRange(0, 4).Draw(t, "slowOdds") == 0 {
			l.cost = rapid.SampledFrom([]time.Duration{1, interval / 2, interval}).Draw(t, "cost")
		}
		script = append(script, l)
	}
	return timeout, interval, script
}

// awaitPredict is the documented contract of await, played on the model's own clock: a look that is not
// done at elapsed time e (since the start) is followed by another one interval later only while
// e + interval <= timeout; otherwise the wait times out naming what the last look saw. A fatal look ends
// it at once with that error; a context cancelled during a look ends it at the next sleep. Looks past the
// end of the script keep waiting.
func awaitPredict(timeout, interval time.Duration, script []awaitLook) (looks int, elapsed time.Duration, outcome, last string) {
	for i := 0; ; i++ {
		l := awaitLook{kind: "wait", seen: "script over"}
		if i < len(script) {
			l = script[i]
		}
		elapsed += l.cost
		switch l.kind {
		case "done":
			return i + 1, elapsed, "done", last
		case "fatal":
			return i + 1, elapsed, "fatal", last
		}
		last = l.seen
		if elapsed+interval > timeout {
			return i + 1, elapsed, "timeout", last
		}
		if l.kind == "cancel" {
			return i + 1, elapsed, "cancelled", last
		}
		elapsed += interval
	}
}

func runAwaitModel(t *testing.T, cov *modelCoverage) {
	rapid.Check(t, func(t *rapid.T) {
		timeout, interval, script := drawAwaitScript(t)
		wantLooks, wantElapsed, want, wantLast := awaitPredict(timeout, interval, script)
		start := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
		clock := NewManualClock(start)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		looks := 0
		err := await(ctx, clock, timeout, interval, func(got context.Context) (bool, string, error) {
			if got != ctx {
				t.Fatal("the check must run on the caller's context")
			}
			l := awaitLook{kind: "wait", seen: "script over"}
			if looks < len(script) {
				l = script[looks]
			}
			looks++
			if looks > wantLooks+5 {
				t.Fatalf("still looking after %d looks, the model stops at %d", looks, wantLooks)
			}
			clock.Advance(l.cost)
			switch l.kind {
			case "done":
				return true, "", nil
			case "fatal":
				return false, "ignored", errAwaitFatal
			case "cancel":
				cancel()
			}
			return false, l.seen, nil
		})
		if looks != wantLooks {
			t.Fatalf("%d looks, want %d (timeout %s, interval %s, err %v)", looks, wantLooks, timeout, interval, err)
		}
		if got := clock.Now().Sub(start); got != wantElapsed {
			t.Fatalf("the wait took %s of clock time, want %s", got, wantElapsed)
		}
		awaitCheckOutcome(t, err, want, wantLast, timeout)
		cov.hit(want)
		if want == "timeout" && wantLooks == 1 {
			cov.hit("timeout:first-look")
		}
		if want == "timeout" && wantLooks > 1 && wantElapsed+interval == timeout+1 {
			cov.hit("timeout:by-1ns")
		}
		if want == "done" && wantLooks > 1 {
			cov.hit("done:after-waiting")
		}
	})
}

func awaitCheckOutcome(t *rapid.T, err error, want, last string, timeout time.Duration) {
	switch want {
	case "done":
		if err != nil {
			t.Fatalf("await = %v, want nil", err)
		}
	case "fatal":
		if !errors.Is(err, errAwaitFatal) || IsTimeout(err) {
			t.Fatalf("await = %v, want the check's fatal error as is", err)
		}
	case "cancelled":
		if !errors.Is(err, context.Canceled) || IsTimeout(err) {
			t.Fatalf("await = %v, want context.Canceled", err)
		}
	case "timeout":
		if !IsTimeout(err) {
			t.Fatalf("await = %v, want a timeout", err)
		}
		if msg := err.Error(); !strings.Contains(msg, "(last seen: "+last+")") || !strings.Contains(msg, timeout.String()) {
			t.Fatalf("timeout %q must name the timeout %s and the last observation %q", msg, timeout, last)
		}
	}
}

// TestAwaitModelProp: the bounded poll every transport actor waits with, over scripted looks (slow
// looks, a timeout on, 1ns before and 1ns after a multiple of the interval, a negative timeout, a fatal
// answer, a context cancelled mid-wait). The number of looks, the clock time spent and the outcome
// (done, the fatal error as is, context.Canceled, or a timeout naming the timeout and the last
// observation) match the contract played on the model's clock.
func TestAwaitModelProp(t *testing.T) { runAwaitModel(t, nil) }

// TestAwaitModelPropCoverage: every outcome, including a timeout decided by one nanosecond.
func TestAwaitModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	runAwaitModel(t, cov)
	cov.require(t, nil, "done", "done:after-waiting", "fatal", "cancelled", "timeout", "timeout:first-look", "timeout:by-1ns")
}
