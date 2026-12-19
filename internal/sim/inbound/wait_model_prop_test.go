package inbound

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/warehouse-e2e/internal/sim"
	"github.com/claudioed/warehouse-e2e/internal/sim/outbound"
	"github.com/claudioed/warehouse-e2e/internal/sim/transport"
)

// inboundAnswer is one scripted answer of the service a restock call keeps asking.
type inboundAnswer struct {
	cost   time.Duration // clock time the call takes
	status int
	slug   string // problem slug of the body ("" = a body that is no problem document)
	cancel bool   // the run's context is cancelled during this call
}

var inboundLags = []outbound.Transient{{Status: http.StatusNotFound, Slug: "asn-not-found"}, {Status: http.StatusUnprocessableEntity, Slug: "unknown-appointment"}}

// inboundBody renders the problem document a fleet service answers (`type` URI, last segment = slug).
func inboundBody(a inboundAnswer) []byte {
	if a.slug == "" {
		return []byte("not a problem document")
	}
	return []byte(`{"type":"https://errors.inbound-receiving.warehouse-systems.dev/` + a.slug + `","title":"t"}`)
}

// drawInboundWaits draws the crew's Waits: zero/negative fields fall back to the suite's 30 s / 500 ms,
// positive timeouts sit on and 1ns around a multiple of the interval.
func drawInboundWaits(t *rapid.T) (asked, effective Waits) {
	asked.Interval = rapid.SampledFrom([]time.Duration{0, -1, time.Millisecond, 2 * time.Second}).Draw(t, "interval")
	effective.Interval = asked.Interval
	if effective.Interval <= 0 {
		effective.Interval = 500 * time.Millisecond
	}
	k := rapid.SampledFrom([]int{0, 1, 2, 3, 5, 8}).Draw(t, "multiple")
	asked.Timeout = time.Duration(k)*effective.Interval + rapid.SampledFrom([]time.Duration{-1, 0, 0, 1}).Draw(t, "delta")
	if rapid.IntRange(0, 5).Draw(t, "defaultTimeoutOdds") == 0 {
		asked.Timeout = rapid.SampledFrom([]time.Duration{0, -time.Second}).Draw(t, "noTimeout")
	}
	effective.Timeout = asked.Timeout
	if effective.Timeout <= 0 {
		effective.Timeout = 30 * time.Second
	}
	return asked, effective
}

func drawInboundAnswers(t *rapid.T) []inboundAnswer {
	var out []inboundAnswer
	patient := rapid.IntRange(0, 3).Draw(t, "patientOdds") == 0 // lag answers only: the deadline decides
	for i := range rapid.IntRange(1, 8).Draw(t, "answers") {
		lags := []inboundAnswer{{status: 404, slug: "asn-not-found"}, {status: 422, slug: "unknown-appointment"}}
		oks := []inboundAnswer{{status: 200}, {status: 201}, {status: 204}}
		others := []inboundAnswer{
			{status: 422, slug: "asn-not-found"}, {status: 404, slug: "unknown-appointment"}, // right slug, wrong status
			{status: 404, slug: "receipt-not-found"}, {status: 409, slug: "concurrent-modification"},
			{status: 404}, {status: 0}, {status: 500, slug: "internal"},
		}
		pool := rapid.SampledFrom([][]inboundAnswer{lags, lags, lags, oks, oks, others}).Draw(t, "kind")
		a := rapid.SampledFrom(pool).Draw(t, "answer")
		if patient {
			a = inboundAnswer{status: 404, slug: "asn-not-found"}
		}
		if i > 0 && rapid.IntRange(0, 9).Draw(t, "cancelOdds") == 0 {
			a.cancel = true
		}
		if rapid.IntRange(0, 3).Draw(t, "slowOdds") == 0 {
			a.cost = rapid.SampledFrom([]time.Duration{1, 250 * time.Millisecond, time.Second}).Draw(t, "cost")
		}
		out = append(out, a)
	}
	return out
}

func inboundIsLag(a inboundAnswer) bool {
	for _, l := range inboundLags {
		if l.Status == a.status && l.Slug == a.slug {
			return true
		}
	}
	return false
}

type inboundPrediction struct {
	calls   int
	elapsed time.Duration
	outcome string // ok, refused, timeout, cancelled
	last    inboundAnswer
}

// inboundPredict is the documented contract of callTransient over await: a 2xx ends the wait, an answer
// that is exactly (status AND slug) one of the lags is asked again one interval later while the time
// since the start plus the interval stays within the timeout, anything else (another slug, the same slug
// with another status, a body that is no problem, a transport error) is refused at once. Answers past the
// script keep lagging.
func inboundPredict(w Waits, script []inboundAnswer) inboundPrediction {
	var p inboundPrediction
	for i := 0; ; i++ {
		a := inboundAnswer{status: 404, slug: "asn-not-found"}
		if i < len(script) {
			a = script[i]
		}
		p.calls++
		p.elapsed += a.cost
		p.last = a
		switch {
		case a.status >= 200 && a.status < 300:
			p.outcome = "ok"
			return p
		case !inboundIsLag(a):
			p.outcome = "refused"
			return p
		case p.elapsed+w.Interval > w.Timeout:
			p.outcome = "timeout"
			return p
		case a.cancel:
			p.outcome = "cancelled"
			return p
		}
		p.elapsed += w.Interval
	}
}

func runInboundCallModel(t *testing.T, cov *modelCoverage) {
	rapid.Check(t, func(t *rapid.T) {
		asked, w := drawInboundWaits(t)
		script := drawInboundAnswers(t)
		want := inboundPredict(w, script)
		start := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
		clock := transport.NewManualClock(start)
		c := &Crew{Wait: asked, Clock: clock}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		calls := 0
		got, err := c.callTransient(ctx, "register ASN X", inboundLags, func() sim.Resp {
			a := inboundAnswer{status: 404, slug: "asn-not-found"}
			if calls < len(script) {
				a = script[calls]
			}
			calls++
			if calls > want.calls+5 {
				t.Fatalf("still calling after %d calls, the model stops at %d", calls, want.calls)
			}
			clock.Advance(a.cost)
			if a.cancel {
				cancel()
			}
			return sim.Resp{Status: a.status, Body: inboundBody(a)}
		})
		if calls != want.calls {
			t.Fatalf("%d calls, want %d (waits %+v -> %+v, err %v)", calls, want.calls, asked, w, err)
		}
		if el := clock.Now().Sub(start); el != want.elapsed {
			t.Fatalf("the call took %s of clock time, want %s", el, want.elapsed)
		}
		if got.Status != want.last.status || string(got.Body) != string(inboundBody(want.last)) {
			t.Fatalf("callTransient answered %d %s, want the last answer %d %s", got.Status, got.Body, want.last.status, inboundBody(want.last))
		}
		inboundCheckOutcome(t, err, want, w)
		cov.hit(want.outcome)
		if asked.Timeout <= 0 && want.outcome == "timeout" {
			cov.hit("timeout:default-30s")
		}
		if want.outcome == "ok" && want.calls > 1 {
			cov.hit("ok:after-lag")
		}
		if want.outcome == "refused" && want.last.slug != "" && (want.last.slug == "asn-not-found" || want.last.slug == "unknown-appointment") {
			cov.hit("refused:lag-slug-wrong-status")
		}
	})
}

func inboundCheckOutcome(t *rapid.T, err error, want inboundPrediction, w Waits) {
	lag := fmt.Sprintf("%d %s", want.last.status, want.last.slug)
	switch want.outcome {
	case "ok":
		if err != nil {
			t.Fatalf("callTransient = %v, want nil", err)
		}
	case "refused":
		if err == nil || IsTimeout(err) || errors.Is(err, context.Canceled) {
			t.Fatalf("callTransient = %v, want the refusal of %d %q at once", err, want.last.status, want.last.slug)
		}
		if want.last.status != 0 && !strings.Contains(err.Error(), fmt.Sprintf("-> %d %s", want.last.status, want.last.slug)) {
			t.Fatalf("refusal %q must name the status and slug %d %q", err, want.last.status, want.last.slug)
		}
		if want.last.status == 0 && !strings.Contains(err.Error(), "transport error") {
			t.Fatalf("refusal %q must say transport error", err)
		}
	case "timeout":
		if !IsTimeout(err) || !strings.HasPrefix(err.Error(), "register ASN X: ") ||
			!strings.Contains(err.Error(), "after "+w.Timeout.String()+": "+lag) {
			t.Fatalf("callTransient = %v, want a timeout after %s naming the last lag %q", err, w.Timeout, lag)
		}
	case "cancelled":
		if !errors.Is(err, context.Canceled) || IsTimeout(err) || !strings.Contains(err.Error(), "(last: "+lag+")") {
			t.Fatalf("callTransient = %v, want context.Canceled naming the last lag %q", err, lag)
		}
	}
}

// TestInboundCallTransientModelProp: the restock crew's lag retry over scripted answers (the two lag
// refusals, their slugs with the other status, other slugs, bodies that are no problem document,
// transport errors, 2xx, slow calls, a context cancelled mid-wait, default and explicit Waits with
// timeouts on and 1ns around a multiple of the interval). The number of calls, the clock time spent, the
// answer returned (always the last one) and the outcome (nil, an immediate refusal naming status and
// slug, a timeout naming the last lag, or a wrapped context.Canceled) match the contract.
func TestInboundCallTransientModelProp(t *testing.T) { runInboundCallModel(t, nil) }

// TestInboundCallTransientModelPropCoverage: every outcome, including the 30 s default timeout, a 2xx
// after lagging and a lag slug refused because its status is not the lag's.
func TestInboundCallTransientModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	runInboundCallModel(t, cov)
	cov.require(t, nil, "ok", "ok:after-lag", "refused", "refused:lag-slug-wrong-status", "timeout", "timeout:default-30s", "cancelled")
}
