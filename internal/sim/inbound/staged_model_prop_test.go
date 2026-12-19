package inbound

import (
	"context"
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/warehouse-e2e/internal/sim/transport"
)

// stagedTap is a tap as sim.EventTap behaves: Track appends a ref (no de-duplication), a message is
// indexed under every tracked ref its payload contains as a substring, once per Track of that ref.
type stagedTap struct {
	tracks map[string]int            // Track calls per ref
	seen   map[string]map[string]int // ref -> type -> count
}

func (t *stagedTap) Track(ref string) { t.tracks[ref]++ }

func (t *stagedTap) Seen(ref, typ string) int { return t.seen[ref][typ] }

func (t *stagedTap) publish(typ, payload string) {
	for ref, n := range t.tracks {
		if strings.Contains(payload, ref) {
			if t.seen[ref] == nil {
				t.seen[ref] = map[string]int{}
			}
			t.seen[ref][typ] += n
		}
	}
}

// SKUs where one is a prefix of another: a bare substring match would count SKU-1's events for SKU-10.
var stagedSKUs = []string{"SKU-1", "SKU-10", "SKU-2"}

type stagedHarness struct {
	c       *Crew
	tap     *stagedTap
	clock   *transport.ManualClock
	tracked map[string]bool // model: SKUs registered on the tap
	events  map[string]int  // model: StockReceived events per SKU published after it was tracked
	base    map[string]int  // the baseline of the last trackStaged
	lines   []Line          // the lines of the last trackStaged
	cov     *modelCoverage
	noTap   bool
}

func (h *stagedHarness) drawLines(t *rapid.T) []Line {
	var ls []Line
	for _, sku := range rapid.SliceOfN(rapid.SampledFrom(stagedSKUs), 1, 4).Draw(t, "skus") {
		ls = append(ls, Line{SKU: sku, Qty: 1})
	}
	return ls
}

func (h *stagedHarness) track(t *rapid.T) {
	lines := h.drawLines(t)
	base := h.c.trackStaged(lines)
	if h.noTap {
		if base != nil {
			t.Fatalf("trackStaged without a tap = %v, want nil", base)
		}
		h.cov.hit("track:no-tap")
		return
	}
	for _, l := range lines {
		if h.tracked[l.SKU] {
			h.cov.hit("track:again")
		}
		h.tracked[l.SKU] = true
	}
	for _, l := range lines {
		if base[l.SKU] != h.events[l.SKU] {
			t.Fatalf("baseline of %s = %d, want the %d StockReceived seen since it was tracked", l.SKU, base[l.SKU], h.events[l.SKU])
		}
	}
	if len(base) != len(distinctSKUs(lines)) {
		t.Fatalf("baseline %v has other SKUs than %v", base, lines)
	}
	h.base, h.lines = base, lines
	h.cov.hit("track:ok")
}

// publish: inventory-storage stages a unit of one SKU (StockReceived) or inbound-receiving counts it
// (ReceiptLineReceived, which must not count), with the SKU as a JSON string in the payload.
func (h *stagedHarness) publish(t *rapid.T) {
	sku := rapid.SampledFrom(stagedSKUs).Draw(t, "sku")
	typ := rapid.SampledFrom([]string{typeStockReceived, typeStockReceived, "ReceiptLineReceived"}).Draw(t, "type")
	h.tap.publish(typ, `{"sku":"`+sku+`","quantity":1}`)
	if typ == typeStockReceived && h.tracked[sku] {
		h.events[sku]++
	}
}

func (h *stagedHarness) await(t *rapid.T) {
	if h.lines == nil && !h.noTap {
		return // nothing tracked yet: the crew always tracks before it waits
	}
	start := h.clock.Now()
	err := h.c.awaitStaged(context.Background(), h.base, h.lines)
	var missing []string
	for _, l := range h.lines {
		if h.events[l.SKU] <= h.base[l.SKU] {
			missing = append(missing, l.SKU)
		}
	}
	switch {
	case h.noTap:
		if err != nil {
			t.Fatalf("awaitStaged without a tap = %v, want a no-op", err)
		}
	case len(missing) == 0:
		if err != nil || !h.clock.Now().Equal(start) {
			t.Fatalf("every line staged (%v over %v) but awaitStaged = %v after %s", h.events, h.base, err, h.clock.Now().Sub(start))
		}
		h.cov.hit("await:staged")
	default:
		if !IsTimeout(err) || !strings.Contains(err.Error(), "no StockReceived seen for "+strings.Join(missing, ", ")+" since") {
			t.Fatalf("lines %v not all staged (events %v, base %v): awaitStaged = %v, want a timeout naming %v", h.lines, h.events, h.base, err, missing)
		}
		h.cov.hit("await:missing")
	}
}

// check: a ref is tracked on the tap at most once (a second Track would count every event twice), and
// exactly the SKUs the crew tracked are, each under its quoted ref.
func (h *stagedHarness) check(t *rapid.T) {
	for ref, n := range h.tap.tracks {
		sku := strings.Trim(ref, `"`)
		if n != 1 || ref != `"`+sku+`"` || !h.tracked[sku] {
			t.Fatalf("ref %s tracked %d times (tracked SKUs %v)", ref, n, h.tracked)
		}
	}
	if !h.noTap && len(h.tap.tracks) != len(h.tracked) {
		t.Fatalf("%d refs tracked on the tap, the crew tracked %d SKUs", len(h.tap.tracks), len(h.tracked))
	}
}

func distinctSKUs(ls []Line) map[string]bool {
	out := map[string]bool{}
	for _, l := range ls {
		out[l.SKU] = true
	}
	return out
}

func runStagedModel(t *testing.T, cov *modelCoverage) {
	rapid.Check(t, func(t *rapid.T) {
		clock := transport.NewManualClock(time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC))
		tap := &stagedTap{tracks: map[string]int{}, seen: map[string]map[string]int{}}
		h := &stagedHarness{tap: tap, clock: clock, tracked: map[string]bool{}, events: map[string]int{}, cov: cov,
			noTap: rapid.IntRange(0, 5).Draw(t, "noTapOdds") == 0}
		h.c = &Crew{Clock: clock, Wait: Waits{Timeout: 3 * time.Second, Interval: time.Second}}
		if !h.noTap {
			h.c.Staged = tap
		}
		cov.repeat(t, map[string]func(*rapid.T){"track": h.track, "publish": h.publish, "await": h.await}, h.check, func() string {
			if h.noTap {
				return "no-tap"
			}
			return "tap"
		})
	})
}

// TestStagedHandoverModelProp: the receiver's view of inventory-storage staging received units, over a
// tap that behaves as sim.EventTap (substring match, Track not de-duplicated). trackStaged tracks each SKU
// once however often it is called, as the QUOTED SKU (SKU-1 never counts SKU-10's events), and returns the
// StockReceived count seen so far; awaitStaged ends at once when every line has one more StockReceived than
// its baseline (ReceiptLineReceived does not count), else times out naming the SKUs still missing, in line
// order; without a tap both are no-ops.
func TestStagedHandoverModelProp(t *testing.T) { runStagedModel(t, nil) }

// TestStagedHandoverModelPropCoverage: every action and outcome, re-tracking included.
func TestStagedHandoverModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	runStagedModel(t, cov)
	cov.require(t, []string{"tap", "no-tap"}, "track:ok", "track:again", "track:no-tap", "await:staged", "await:missing")
}
