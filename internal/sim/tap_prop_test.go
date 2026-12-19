package sim

import (
	"strings"
	"testing"

	"pgregory.net/rapid"
)

type pbtRecord struct {
	topic, typ, raw string
	trackedBefore   []string // the refs tracked when this message was recorded (brute-force oracle input)
}

// TestEventTapIndexesWhatTheRunProducedProp: after any interleaving of Track and record calls, the tap's
// counters agree with a brute-force recount of the message log: conservation (every message is counted
// once, dead letters apart), the dead-letter split by run id, and Seen(ref, type) equal to the messages
// recorded after Track(ref) that mention ref.
func TestEventTapIndexesWhatTheRunProducedProp(t *testing.T) {
	topics := []string{"warehouse.inventory.events", "warehouse.workforce.events", "warehouse.inventory.events.dlq", "retailnetwork.x.events.dlq"}
	types := []string{"StockReceived", "ShiftPlanCommitted", "?"}
	rapid.Check(t, func(t *rapid.T) {
		runID := rapid.SampledFrom([]string{"", "RDAB12"}).Draw(t, "runID")
		tap := &EventTap{Counts: map[string]map[string]int{}, ByRef: map[string]map[string]int{}, Dlq: map[string]int{}, DlqLegacy: map[string]int{}, RunID: runID}
		refs := []string{"ord-1", "ord-2", "ord-3"}
		var tracked []string
		var log []pbtRecord
		for _, a := range rapid.SliceOfN(rapid.IntRange(0, 11), 0, 60).Draw(t, "actions") {
			if a < 3 { // Track a ref (once: Track does not de-duplicate, see PBT.md)
				if r := refs[a]; !pbtHas(tracked, r) {
					tap.Track(r)
					tracked = append(tracked, r)
				}
				continue
			}
			rec := pbtRecord{
				topic:         topics[a%len(topics)],
				typ:           types[(a/len(topics))%len(types)],
				raw:           rapid.SampledFrom([]string{"{}", "x ord-1 y", "ord-2 and ord-3", "RDAB12", "ord-1 RDAB12"}).Draw(t, "raw"),
				trackedBefore: append([]string(nil), tracked...),
			}
			tap.record(rec.topic, rec.typ, rec.raw)
			log = append(log, rec)
		}
		pbtCheckTap(t, tap, log, runID, types, topics, refs)
	})
}

func pbtCheckTap(t *rapid.T, tap *EventTap, log []pbtRecord, runID string, types, topics, refs []string) {
	wantDlq, wantLegacy := map[string]int{}, map[string]int{}
	plain := 0
	for _, r := range log {
		switch {
		case strings.HasSuffix(r.topic, ".dlq") && runID != "" && strings.Contains(r.raw, runID):
			wantDlq[r.topic]++
		case strings.HasSuffix(r.topic, ".dlq"):
			wantLegacy[r.topic]++
		default:
			plain++
		}
	}
	for _, topic := range topics {
		if tap.Dlq[topic] != wantDlq[topic] || tap.DlqLegacy[topic] != wantLegacy[topic] {
			t.Fatalf("%s: dead letters %d/%d, want %d/%d (run %q)", topic, tap.Dlq[topic], tap.DlqLegacy[topic], wantDlq[topic], wantLegacy[topic], runID)
		}
	}
	total := 0
	for _, typ := range types {
		total += tap.Total(typ)
		if tap.Total(typ) != tap.TotalOn(typ, topics...) {
			t.Fatalf("Total(%s) = %d but TotalOn every topic = %d", typ, tap.Total(typ), tap.TotalOn(typ, topics...))
		}
	}
	if total != plain {
		t.Fatalf("%d messages counted, %d recorded on non-dead-letter topics", total, plain)
	}
	for _, ref := range refs {
		for _, typ := range types {
			want := 0
			for _, r := range log {
				if !strings.HasSuffix(r.topic, ".dlq") && r.typ == typ && strings.Contains(r.raw, ref) && pbtHas(r.trackedBefore, ref) {
					want++
				}
			}
			if got := tap.Seen(ref, typ); got != want {
				t.Fatalf("Seen(%s, %s) = %d, want %d", ref, typ, got, want)
			}
		}
	}
}

func pbtHas(xs []string, x string) bool {
	for _, v := range xs {
		if v == x {
			return true
		}
	}
	return false
}
