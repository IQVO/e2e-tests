package floor

import (
	"fmt"
	"reflect"
	"testing"

	"pgregory.net/rapid"
)

// poolHarness drives the floor's crew bookkeeping: the picker and packer pools (a person works one task
// at a time: acquire hands out the first idle station in pool order, free gives it back) and the capped
// floor-level findings. The model is a busy flag per station and a plain list of every finding raised.
type poolHarness struct {
	f        *Floor
	busy     map[*station]bool
	raised   []string
	pickers  []*station
	packers  []*station
	cov      *modelCoverage
	acquired []*station // what acquire handed out and nobody freed yet, in hand-out order
}

func newPoolHarness(t *rapid.T, cov *modelCoverage) *poolHarness {
	h := &poolHarness{f: New(nil, newManualClock(t0), nil, "RUN", Settings{}), busy: map[*station]bool{}, cov: cov}
	for i := range rapid.IntRange(0, 3).Draw(t, "pickers") {
		h.pickers = append(h.pickers, &station{ID: fmt.Sprintf("RUN-PICK-%02d", i+1)})
	}
	for i := range rapid.IntRange(0, 3).Draw(t, "packers") {
		h.packers = append(h.packers, &station{ID: fmt.Sprintf("RUN-PACK-%02d", i+1)})
	}
	h.f.pickers, h.f.packers = h.pickers, h.packers
	return h
}

func (h *poolHarness) acquireFrom(t *rapid.T, name string, pool []*station, live *[]*station) {
	var want *station
	for _, s := range pool { // the first idle one, in pool order
		if !h.busy[s] {
			want = s
			break
		}
	}
	got := h.f.acquire(live)
	if got != want {
		t.Fatalf("acquire(%s) = %v, want %v (busy %v)", name, got, want, h.busy)
	}
	if got == nil {
		h.cov.hit("acquire:" + name + ":all-busy")
		return
	}
	h.busy[got] = true
	h.acquired = append(h.acquired, got)
	h.cov.hit("acquire:" + name + ":ok")
}

func (h *poolHarness) acquirePicker(t *rapid.T) { h.acquireFrom(t, "pickers", h.pickers, &h.f.pickers) }
func (h *poolHarness) acquirePacker(t *rapid.T) { h.acquireFrom(t, "packers", h.packers, &h.f.packers) }

// free gives back a station that is busy, or (rarely) frees an idle one again, which changes nothing.
func (h *poolHarness) free(t *rapid.T) {
	all := append(append([]*station(nil), h.pickers...), h.packers...)
	if len(all) == 0 {
		return
	}
	var s *station
	if len(h.acquired) > 0 && rapid.IntRange(0, 4).Draw(t, "idleOdds") > 0 {
		i := rapid.IntRange(0, len(h.acquired)-1).Draw(t, "which")
		s = h.acquired[i]
		h.acquired = append(h.acquired[:i], h.acquired[i+1:]...)
		h.cov.hit("free:busy")
	} else {
		s = rapid.SampledFrom(all).Draw(t, "station")
		if h.busy[s] {
			for i, a := range h.acquired {
				if a == s {
					h.acquired = append(h.acquired[:i], h.acquired[i+1:]...)
					break
				}
			}
			h.cov.hit("free:busy")
		} else {
			h.cov.hit("free:idle")
		}
	}
	h.f.free(s)
	h.busy[s] = false
}

func (h *poolHarness) finding(t *rapid.T) {
	n := rapid.SampledFrom([]int{1, 1, 1, 20, 49, 60}).Draw(t, "findings")
	for range n {
		msg := fmt.Sprintf("finding %d of %%s", len(h.raised))
		h.f.finding(msg, "x")
		h.raised = append(h.raised, fmt.Sprintf(msg, "x"))
	}
	if len(h.raised) > maxFindings {
		h.cov.hit("finding:beyond-cap")
	}
}

// check: the pools are the ones installed, a station is busy exactly when the model says so, the crew
// size is the installed size, and Findings are the first maxFindings raised, as a copy.
func (h *poolHarness) check(t *rapid.T) {
	if !reflect.DeepEqual(h.f.pickers, h.pickers) || !reflect.DeepEqual(h.f.packers, h.packers) {
		t.Fatal("acquire/free must not reorder or replace the pools")
	}
	for _, s := range append(append([]*station(nil), h.pickers...), h.packers...) {
		if s.busy != h.busy[s] {
			t.Fatalf("%s busy=%v, the model says %v", s.ID, s.busy, h.busy[s])
		}
	}
	if pk, pc := h.f.crewSize(); pk != len(h.pickers) || pc != len(h.packers) {
		t.Fatalf("crewSize() = %d, %d, want %d, %d", pk, pc, len(h.pickers), len(h.packers))
	}
	want := h.raised[:min(len(h.raised), maxFindings)]
	got := h.f.Findings()
	if len(got) != len(want) || (len(want) > 0 && !reflect.DeepEqual(got, want)) {
		t.Fatalf("Findings() = %d entries, want the first %d raised", len(got), len(want))
	}
	if len(got) > 0 {
		got[0] = "tampered"
		if h.f.Findings()[0] == "tampered" {
			t.Fatal("Findings() shares its slice with the floor")
		}
	}
}

func (h *poolHarness) state() string {
	busy := 0
	for _, b := range h.busy {
		if b {
			busy++
		}
	}
	switch {
	case len(h.pickers)+len(h.packers) == 0:
		return "no-crew"
	case busy == len(h.pickers)+len(h.packers):
		return "all-busy"
	case busy > 0:
		return "some-busy"
	default:
		return "idle"
	}
}

func runPoolModel(t *testing.T, cov *modelCoverage) {
	rapid.Check(t, func(t *rapid.T) {
		h := newPoolHarness(t, cov)
		cov.repeat(t, map[string]func(*rapid.T){
			"acquirePicker": h.acquirePicker,
			"acquirePacker": h.acquirePacker,
			"free":          h.free,
			"finding":       h.finding,
		}, h.check, h.state)
	})
}

// TestFloorCrewPoolModelProp: any series of acquire (picker or packer pool), free (of a busy station, or
// again of an idle one) and floor findings. acquire hands out the first idle station of that pool in
// pool order, or nil when all are busy, and never one of the other pool; free makes exactly that station
// idle again; the pools and the crew size never change; Findings keeps the first maxFindings raised and
// answers a copy.
func TestFloorCrewPoolModelProp(t *testing.T) { runPoolModel(t, nil) }

// TestFloorCrewPoolModelPropCoverage: every action, every outcome and every state (no crew, idle, some
// busy, all busy, findings past the cap) is generated.
func TestFloorCrewPoolModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	runPoolModel(t, cov)
	cov.require(t, []string{"no-crew", "idle", "some-busy", "all-busy"},
		"acquire:pickers:ok", "acquire:pickers:all-busy", "acquire:packers:ok", "acquire:packers:all-busy",
		"free:busy", "free:idle", "finding:beyond-cap")
}
