package floor

import (
	"encoding/json"
	"testing"

	"pgregory.net/rapid"

	"github.com/claudioed/warehouse-e2e/internal/sim"
)

// TestFloorSlugProp: for any problem document built from parts, Slug is its code when there is one, else
// the last path segment of the type URI (the whole type when it has no slash); a body that is not JSON
// has no slug.
func TestFloorSlugProp(t *testing.T) {
	seg := rapid.StringMatching(`[a-z0-9-]{0,12}`)
	rapid.Check(t, func(t *rapid.T) {
		slug := seg.Draw(t, "slug")
		code := rapid.SampledFrom([]string{"", "", "no-claimable-task", "x"}).Draw(t, "code")
		prefix := rapid.SampledFrom([]string{"", "/", "https://errors.fulfillment-execution.warehouse-systems.dev/", "a/b/"}).Draw(t, "prefix")
		doc := map[string]string{"type": prefix + slug, "title": "Refused"}
		if code != "" {
			doc["code"] = code
		}
		body, _ := json.Marshal(doc)
		want := slug
		if code != "" {
			want = code
		}
		if got := Slug(sim.Resp{Status: 409, Body: body}); got != want {
			t.Fatalf("Slug(%s) = %q, want %q", body, got, want)
		}
		if got := Slug(sim.Resp{Status: 409, Body: body[1:]}); got != "" {
			t.Fatalf("a body that is not JSON has no slug, got %q", got)
		}
	})
}

// TestFindReservationProp: a line whose reservation order-management names gets exactly that reservation
// (or none when inventory-storage has no such id), whatever the line numbers and statuses; a line without
// a named reservation gets a live (ACTIVE or CONFIRMED) reservation of its line number when one exists,
// the first one listed, else a REVOKED/EXPIRED one of its number, else none. Never one of another line.
func TestFindReservationProp(t *testing.T) {
	statuses := []string{ReservationActive, ReservationConfirmed, "REVOKED", "EXPIRED"}
	rapid.Check(t, func(t *rapid.T) {
		var res []reservationDTO
		for i := range rapid.IntRange(0, 6).Draw(t, "n") {
			res = append(res, reservationDTO{
				ID:     rapid.SampledFrom([]string{"R1", "R2", "R3", "R" + string(rune('4'+i))}).Draw(t, "id"),
				LineNo: rapid.IntRange(1, 3).Draw(t, "lineNo"),
				Status: rapid.SampledFrom(statuses).Draw(t, "status"),
			})
		}
		ln := &lineState{No: rapid.IntRange(1, 3).Draw(t, "line"), Reservation: rapid.SampledFrom([]string{"", "", "R1", "R2", "R9"}).Draw(t, "named")}
		got := findReservation(res, ln)
		if ln.Reservation != "" {
			var want *reservationDTO
			for i := range res {
				if res[i].ID == ln.Reservation {
					want = &res[i]
					break
				}
			}
			if got != want {
				t.Fatalf("line naming %s over %+v got %+v, want %+v", ln.Reservation, res, got, want)
			}
			return
		}
		var live *reservationDTO
		dead := 0
		for i := range res {
			if res[i].LineNo != ln.No {
				continue
			}
			if live == nil && (res[i].Status == ReservationActive || res[i].Status == ReservationConfirmed) {
				live = &res[i]
			} else if res[i].Status != ReservationActive && res[i].Status != ReservationConfirmed {
				dead++
			}
		}
		switch {
		case live != nil && got != live:
			t.Fatalf("line %d over %+v got %+v, want the first live %+v", ln.No, res, got, live)
		case live == nil && dead == 0 && got != nil:
			t.Fatalf("line %d over %+v got %+v, want none", ln.No, res, got)
		case live == nil && dead > 0 && (got == nil || got.LineNo != ln.No || got.Status == ReservationActive || got.Status == ReservationConfirmed):
			t.Fatalf("line %d over %+v got %+v, want a released reservation of the line", ln.No, res, got)
		}
	})
}
