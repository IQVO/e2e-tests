package retailday

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"
)

func pbtLocation(t *rapid.T) *time.Location {
	name := rapid.SampledFrom([]string{"UTC", "America/Chicago", "Europe/London", "Asia/Kolkata", "Pacific/Auckland"}).Draw(t, "zone")
	loc, err := time.LoadLocation(name)
	if err != nil {
		t.Skipf("tzdata unavailable: %v", err)
	}
	return loc
}

var pbtDayNames = []string{"Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"}

// TestReleaseWindowProp: for any instant, zone, HH:MM cutoff, weekday set (empty = every day), handling time and
// budget, ReleaseWindow answers the EARLIEST window that has not closed: it ends at the cutoff minus the
// handling, starts one budget earlier, lies on an allowed weekday, is in-window exactly when now is in
// [Start, End) with Wait/Remaining the distances to Start/End, and no earlier allowed day's window is still open.
func TestReleaseWindowProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		loc := pbtLocation(t)
		now := time.Unix(rapid.Int64Range(1_700_000_000, 1_800_000_000).Draw(t, "now"), 0)
		hh, mm := rapid.IntRange(0, 23).Draw(t, "hh"), rapid.IntRange(0, 59).Draw(t, "mm")
		cutoff := fmt.Sprintf("%02d:%02d", hh, mm)
		days := rapid.SliceOfNDistinct(rapid.SampledFrom(pbtDayNames), 0, 7, func(s string) string { return s }).Draw(t, "days")
		handling := time.Duration(rapid.IntRange(0, 480).Draw(t, "handlingMin")) * time.Minute
		budget := time.Duration(rapid.IntRange(0, 120).Draw(t, "budgetMin")) * time.Minute

		w, err := ReleaseWindow(now, loc, cutoff, days, handling, budget)
		if err != nil {
			t.Fatalf("valid input refused: %v", err)
		}
		if !w.End.Equal(w.Cutoff.Add(-handling)) || !w.Start.Equal(w.End.Add(-budget)) {
			t.Fatalf("window %v-%v does not follow from cutoff %v, handling %v, budget %v", w.Start, w.End, w.Cutoff, handling, budget)
		}
		if !now.Before(w.End) {
			t.Fatalf("window ends at %v, not after now %v", w.End, now)
		}
		in := !now.Before(w.Start)
		switch {
		case w.InWindow != in:
			t.Fatalf("InWindow = %v with now %v in [%v, %v)", w.InWindow, now, w.Start, w.End)
		case in && (w.Wait != 0 || w.Remaining != w.End.Sub(now)):
			t.Fatalf("in window: wait %v remaining %v, want 0 and %v", w.Wait, w.Remaining, w.End.Sub(now))
		case !in && (w.Remaining != 0 || w.Wait != w.Start.Sub(now)):
			t.Fatalf("before window: wait %v remaining %v, want %v and 0", w.Wait, w.Remaining, w.Start.Sub(now))
		}
		pbtCheckEarliest(t, now, loc, w, days, handling, hh, mm)
	})
}

func pbtCheckEarliest(t *rapid.T, now time.Time, loc *time.Location, w Window, days []string, handling time.Duration, hh, mm int) {
	allowed := func(d time.Weekday) bool {
		return len(days) == 0 || strings.Contains(strings.Join(days, " "), pbtDayNames[d])
	}
	chosen := w.Cutoff.In(loc)
	if !allowed(chosen.Weekday()) {
		t.Fatalf("cutoff %v falls on %s, not in %v", chosen, chosen.Weekday(), days)
	}
	first := now.In(loc)
	for d := time.Date(first.Year(), first.Month(), first.Day(), 0, 0, 0, 0, loc); d.Before(time.Date(chosen.Year(), chosen.Month(), chosen.Day(), 0, 0, 0, 0, loc)); d = d.AddDate(0, 0, 1) {
		if !allowed(d.Weekday()) {
			continue
		}
		earlier := time.Date(d.Year(), d.Month(), d.Day(), hh, mm, 0, 0, loc).Add(-handling)
		if now.Before(earlier) {
			t.Fatalf("an earlier window on %v has not closed (ends %v) but %v was answered", d.Format("Mon 2 Jan"), earlier, w.Cutoff)
		}
	}
}

// TestReleaseWindowRefusesWhatItCannotRead: a cutoff that is not HH:MM, a negative duration and an unknown
// weekday are errors, never a window.
func TestReleaseWindowRefusesWhatItCannotRead(t *testing.T) {
	now := time.Date(2026, 12, 7, 9, 0, 0, 0, time.UTC)
	for _, c := range []struct {
		cutoff   string
		days     []string
		handling time.Duration
	}{
		{"24:00", nil, 0}, {"12:60", nil, 0}, {"7:30", nil, 0}, {"", nil, 0}, {"ab:cd", nil, 0}, {"12-30", nil, 0},
		{"12:30", []string{"Monday"}, 0}, {"12:30", []string{"mon"}, 0}, {"12:30", nil, -time.Minute},
	} {
		if w, err := ReleaseWindow(now, time.UTC, c.cutoff, c.days, c.handling, time.Minute); err == nil {
			t.Errorf("ReleaseWindow(%q, %v, %v) = %v, want an error", c.cutoff, c.days, c.handling, w)
		}
	}
}
