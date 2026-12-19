package retailday

import (
	"regexp"
	"testing"
	"time"
)

var pbtHHMM = regexp.MustCompile(`^([01][0-9]|2[0-3]):[0-5][0-9]$`)

// FuzzReleaseWindowInputs: whatever the cutoff text, weekday name and durations, ReleaseWindow never panics;
// an accepted cutoff is HH:MM (00:00-23:59) and lands on that wall-clock minute, an accepted weekday
// is one of Sun..Sat; a window it returns ends after now.
func FuzzReleaseWindowInputs(f *testing.F) {
	f.Add("17:00", "Mon", int64(30), int64(30))
	f.Add("00:00", "", int64(0), int64(0))
	f.Add("+1:30", "", int64(0), int64(0))
	f.Add(" 1:30", "Sun", int64(0), int64(0))
	f.Add("23:59\n", "Sat", int64(-1), int64(0))
	f.Add("00:0A", "", int64(0), int64(0))
	f.Add("12:30", "", int64(-5), int64(0))
	f.Add("12:30", "", int64(0), int64(-5))
	f.Fuzz(func(t *testing.T, cutoff, day string, handlingMin, budgetMin int64) {
		now := time.Date(2026, 12, 7, 9, 0, 0, 0, time.UTC)
		var days []string
		if day != "" {
			days = []string{day}
		}
		handling, budget := time.Duration(handlingMin%100000)*time.Minute, time.Duration(budgetMin%100000)*time.Minute
		w, err := ReleaseWindow(now, time.UTC, cutoff, days, handling, budget)
		if err != nil {
			return
		}
		if !pbtHHMM.MatchString(cutoff) {
			t.Fatalf("accepted cutoff %q, which is not HH:MM", cutoff)
		}
		if _, ok := Weekdays[day]; day != "" && !ok {
			t.Fatalf("accepted weekday %q", day)
		}
		if got := w.Cutoff.Format("15:04"); got != cutoff {
			t.Fatalf("cutoff %q landed on %s", cutoff, got)
		}
		if !now.Before(w.End) || handling < 0 || budget < 0 {
			t.Fatalf("window %v-%v for now %v, handling %v, budget %v", w.Start, w.End, now, handling, budget)
		}
	})
}
