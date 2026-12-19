package retailday

import (
	"testing"

	"pgregory.net/rapid"
)

// TestLatestCutoffProp: LatestCutoff finds a cutoff exactly when there is one; it is an element of the
// input whose HH:MM time no other cutoff exceeds (checked by converting to minutes, not by string
// comparison), and among equal latest times it is the first one in the input (its days come with it).
// Metamorphic: appending a cutoff earlier than the answer changes nothing.
func TestLatestCutoffProp(t *testing.T) {
	times := []string{"00:00", "07:30", "12:00", "12:00", "16:45", "23:59"}
	days := [][]string{nil, {"MON"}, {"MON", "TUE"}, {"SAT", "SUN"}}
	minutes := func(hhmm string) int {
		return int(hhmm[0]-'0')*600 + int(hhmm[1]-'0')*60 + int(hhmm[3]-'0')*10 + int(hhmm[4]-'0')
	}
	rapid.Check(t, func(t *rapid.T) {
		cs := rapid.SliceOfN(rapid.Custom(func(t *rapid.T) Cutoff {
			return Cutoff{LocalTime: rapid.SampledFrom(times).Draw(t, "time"), DaysOfWeek: rapid.SampledFrom(days).Draw(t, "days")}
		}), 0, 6).Draw(t, "cutoffs")
		got, ok := LatestCutoff(cs)
		if ok != (len(cs) > 0) {
			t.Fatalf("LatestCutoff(%v) found=%v", cs, ok)
		}
		if !ok {
			if got.LocalTime != "" || got.DaysOfWeek != nil {
				t.Fatalf("nothing found must be the zero cutoff, got %+v", got)
			}
			return
		}
		first := -1
		for i, c := range cs {
			if first < 0 || minutes(c.LocalTime) > minutes(cs[first].LocalTime) {
				first = i
			}
		}
		want := cs[first]
		if got.LocalTime != want.LocalTime || len(got.DaysOfWeek) != len(want.DaysOfWeek) || (len(want.DaysOfWeek) > 0 && &got.DaysOfWeek[0] != &want.DaysOfWeek[0]) {
			t.Fatalf("LatestCutoff(%v) = %+v, want the first latest %+v (index %d)", cs, got, want, first)
		}
		if minutes(want.LocalTime) > 0 {
			earlier := append(append([]Cutoff(nil), cs...), Cutoff{LocalTime: "00:00", DaysOfWeek: []string{"FRI"}})
			if again, _ := LatestCutoff(earlier); again.LocalTime != got.LocalTime || len(again.DaysOfWeek) != len(got.DaysOfWeek) {
				t.Fatalf("an earlier cutoff changed the answer: %+v -> %+v", got, again)
			}
		}
	})
}
