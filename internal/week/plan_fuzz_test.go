package week

import (
	"slices"
	"strings"
	"testing"
	"time"
)

// FuzzParseLegs: any -legs value either parses to the non-blank, comma-separated, trimmed names it holds in
// order (no validation here: Config.validate decides what a leg is), or is refused because it holds none.
// Joining the legs and parsing again gives the same legs.
func FuzzParseLegs(f *testing.F) {
	for _, s := range []string{"", ",", "warehouse", "warehouse,network", " network , warehouse ", "a,,b", "\t\n", "warehouse;network"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		var want []Leg
		for _, p := range strings.Split(s, ",") {
			if p = strings.TrimSpace(p); p != "" {
				want = append(want, Leg(p))
			}
		}
		got, err := ParseLegs(s)
		if len(want) == 0 {
			if err == nil {
				t.Fatalf("ParseLegs(%q) = %v: nothing to run must be refused", s, got)
			}
			return
		}
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("ParseLegs(%q) = %v, %v; want %v", s, got, err, want)
		}
		parts := make([]string, len(got))
		for i, l := range got {
			parts[i] = string(l)
		}
		if again, err := ParseLegs(strings.Join(parts, ",")); err != nil || !slices.Equal(again, got) {
			t.Fatalf("round trip of %q: %v, %v", s, again, err)
		}
	})
}

// FuzzParseWeekday: never panics; an accepted value is a weekday whose name it spells (any case, padded) or
// abbreviates with at least three letters; a refused one is neither. Every weekday's own name, in any case,
// round-trips.
func FuzzParseWeekday(f *testing.F) {
	for _, s := range []string{"", "mon", "Monday", " TUE ", "th", "thu", "thursday", "sundayx", "sa", "wednesdays"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		norm := strings.ToLower(strings.TrimSpace(s))
		var want []time.Weekday
		for wd, p := range Profiles {
			n := strings.ToLower(p.Name)
			if norm == n || (len(norm) >= 3 && strings.HasPrefix(n, norm)) {
				want = append(want, time.Weekday(wd))
			}
		}
		got, err := ParseWeekday(s)
		if len(want) == 0 {
			if err == nil {
				t.Fatalf("ParseWeekday(%q) = %v: not a weekday name", s, got)
			}
			return
		}
		if err != nil || got != want[0] || len(want) != 1 {
			t.Fatalf("ParseWeekday(%q) = %v, %v; candidates %v (an abbreviation must be unambiguous)", s, got, err, want)
		}
	})
}

// TestEveryWeekdayNameParsesBack: each weekday's name and its three-letter abbreviation give the weekday.
func TestEveryWeekdayNameParsesBack(t *testing.T) {
	for wd, p := range Profiles {
		for _, in := range []string{p.Name, strings.ToUpper(p.Name), strings.ToLower(p.Name[:3]), " " + p.Name[:3] + " "} {
			if got, err := ParseWeekday(in); err != nil || got != time.Weekday(wd) {
				t.Errorf("ParseWeekday(%q) = %v, %v; want %v", in, got, err, time.Weekday(wd))
			}
		}
	}
}
