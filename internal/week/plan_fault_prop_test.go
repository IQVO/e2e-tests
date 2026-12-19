package week

import (
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"
)

// TestPlanRefusesEachSingleFaultProp: a valid config with exactly ONE field broken (on or just past its
// bound: days 0 and maxDays+1, weekday -1 and 7, one order or shopper below the floor, a duration 1ns below
// a minute, a lower-case or too-long week id, seed 0, no legs, an unknown or repeated leg) is refused with
// an error that names that field; the same config at the bound itself (days 1 and maxDays, Sunday and
// Saturday, exactly the floors, exactly a minute) is planned. TestPlanProp draws every field at once, so
// a config is mostly refused by its first broken field; one fault from a valid base pins each refusal and
// its message.
func TestPlanRefusesEachSingleFaultProp(t *testing.T) {
	type fault struct {
		name  string
		apply func(*Config)
		word  string // the error must name the field
	}
	faults := []fault{
		{"lower-case id", func(c *Config) { c.WeekID = "k3f9" }, "week id"},
		{"long id", func(c *Config) { c.WeekID = "ABCDEFG" }, "week id"},
		{"seed 0", func(c *Config) { c.Seed = 0 }, "seed"},
		{"days 0", func(c *Config) { c.Days = 0 }, "days"},
		{"days past max", func(c *Config) { c.Days = maxDays + 1 }, "days"},
		{"weekday -1", func(c *Config) { c.FirstDay = -1 }, "first day"},
		{"weekday 7", func(c *Config) { c.FirstDay = 7 }, "first day"},
		{"no legs", func(c *Config) { c.Legs = nil }, "legs"},
		{"unknown leg", func(c *Config) { c.Legs = []Leg{Warehouse, "floor"} }, "leg"},
		{"repeated leg", func(c *Config) { c.Legs = []Leg{Network, Network} }, "twice"},
		{"orders below floor", func(c *Config) { c.BaseOrders = MinOrders - 1 }, "base orders"},
		{"shoppers below floor", func(c *Config) { c.BaseShoppers = MinShoppers - 1 }, "base shoppers"},
		{"day under a minute", func(c *Config) { c.DayDuration = time.Minute - 1 }, "day duration"},
	}
	bounds := []func(*Config){
		func(c *Config) { c.Days = 1 }, func(c *Config) { c.Days = maxDays },
		func(c *Config) { c.FirstDay = time.Sunday }, func(c *Config) { c.FirstDay = time.Saturday },
		func(c *Config) { c.BaseOrders = MinOrders }, func(c *Config) { c.BaseShoppers = MinShoppers },
		func(c *Config) { c.DayDuration = time.Minute }, func(c *Config) { c.WeekID = "WK1" }, func(c *Config) { c.WeekID = "A1B2C3" },
	}
	rapid.Check(t, func(t *rapid.T) {
		c := Config{
			WeekID:       rapid.SampledFrom([]string{"K3F9", "WK1", "A1B2C3"}).Draw(t, "weekID"),
			Seed:         rapid.Int64Range(1, 1<<40).Draw(t, "seed"),
			Days:         rapid.IntRange(1, maxDays).Draw(t, "days"),
			FirstDay:     time.Weekday(rapid.IntRange(0, 6).Draw(t, "first")),
			Legs:         rapid.SampledFrom([][]Leg{{Warehouse}, {Network}, {Warehouse, Network}}).Draw(t, "legs"),
			BaseOrders:   rapid.IntRange(MinOrders, 200).Draw(t, "orders"),
			BaseShoppers: rapid.IntRange(MinShoppers, 40).Draw(t, "shoppers"),
			DayDuration:  time.Duration(rapid.IntRange(60, 600).Draw(t, "dayDur")) * time.Second,
		}
		if rapid.Bool().Draw(t, "atBound") {
			rapid.SampledFrom(bounds).Draw(t, "bound")(&c)
			if _, err := Plan(c); err != nil {
				t.Fatalf("Plan(%+v) at a bound = %v, want a plan", c, err)
			}
			return
		}
		f := rapid.SampledFrom(faults).Draw(t, "fault")
		f.apply(&c)
		if _, err := Plan(c); err == nil || !strings.Contains(err.Error(), f.word) {
			t.Fatalf("%s: Plan(%+v) = %v, want a refusal naming %q", f.name, c, err, f.word)
		}
	})
}
