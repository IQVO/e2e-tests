package week

import (
	"context"
	"errors"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"testing"
	"time"

	"pgregory.net/rapid"
)

var pbtRunID = regexp.MustCompile(`^[A-Z0-9]{3,12}$`)

// pbtValid is the config contract restated independently of Config.validate (see the doc comments on Config,
// MinOrders, MinShoppers and the simulators' run id patterns).
func pbtValid(c Config) bool {
	if !regexp.MustCompile(`^[A-Z0-9]{3,6}$`).MatchString(c.WeekID) || c.Seed == 0 || c.Days < 1 || c.Days > 28 ||
		c.FirstDay < time.Sunday || c.FirstDay > time.Saturday || len(c.Legs) == 0 ||
		c.BaseOrders < MinOrders || c.BaseShoppers < MinShoppers || c.DayDuration < time.Minute {
		return false
	}
	seen := map[Leg]bool{}
	for _, l := range c.Legs {
		if (l != Warehouse && l != Network) || seen[l] {
			return false
		}
		seen[l] = true
	}
	return true
}

func pbtDrawConfig(t *rapid.T) Config {
	// valid values are listed several times so that most draws are plannable
	legs := [][]Leg{{Warehouse}, {Network}, {Warehouse, Network}, {Network, Warehouse}, {Warehouse, Network}, nil, {Warehouse, Warehouse}, {"floor"}}
	weekIDs := []string{"K3F9", "WK1", "A1B2C3", "K3F9", "WK1", "AB", "ABCDEFG", "k3", ""}
	return Config{
		WeekID:       rapid.SampledFrom(weekIDs).Draw(t, "weekID"),
		Seed:         rapid.Int64Range(-3, 1<<40).Draw(t, "seed"),
		Days:         rapid.IntRange(0, 29).Draw(t, "days"),
		FirstDay:     time.Weekday(rapid.SampledFrom([]int{0, 1, 2, 3, 4, 5, 6, 0, 3, 6, -1, 7}).Draw(t, "first")),
		Legs:         rapid.SampledFrom(legs).Draw(t, "legs"),
		BaseOrders:   rapid.IntRange(MinOrders-2, 500).Draw(t, "orders"),
		BaseShoppers: rapid.IntRange(MinShoppers-2, 80).Draw(t, "shoppers"),
		DayDuration:  time.Duration(rapid.IntRange(0, 600).Draw(t, "dayDur")) * time.Second,
		NetworkArgs:  rapid.SampledFrom([][]string{nil, {"-start-now"}, {"-a", "b"}}).Draw(t, "netArgs"),
	}
}

func pbtFlag(args []string, name string) string {
	for i, a := range args {
		if a == name && i+1 < len(args) {
			return args[i+1]
		}
	}
	return ""
}

// TestPlanProp: Plan accepts exactly the configs that satisfy the documented contract, and a plan it returns
// is complete and ordered (days x legs), lands each day on the right weekday, never goes below the
// simulators' floors, scales by the weekday profile to the nearest whole number, gives every run a distinct
// id the simulators accept and a distinct seed, carries NetworkArgs only on network runs, and is a pure
// function of the config.
func TestPlanProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		c := pbtDrawConfig(t)
		legsBefore := append([]Leg(nil), c.Legs...)
		steps, err := Plan(c)
		if (err == nil) != pbtValid(c) {
			t.Fatalf("Plan(%+v) err = %v, contract says valid = %v", c, err, pbtValid(c))
		}
		if err != nil {
			if steps != nil {
				t.Fatalf("refused config returned %d steps", len(steps))
			}
			return
		}
		if !reflect.DeepEqual(c.Legs, legsBefore) {
			t.Fatalf("Plan mutated the config's legs: %v -> %v", legsBefore, c.Legs)
		}
		if again, _ := Plan(c); !reflect.DeepEqual(steps, again) {
			t.Fatal("Plan is not a pure function of the config")
		}
		pbtCheckSteps(t, c, steps)
	})
}

func pbtCheckSteps(t *rapid.T, c Config, steps []Step) {
	if len(steps) != c.Days*len(c.Legs) {
		t.Fatalf("%d steps for %d days x %d legs", len(steps), c.Days, len(c.Legs))
	}
	ids, seeds := map[string]bool{}, map[string]bool{}
	for i, s := range steps {
		day, leg := i/len(c.Legs)+1, c.Legs[i%len(c.Legs)]
		wd := Profiles[time.Weekday((int(c.FirstDay)+day-1)%7)]
		if s.Day != day || s.Leg != leg || s.Weekday != wd.Name {
			t.Fatalf("step %d = day %d %s %s, want day %d %s %s", i, s.Day, s.Leg, s.Weekday, day, leg, wd.Name)
		}
		base, factor, floor, flagID, flagSeed := c.BaseOrders, wd.Warehouse, MinOrders, "-run", "-seed"
		if leg == Network {
			base, factor, floor, flagID = c.BaseShoppers, wd.Network, MinShoppers, "-run-id"
		}
		exact := float64(base) * factor
		if s.Volume < floor || (s.Volume > floor && (float64(s.Volume) < exact-0.5 || float64(s.Volume) > exact+0.5)) || (s.Volume == floor && exact >= float64(floor)+0.5) {
			t.Fatalf("step %d volume %d for base %d x %.2f (floor %d)", i, s.Volume, base, factor, floor)
		}
		if !pbtRunID.MatchString(s.RunID) || ids[s.RunID] || pbtFlag(s.Args, flagID) != s.RunID {
			t.Fatalf("step %d run id %q: invalid, repeated or not in its args %v", i, s.RunID, s.Args)
		}
		ids[s.RunID] = true
		seed := pbtFlag(s.Args, flagSeed)
		if _, err := strconv.ParseInt(seed, 10, 64); err != nil || seeds[seed] {
			t.Fatalf("step %d seed %q: unreadable or shared with another run", i, seed)
		}
		seeds[seed] = true
		tail := s.Args[max(0, len(s.Args)-len(c.NetworkArgs)):]
		switch {
		case leg == Network && len(c.NetworkArgs) > 0 && !reflect.DeepEqual(tail, c.NetworkArgs):
			t.Fatalf("network step %d lost the network args: %v", i, s.Args)
		case leg == Warehouse && len(c.NetworkArgs) > 0 && slices.Contains(s.Args, c.NetworkArgs[0]):
			t.Fatalf("warehouse step %d carries the network args: %v", i, s.Args)
		}
	}
}

type pbtRunner struct {
	outcome map[string]int // run id -> 0 pass, 1 exit code, 2 error
	ran     []string
}

func (r *pbtRunner) Run(_ context.Context, s Step) (int, error) {
	r.ran = append(r.ran, s.RunID)
	switch r.outcome[s.RunID] {
	case 1:
		return 3, nil
	case 2:
		return 0, errors.New("boom")
	}
	return 0, nil
}

// TestExecuteProp: whatever mix of passing, failing and erroring steps, every step is reported exactly once
// and in order as passed, failed or skipped; without keepGoing nothing runs after the first failure and
// everything after it is Skipped (a short week never reads as green); with keepGoing nothing is skipped;
// OK is true exactly when every step ran and passed.
func TestExecuteProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		c := Config{WeekID: "PBT", Seed: 7, Days: rapid.IntRange(1, 7).Draw(t, "days"), FirstDay: time.Monday, Legs: []Leg{Warehouse, Network},
			BaseOrders: 20, BaseShoppers: 8, DayDuration: time.Minute}
		steps, err := Plan(c)
		if err != nil {
			t.Fatal(err)
		}
		r := &pbtRunner{outcome: map[string]int{}}
		for _, s := range steps {
			r.outcome[s.RunID] = rapid.SampledFrom([]int{0, 0, 0, 1, 2}).Draw(t, "outcome")
		}
		keep := rapid.Bool().Draw(t, "keepGoing")
		tick := time.Date(2026, 12, 7, 6, 0, 0, 0, time.UTC)
		rep := Execute(context.Background(), c, steps, r, keep, func() time.Time { tick = tick.Add(time.Second); return tick })

		if len(rep.Results) != len(steps) || rep.Passed+rep.Failed+rep.Skipped != len(steps) {
			t.Fatalf("%d results, %d/%d/%d passed/failed/skipped for %d steps", len(rep.Results), rep.Passed, rep.Failed, rep.Skipped, len(steps))
		}
		failedYet := false
		for i, res := range rep.Results {
			if res.Step.RunID != steps[i].RunID {
				t.Fatalf("result %d is for %s, want %s", i, res.Step.RunID, steps[i].RunID)
			}
			if res.Skipped != (failedYet && !keep) {
				t.Fatalf("result %d skipped = %v after failure = %v (keepGoing %v)", i, res.Skipped, failedYet, keep)
			}
			if !res.Skipped && res.Passed() != (r.outcome[res.Step.RunID] == 0) {
				t.Fatalf("result %d passed = %v, runner outcome %d", i, res.Passed(), r.outcome[res.Step.RunID])
			}
			failedYet = failedYet || (!res.Skipped && !res.Passed())
		}
		if len(r.ran) != rep.Passed+rep.Failed {
			t.Fatalf("runner called %d times for %d played steps", len(r.ran), rep.Passed+rep.Failed)
		}
		if want := rep.Failed == 0 && rep.Skipped == 0 && rep.Passed > 0; rep.OK() != want {
			t.Fatalf("OK() = %v with %d/%d/%d", rep.OK(), rep.Passed, rep.Failed, rep.Skipped)
		}
	})
}
