package week

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"
)

func base() Config {
	return Config{WeekID: "K3F9", Seed: 100, Days: 7, FirstDay: time.Monday, Legs: []Leg{Warehouse, Network},
		BaseOrders: 100, BaseShoppers: 8, DayDuration: 8 * time.Minute}
}

func TestPlanLaysOutEveryDayAndLegInOrder(t *testing.T) {
	steps, err := Plan(base())
	if err != nil {
		t.Fatal(err)
	}
	if len(steps) != 14 {
		t.Fatalf("7 days x 2 legs = 14 steps, got %d", len(steps))
	}
	var got []string
	for _, s := range steps[:4] {
		got = append(got, s.Weekday+"/"+string(s.Leg)+"/"+s.RunID)
	}
	want := []string{"Monday/warehouse/K3F9W1", "Monday/network/K3F9R1", "Tuesday/warehouse/K3F9W2", "Tuesday/network/K3F9R2"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v want %v", got, want)
	}
	if last := steps[13]; last.Weekday != "Sunday" || last.Leg != Network {
		t.Fatalf("the week must end on Sunday's network leg, got %s %s", last.Weekday, last.Leg)
	}
}

func TestPlanWrapsPastSaturdayWhenTheWeekStartsMidWeek(t *testing.T) {
	c := base()
	c.FirstDay, c.Days = time.Saturday, 3
	steps, _ := Plan(c)
	var days []string
	for _, s := range steps {
		if s.Leg == Warehouse {
			days = append(days, s.Weekday)
		}
	}
	if !reflect.DeepEqual(days, []string{"Saturday", "Sunday", "Monday"}) {
		t.Fatalf("got %v", days)
	}
}

func TestPlanScalesVolumeByWeekdayAndNeverBelowTheSimulatorsFloor(t *testing.T) {
	steps, _ := Plan(base())
	vol := map[string]int{}
	for _, s := range steps {
		vol[s.Weekday+"/"+string(s.Leg)] = s.Volume
	}
	// 100 orders: Monday 1.25 -> 125, Sunday 0.60 -> 60. 8 shoppers: Friday 1.25 -> 10, Sunday 0.75 -> 6.
	for k, want := range map[string]int{"Monday/warehouse": 125, "Sunday/warehouse": 60, "Friday/network": 10, "Sunday/network": 6} {
		if vol[k] != want {
			t.Errorf("%s = %d, want %d", k, vol[k], want)
		}
	}
	c := base()
	c.BaseOrders, c.BaseShoppers = MinOrders, MinShoppers
	small, _ := Plan(c)
	for _, s := range small {
		if (s.Leg == Warehouse && s.Volume < MinOrders) || (s.Leg == Network && s.Volume < MinShoppers) {
			t.Errorf("%s %s volume %d is below the floor", s.Weekday, s.Leg, s.Volume)
		}
	}
}

func TestPlanIsDeterministicAndNoTwoRunsShareASeedOrARunID(t *testing.T) {
	a, _ := Plan(base())
	b, _ := Plan(base())
	if !reflect.DeepEqual(a, b) {
		t.Fatal("the same config must plan the same week")
	}
	seeds, ids := map[string]bool{}, map[string]bool{}
	for _, s := range a {
		seed := s.Args[indexOf(s.Args, "-seed")+1]
		if seeds[seed] || ids[s.RunID] {
			t.Fatalf("seed %s or run id %s repeats", seed, s.RunID)
		}
		seeds[seed], ids[s.RunID] = true, true
	}
}

func TestPlanBuildsTheArgumentsEachSimulatorTakes(t *testing.T) {
	c := base()
	c.NetworkArgs = []string{"-start-now", "-parallel", "2"}
	steps, _ := Plan(c)
	wh, nw := steps[0], steps[1]
	if got := strings.Join(wh.Args, " "); got != "-run K3F9W1 -orders 125 -day 8m0s -seed 110" {
		t.Errorf("warehouse args: %s", got)
	}
	if got := strings.Join(nw.Args, " "); got != "-run-id K3F9R1 -shoppers 8 -seed 111 -start-now -parallel 2" {
		t.Errorf("network args: %s", got)
	}
}

func TestPlanRefusesWhatTheSimulatorsWouldRefuse(t *testing.T) {
	cases := map[string]func(*Config){
		"week id":      func(c *Config) { c.WeekID = "k3" },
		"week id long": func(c *Config) { c.WeekID = "ABCDEFG" },
		"seed 0":       func(c *Config) { c.Seed = 0 },
		"no days":      func(c *Config) { c.Days = 0 },
		"too many":     func(c *Config) { c.Days = 29 },
		"no legs":      func(c *Config) { c.Legs = nil },
		"unknown leg":  func(c *Config) { c.Legs = []Leg{"floor"} },
		"repeated leg": func(c *Config) { c.Legs = []Leg{Network, Network} },
		"few orders":   func(c *Config) { c.BaseOrders = MinOrders - 1 },
		"few shoppers": func(c *Config) { c.BaseShoppers = MinShoppers - 1 },
		"short day":    func(c *Config) { c.DayDuration = 30 * time.Second },
		"bad weekday":  func(c *Config) { c.FirstDay = 9 },
	}
	for name, mut := range cases {
		c := base()
		mut(&c)
		if _, err := Plan(c); err == nil {
			t.Errorf("%s: want an error", name)
		}
	}
}

func TestParsers(t *testing.T) {
	if wd, err := ParseWeekday("Tue"); err != nil || wd != time.Tuesday {
		t.Errorf("Tue -> %v %v", wd, err)
	}
	if wd, err := ParseWeekday("sunday"); err != nil || wd != time.Sunday {
		t.Errorf("sunday -> %v %v", wd, err)
	}
	for _, bad := range []string{"", "mo", "someday"} {
		if _, err := ParseWeekday(bad); err == nil {
			t.Errorf("%q should be refused", bad)
		}
	}
	legs, err := ParseLegs("network, warehouse")
	if err != nil || !reflect.DeepEqual(legs, []Leg{Network, Warehouse}) {
		t.Errorf("legs %v %v", legs, err)
	}
	if _, err := ParseLegs(" , "); err == nil {
		t.Error("empty legs must be refused")
	}
}

// fakeRunner fails the steps named in fail and records every step it was asked to play.
type fakeRunner struct {
	fail map[string]error // run id -> error
	exit map[string]int
	ran  []string
}

func (f *fakeRunner) Run(_ context.Context, s Step) (int, error) {
	f.ran = append(f.ran, s.RunID)
	return f.exit[s.RunID], f.fail[s.RunID]
}

func clock() func() time.Time {
	t := time.Date(2026, 12, 7, 6, 0, 0, 0, time.UTC)
	return func() time.Time { t = t.Add(time.Minute); return t }
}

func steps3(t *testing.T) (Config, []Step) {
	t.Helper()
	c := base()
	c.Days = 3
	s, err := Plan(c)
	if err != nil {
		t.Fatal(err)
	}
	return c, s
}

func TestExecuteAllGreenIsOK(t *testing.T) {
	c, s := steps3(t)
	rep := Execute(context.Background(), c, s, &fakeRunner{}, false, clock())
	if !rep.OK() || rep.Passed != 6 || rep.Failed != 0 || rep.Skipped != 0 {
		t.Fatalf("%+v", rep)
	}
	if !rep.Results[0].Ended.After(rep.Results[0].Started) {
		t.Error("a played step records when it started and ended")
	}
}

func TestExecuteStopsAtTheFirstFailureAndReportsTheRestSkipped(t *testing.T) {
	c, s := steps3(t)
	f := &fakeRunner{exit: map[string]int{"K3F9R1": 1}}
	rep := Execute(context.Background(), c, s, f, false, clock())
	if rep.OK() || rep.Passed != 1 || rep.Failed != 1 || rep.Skipped != 4 {
		t.Fatalf("passed/failed/skipped = %d/%d/%d", rep.Passed, rep.Failed, rep.Skipped)
	}
	if !reflect.DeepEqual(f.ran, []string{"K3F9W1", "K3F9R1"}) {
		t.Fatalf("later steps must not run: %v", f.ran)
	}
	if got := rep.Results[2].Error; !strings.Contains(got, "day 1 network") {
		t.Errorf("a skipped step says why: %q", got)
	}
}

func TestExecuteKeepGoingPlaysEveryStepAndStillFailsTheWeek(t *testing.T) {
	c, s := steps3(t)
	f := &fakeRunner{fail: map[string]error{"K3F9W2": errors.New("cannot start")}}
	rep := Execute(context.Background(), c, s, f, true, clock())
	if len(f.ran) != 6 || rep.Failed != 1 || rep.Passed != 5 || rep.OK() {
		t.Fatalf("ran %d, %+v", len(f.ran), rep)
	}
	if rep.Results[2].Error != "cannot start" {
		t.Errorf("the runner's error is kept: %q", rep.Results[2].Error)
	}
}

func TestExecuteAnInterruptedWeekIsNeverGreen(t *testing.T) {
	c, s := steps3(t)
	ctx, cancel := context.WithCancel(context.Background())
	f := &cancelAfterFirst{cancel: cancel}
	rep := Execute(ctx, c, s, f, true, clock())
	if rep.OK() || rep.Passed != 1 || rep.Skipped != 5 {
		t.Fatalf("%+v", rep)
	}
}

type cancelAfterFirst struct{ cancel func() }

func (c *cancelAfterFirst) Run(context.Context, Step) (int, error) { c.cancel(); return 0, nil }

func TestAnEmptyWeekIsNotOK(t *testing.T) {
	if (Report{}).OK() {
		t.Fatal("a report with no steps must not read as green")
	}
}

func indexOf(a []string, v string) int {
	for i, x := range a {
		if x == v {
			return i
		}
	}
	return -1
}

func TestScaleRoundsToTheNearestWholeNumber(t *testing.T) {
	for _, c := range []struct {
		base   int
		factor float64
		floor  int
		want   int
	}{{9, 0.95, 1, 9}, {9, 0.9, 1, 8}, {7, 0.9, 1, 6}, {3, 0.5, 1, 2}, {2, 0.1, 5, 5}} {
		if got := scale(c.base, c.factor, c.floor); got != c.want {
			t.Errorf("scale(%d, %v, %d) = %d, want %d", c.base, c.factor, c.floor, got, c.want)
		}
	}
}

func TestEveryWeekdayScalesBothLegsByItsOwnProfile(t *testing.T) {
	c := base()
	c.BaseOrders, c.BaseShoppers = 100, 20
	steps, _ := Plan(c)
	want := map[string][2]int{ // weekday -> orders, shoppers
		"Monday": {125, 20}, "Tuesday": {100, 18}, "Wednesday": {95, 18}, "Thursday": {95, 20},
		"Friday": {105, 25}, "Saturday": {70, 25}, "Sunday": {60, 15},
	}
	got := map[string][2]int{}
	for _, s := range steps {
		v := got[s.Weekday]
		if s.Leg == Warehouse {
			v[0] = s.Volume
		} else {
			v[1] = s.Volume
		}
		got[s.Weekday] = v
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v\nwant %v", got, want)
	}
}
