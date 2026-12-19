// Package week plans and runs a simulated week: seven back-to-back days, each one a warehouse-day (the
// building SIM1 on its own) and a retail-day (the storefront, the network node and the AUS3 floor), so a
// week of orders flows through the WMS and the WES. A "day" here is one simulator run, not a calendar day.
package week

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// Leg is one of the two simulators a day runs.
type Leg string

const (
	// Warehouse is cmd/warehouse-day: the building SIM1 on its own, orders straight into order-management.
	Warehouse Leg = "warehouse"
	// Network is cmd/retail-day: shoppers, the network node, the AUS3 floor, the dock and the doorstep.
	Network Leg = "network"
)

// Profile is a weekday's demand against the base day (1.0 = the base order or shopper count).
type Profile struct {
	Name      string
	Warehouse float64
	Network   float64
}

// Profiles are indexed by time.Weekday. Assumed shape of an e-commerce week, not measured data: the
// weekend's orders land on Monday, the middle of the week is flat, Friday and Saturday carry the browsing
// peak the network sees, and Sunday is the quiet floor.
var Profiles = [7]Profile{
	time.Sunday:    {"Sunday", 0.60, 0.75},
	time.Monday:    {"Monday", 1.25, 1.00},
	time.Tuesday:   {"Tuesday", 1.00, 0.90},
	time.Wednesday: {"Wednesday", 0.95, 0.90},
	time.Thursday:  {"Thursday", 0.95, 1.00},
	time.Friday:    {"Friday", 1.05, 1.25},
	time.Saturday:  {"Saturday", 0.70, 1.25},
}

// Floors the simulators accept: retail-day wants at least 5 shoppers; a warehouse day below 10 orders
// proves nothing about a floor.
const (
	MinShoppers = 5
	MinOrders   = 10
	maxDays     = 28
)

// runIDPattern is what both simulators accept as a run id (retail-day: ^[A-Z0-9]{3,12}$).
var runIDPattern = regexp.MustCompile(`^[A-Z0-9]{3,6}$`)

// Config is what a week is planned from.
type Config struct {
	WeekID       string        // 3-6 upper-case letters or digits; the legs' run ids are WeekID + leg letter + day number
	Seed         int64         // 0 is refused: a week must be reproducible from what its report prints
	Days         int           // 1..28
	FirstDay     time.Weekday  // the weekday day 1 plays
	Legs         []Leg         // in the order a day runs them
	BaseOrders   int           // warehouse-day orders on a 1.0 day
	BaseShoppers int           // retail-day shoppers on a 1.0 day
	DayDuration  time.Duration // warehouse-day's wall length of one simulated day
	NetworkArgs  []string      // extra retail-day arguments, after the ones the plan sets
}

// Step is one simulator run of the week.
type Step struct {
	Day     int // 1-based
	Weekday string
	Leg     Leg
	RunID   string
	Volume  int // orders (warehouse) or shoppers (network)
	Args    []string
}

// Plan lays the week out: for each day, each leg in order. It is a pure function of the config.
func Plan(c Config) ([]Step, error) {
	if err := c.validate(); err != nil {
		return nil, err
	}
	var steps []Step
	for d := 0; d < c.Days; d++ {
		wd := time.Weekday((int(c.FirstDay) + d) % 7)
		p := Profiles[wd]
		for _, leg := range c.Legs {
			steps = append(steps, c.step(d+1, p, leg))
		}
	}
	return steps, nil
}

func (c Config) step(day int, p Profile, leg Leg) Step {
	s := Step{Day: day, Weekday: p.Name, Leg: leg}
	// The seed of a run is the week's seed moved by the day and the leg, so a re-run of the week repeats it
	// and no two runs of one week share a shelf, a buyer list or an order mix.
	seed := c.Seed + int64(day)*10
	switch leg {
	case Warehouse:
		s.RunID = c.WeekID + "W" + strconv.Itoa(day)
		s.Volume = scale(c.BaseOrders, p.Warehouse, MinOrders)
		s.Args = []string{"-run", s.RunID, "-orders", strconv.Itoa(s.Volume), "-day", c.DayDuration.String(), "-seed", strconv.FormatInt(seed, 10)}
	case Network:
		s.RunID = c.WeekID + "R" + strconv.Itoa(day)
		s.Volume = scale(c.BaseShoppers, p.Network, MinShoppers)
		s.Args = append([]string{"-run-id", s.RunID, "-shoppers", strconv.Itoa(s.Volume), "-seed", strconv.FormatInt(seed+1, 10)}, c.NetworkArgs...)
	}
	return s
}

// scale is base * factor rounded to the nearest whole number, never below floor.
func scale(base int, factor float64, floor int) int {
	n := int(float64(base)*factor + 0.5)
	if n < floor {
		return floor
	}
	return n
}

func (c Config) validate() error {
	switch {
	case !runIDPattern.MatchString(c.WeekID):
		return fmt.Errorf("week id %q: want 3-6 upper-case letters or digits", c.WeekID)
	case c.Seed == 0:
		return fmt.Errorf("seed 0 is refused: a week must be reproducible from its printed seed")
	case c.Days < 1 || c.Days > maxDays:
		return fmt.Errorf("days %d: want 1..%d", c.Days, maxDays)
	case c.FirstDay < time.Sunday || c.FirstDay > time.Saturday:
		return fmt.Errorf("first day %d is not a weekday", int(c.FirstDay))
	case len(c.Legs) == 0:
		return fmt.Errorf("no legs: pick warehouse, network or both")
	case c.BaseOrders < MinOrders:
		return fmt.Errorf("base orders %d: want at least %d", c.BaseOrders, MinOrders)
	case c.BaseShoppers < MinShoppers:
		return fmt.Errorf("base shoppers %d: want at least %d", c.BaseShoppers, MinShoppers)
	case c.DayDuration < time.Minute:
		return fmt.Errorf("day duration %s: want at least 1m", c.DayDuration)
	}
	seen := map[Leg]bool{}
	for _, l := range c.Legs {
		if l != Warehouse && l != Network {
			return fmt.Errorf("leg %q: want %q or %q", l, Warehouse, Network)
		}
		if seen[l] {
			return fmt.Errorf("leg %q listed twice", l)
		}
		seen[l] = true
	}
	return nil
}

// ParseLegs reads "warehouse,network" (any order, no repeats) into legs.
func ParseLegs(s string) ([]Leg, error) {
	var out []Leg
	for _, f := range strings.Split(s, ",") {
		if f = strings.TrimSpace(f); f != "" {
			out = append(out, Leg(f))
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no legs in %q", s)
	}
	return out, nil
}

// ParseWeekday reads "mon", "monday", "Mon" into a weekday.
func ParseWeekday(s string) (time.Weekday, error) {
	s = strings.ToLower(strings.TrimSpace(s))
	for wd, p := range Profiles {
		n := strings.ToLower(p.Name)
		if s == n || (len(s) >= 3 && strings.HasPrefix(n, s)) {
			return time.Weekday(wd), nil
		}
	}
	return 0, fmt.Errorf("weekday %q: want mon..sun", s)
}
