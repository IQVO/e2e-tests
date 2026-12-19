// Command week plays a simulated week: for each day a warehouse-day (the building SIM1) and a retail-day
// (storefront -> network node -> AUS3 floor -> doorstep), back to back, with the volume of a weekday, so
// orders flow through the WMS and the WES for a week. It drives the two existing scripts and adds nothing
// to what they write: scripts/07-run-warehouse-day.sh and scripts/11-run-retail-day.sh.
//
//	go run ./cmd/week -dry-run                  # print the plan, touch nothing
//	go run ./cmd/week                           # WRITES to the cluster: 7 warehouse days + 7 retail days
//	go run ./cmd/week -legs warehouse -days 3   # the building alone, three days
//
// Exit: 0 every step passed; 1 a step failed or was skipped; 2 usage, or the preflight refused the run.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/claudioed/warehouse-e2e/internal/week"
)

const (
	warehouseScript = "scripts/07-run-warehouse-day.sh"
	networkScript   = "scripts/11-run-retail-day.sh"
)

// The seams main_test.go replaces: starting a script and the clock.
var (
	newRunner = func(logDir string, stdout io.Writer) week.Runner { return &scriptRunner{logDir: logDir, out: stdout} }
	now       = time.Now
)

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }

type options struct {
	days, orders, shoppers          *int
	firstDay, legs, weekID, mode    *string
	reportDir                       *string
	seed                            *int64
	dayDuration                     *time.Duration
	keepGoing, dryRun, skipPre, asJ *bool
}

func parseFlags(fs *flag.FlagSet) *options {
	o := &options{}
	o.days = fs.Int("days", 7, "simulated days in the week (1..28)")
	o.firstDay = fs.String("first-day", "mon", "the weekday day 1 plays (mon..sun): it sets each day's volume")
	o.legs = fs.String("legs", "warehouse,network", "what each day runs, in order: warehouse (SIM1 building), network (retail-day: storefront to doorstep)")
	o.weekID = fs.String("week-id", "", "3-6 upper-case letters or digits stamped on every run id (default W + the clock)")
	o.seed = fs.Int64("seed", 0, "the week's seed; every run's seed is derived from it (0 = one from the clock, printed in the report)")
	o.orders = fs.Int("orders", 100, "warehouse-day orders on a base day; each weekday scales it")
	o.shoppers = fs.Int("shoppers", 8, "retail-day shoppers on a base day; each weekday scales it (floor 5)")
	o.dayDuration = fs.Duration("day-duration", 8*time.Minute, "wall length of one warehouse-day")
	o.mode = fs.String("network-mode", "start-now", "start-now: play each retail-day now and wait for its purchase orders (retail-day -start-now); window: sleep until the release window opens (-wait-for-window; a day then takes up to a calendar day)")
	o.keepGoing = fs.Bool("keep-going", false, "play every step even after one fails (the week still fails)")
	o.dryRun = fs.Bool("dry-run", false, "print the plan and exit; touches nothing")
	o.skipPre = fs.Bool("skip-preflight", false, "do not run retail-day's read-only preflight before the first step")
	o.asJ = fs.Bool("json", false, "print the plan (-dry-run) or the report as JSON")
	o.reportDir = fs.String("report-dir", "run", "where week-<id>.json and the per-step logs are written")
	return o
}

func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("week", flag.ContinueOnError)
	fs.SetOutput(stderr)
	o := parseFlags(fs)
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "week: unexpected argument %q\n", fs.Arg(0))
		return 2
	}
	cfg, err := o.config()
	if err != nil {
		fmt.Fprintf(stderr, "week: %v\n", err)
		return 2
	}
	steps, err := week.Plan(cfg)
	if err != nil {
		fmt.Fprintf(stderr, "week: %v\n", err)
		return 2
	}
	if *o.dryRun {
		printPlan(stdout, cfg, steps, *o.asJ)
		return 0
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	logDir := filepath.Join(*o.reportDir, "week-"+cfg.WeekID)
	if err := os.MkdirAll(logDir, 0o755); err != nil {
		fmt.Fprintf(stderr, "week: %v\n", err)
		return 2
	}
	r := newRunner(logDir, stdout)
	if hasLeg(cfg.Legs, week.Network) && !*o.skipPre {
		fmt.Fprintf(stdout, "== preflight (read-only): %s --preflight\n", networkScript)
		if code, err := r.Run(ctx, week.Step{Day: 0, Weekday: "preflight", Leg: week.Network, RunID: "PREFLIGHT", Args: []string{"--preflight"}}); err != nil || code != 0 {
			fmt.Fprintf(stderr, "week: preflight failed (exit %d, %v): nothing was written\n", code, err)
			return 2
		}
	}
	fmt.Fprintf(stdout, "== week %s seed %d: %d steps\n", cfg.WeekID, cfg.Seed, len(steps))
	rep := week.Execute(ctx, cfg, steps, r, *o.keepGoing, now)
	path := filepath.Join(*o.reportDir, "week-"+cfg.WeekID+".json")
	if err := writeReport(path, rep); err != nil {
		fmt.Fprintf(stderr, "week: %v\n", err)
	}
	printReport(stdout, rep, path, *o.asJ)
	if rep.OK() {
		return 0
	}
	return 1
}

func (o *options) config() (week.Config, error) {
	wd, err := week.ParseWeekday(*o.firstDay)
	if err != nil {
		return week.Config{}, err
	}
	legs, err := week.ParseLegs(*o.legs)
	if err != nil {
		return week.Config{}, err
	}
	c := week.Config{WeekID: *o.weekID, Seed: *o.seed, Days: *o.days, FirstDay: wd, Legs: legs,
		BaseOrders: *o.orders, BaseShoppers: *o.shoppers, DayDuration: *o.dayDuration}
	if c.WeekID == "" {
		c.WeekID = "W" + strings.ToUpper(strconv.FormatInt(now().Unix()%46656, 36)) // 3 base-36 digits
	}
	if c.Seed == 0 {
		c.Seed = now().Unix() % 1_000_000
		if c.Seed == 0 {
			c.Seed = 1
		}
	}
	switch *o.mode {
	case "start-now":
		c.NetworkArgs = []string{"-start-now"}
	case "window":
		c.NetworkArgs = []string{"-wait-for-window", "-max-wait", "36h"}
	default:
		return c, fmt.Errorf("network-mode %q: want start-now or window", *o.mode)
	}
	return c, nil
}

func hasLeg(legs []week.Leg, l week.Leg) bool {
	for _, x := range legs {
		if x == l {
			return true
		}
	}
	return false
}

// scriptRunner starts the leg's script from the repository root and tees its output to the console and to
// the step's own log file.
type scriptRunner struct {
	logDir string
	out    io.Writer
}

func (r *scriptRunner) Run(ctx context.Context, s week.Step) (int, error) {
	script := warehouseScript
	if s.Leg == week.Network {
		script = networkScript
	}
	logf, err := os.Create(filepath.Join(r.logDir, fmt.Sprintf("%02d-%s-%s.log", s.Day, s.Leg, s.RunID)))
	if err != nil {
		return 0, err
	}
	defer logf.Close()
	fmt.Fprintf(r.out, "== day %d %s %s: bash %s %s\n", s.Day, s.Weekday, s.Leg, script, strings.Join(s.Args, " "))
	cmd := exec.CommandContext(ctx, "bash", append([]string{script}, s.Args...)...)
	w := io.MultiWriter(r.out, logf)
	cmd.Stdout, cmd.Stderr = w, w
	if err := cmd.Run(); err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			return ee.ExitCode(), nil
		}
		return 0, err
	}
	return 0, nil
}

func printPlan(w io.Writer, c week.Config, steps []week.Step, asJSON bool) {
	if asJSON {
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		_ = enc.Encode(map[string]any{"weekId": c.WeekID, "seed": c.Seed, "steps": steps})
		return
	}
	fmt.Fprintf(w, "week %s seed %d: %d days, %d steps (nothing was run)\n", c.WeekID, c.Seed, c.Days, len(steps))
	for _, s := range steps {
		unit := "orders"
		if s.Leg == week.Network {
			unit = "shoppers"
		}
		fmt.Fprintf(w, "  day %d %-9s %-9s %-8s %3d %-8s %s\n", s.Day, s.Weekday, s.Leg, s.RunID, s.Volume, unit, strings.Join(s.Args, " "))
	}
}

func printReport(w io.Writer, r week.Report, path string, asJSON bool) {
	if asJSON {
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		_ = enc.Encode(r)
		return
	}
	for _, res := range r.Results {
		state := "PASS"
		switch {
		case res.Skipped:
			state = "SKIP"
		case !res.Passed():
			state = "FAIL"
		}
		extra := ""
		if res.Error != "" {
			extra = " (" + res.Error + ")"
		} else if res.Exit != 0 {
			extra = fmt.Sprintf(" (exit %d)", res.Exit)
		}
		fmt.Fprintf(w, "%s  day %d %-9s %-9s %s%s\n", state, res.Step.Day, res.Step.Weekday, res.Step.Leg, res.Step.RunID, extra)
	}
	verdict := "PASSED"
	if !r.OK() {
		verdict = "FAILED"
	}
	fmt.Fprintf(w, "week %s %s: %d passed, %d failed, %d skipped; report %s\n", r.WeekID, verdict, r.Passed, r.Failed, r.Skipped, path)
}

func writeReport(path string, r week.Report) error {
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(b, '\n'), 0o644)
}
