package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/claudioed/warehouse-e2e/internal/week"
)

type recorder struct {
	steps []week.Step
	exit  map[string]int
}

func (r *recorder) Run(_ context.Context, s week.Step) (int, error) {
	r.steps = append(r.steps, s)
	return r.exit[s.RunID], nil
}

// withRunner swaps the seams for one test and restores them.
func withRunner(t *testing.T, r *recorder) {
	t.Helper()
	oldR, oldN := newRunner, now
	newRunner = func(string, io.Writer) week.Runner { return r }
	now = func() time.Time { return time.Date(2026, 12, 7, 6, 0, 0, 0, time.UTC) }
	t.Cleanup(func() { newRunner, now = oldR, oldN })
}

func runWeek(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	var out, errb bytes.Buffer
	code := run(append([]string{"-report-dir", t.TempDir()}, args...), &out, &errb)
	return code, out.String(), errb.String()
}

func TestDryRunPrintsThePlanAndRunsNothing(t *testing.T) {
	r := &recorder{}
	withRunner(t, r)
	code, out, _ := runWeek(t, "-dry-run", "-week-id", "AB12", "-seed", "5", "-days", "2")
	if code != 0 || len(r.steps) != 0 {
		t.Fatalf("exit %d, ran %d steps", code, len(r.steps))
	}
	for _, want := range []string{"week AB12 seed 5: 2 days, 4 steps", "AB12W1", "AB12R2", "Tuesday"} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in:\n%s", want, out)
		}
	}
}

func TestDryRunJSONIsTheStepList(t *testing.T) {
	withRunner(t, &recorder{})
	_, out, _ := runWeek(t, "-dry-run", "-json", "-week-id", "AB12", "-seed", "5", "-days", "1")
	var got struct {
		Steps []week.Step `json:"steps"`
	}
	if err := json.Unmarshal([]byte(out), &got); err != nil || len(got.Steps) != 2 {
		t.Fatalf("%v, %d steps\n%s", err, len(got.Steps), out)
	}
}

func TestAGreenWeekExitsZeroAndWritesItsReport(t *testing.T) {
	r := &recorder{}
	withRunner(t, r)
	dir := t.TempDir()
	var out, errb bytes.Buffer
	code := run([]string{"-report-dir", dir, "-week-id", "AB12", "-seed", "5", "-days", "2"}, &out, &errb)
	if code != 0 {
		t.Fatalf("exit %d: %s%s", code, out.String(), errb.String())
	}
	// preflight first, then 2 days x 2 legs
	if len(r.steps) != 5 || r.steps[0].RunID != "PREFLIGHT" {
		t.Fatalf("steps: %+v", r.steps)
	}
	b, err := os.ReadFile(filepath.Join(dir, "week-AB12.json"))
	if err != nil {
		t.Fatal(err)
	}
	var rep week.Report
	if err := json.Unmarshal(b, &rep); err != nil || rep.Passed != 4 || !rep.OK() {
		t.Fatalf("%v %+v", err, rep)
	}
	if !strings.Contains(out.String(), "week AB12 PASSED: 4 passed") {
		t.Errorf("verdict line missing:\n%s", out.String())
	}
}

func TestAFailedPreflightRefusesTheWholeWeekBeforeAnyWrite(t *testing.T) {
	r := &recorder{exit: map[string]int{"PREFLIGHT": 1}}
	withRunner(t, r)
	code, _, errs := runWeek(t, "-week-id", "AB12", "-seed", "5")
	if code != 2 || len(r.steps) != 1 || !strings.Contains(errs, "nothing was written") {
		t.Fatalf("exit %d, steps %d, stderr %q", code, len(r.steps), errs)
	}
}

func TestSkipPreflightAndWarehouseOnlyNeverTouchTheNetworkScript(t *testing.T) {
	r := &recorder{}
	withRunner(t, r)
	if code, _, e := runWeek(t, "-legs", "warehouse", "-week-id", "AB12", "-seed", "5", "-days", "2"); code != 0 {
		t.Fatalf("exit %d %s", code, e)
	}
	for _, s := range r.steps {
		if s.Leg != week.Warehouse {
			t.Errorf("a warehouse-only week ran %s", s.Leg)
		}
	}
	r2 := &recorder{}
	withRunner(t, r2)
	runWeek(t, "-skip-preflight", "-week-id", "AB12", "-seed", "5", "-days", "1")
	for _, s := range r2.steps {
		if s.RunID == "PREFLIGHT" {
			t.Error("-skip-preflight still ran the preflight")
		}
	}
}

func TestAFailedStepFailsTheWeek(t *testing.T) {
	r := &recorder{exit: map[string]int{"AB12R1": 1}}
	withRunner(t, r)
	code, out, _ := runWeek(t, "-week-id", "AB12", "-seed", "5", "-days", "2")
	if code != 1 || !strings.Contains(out, "FAIL  day 1 Monday") || !strings.Contains(out, "SKIP  day 2") {
		t.Fatalf("exit %d\n%s", code, out)
	}
}

func TestNetworkModeSelectsTheRetailDayArguments(t *testing.T) {
	r := &recorder{}
	withRunner(t, r)
	runWeek(t, "-skip-preflight", "-network-mode", "window", "-week-id", "AB12", "-seed", "5", "-days", "1", "-legs", "network")
	if got := strings.Join(r.steps[0].Args, " "); !strings.Contains(got, "-wait-for-window -max-wait 36h") || strings.Contains(got, "-start-now") {
		t.Errorf("window mode args: %s", got)
	}
	r2 := &recorder{}
	withRunner(t, r2)
	runWeek(t, "-skip-preflight", "-week-id", "AB12", "-seed", "5", "-days", "1", "-legs", "network")
	if got := strings.Join(r2.steps[0].Args, " "); !strings.Contains(got, "-start-now") {
		t.Errorf("default mode args: %s", got)
	}
}

func TestUsageErrorsExitTwoWithoutRunningAnything(t *testing.T) {
	for name, args := range map[string][]string{
		"bad weekday": {"-first-day", "funday"},
		"bad leg":     {"-legs", "dock"},
		"bad mode":    {"-network-mode", "later"},
		"bad id":      {"-week-id", "no", "-seed", "5"},
		"stray arg":   {"extra"},
		"bad flag":    {"-nope"},
		"few shop":    {"-shoppers", "2", "-seed", "5", "-week-id", "AB12"},
	} {
		r := &recorder{}
		withRunner(t, r)
		if code, _, _ := runWeek(t, args...); code != 2 || len(r.steps) != 0 {
			t.Errorf("%s: exit %d, ran %d", name, code, len(r.steps))
		}
	}
}

func TestDefaultsFromTheClockAreValidAndPrinted(t *testing.T) {
	withRunner(t, &recorder{})
	code, out, errs := runWeek(t, "-dry-run")
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errs)
	}
	if !strings.Contains(out, "week W") || !strings.Contains(out, "seed ") {
		t.Errorf("the plan prints its week id and seed:\n%s", out)
	}
}

func TestScriptRunnerReportsAnExitCodeNotAnError(t *testing.T) {
	dir := t.TempDir()
	old, _ := os.Getwd()
	if err := os.MkdirAll(filepath.Join(dir, "scripts"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, warehouseScript), []byte("echo \"$@\"; exit 3\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(dir); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chdir(old) })
	var out bytes.Buffer
	r := &scriptRunner{logDir: dir, out: &out}
	code, err := r.Run(context.Background(), week.Step{Day: 1, Weekday: "Monday", Leg: week.Warehouse, RunID: "AB12W1", Args: []string{"-orders", "9"}})
	if err != nil || code != 3 {
		t.Fatalf("code %d err %v", code, err)
	}
	log, _ := os.ReadFile(filepath.Join(dir, "01-warehouse-AB12W1.log"))
	if !strings.Contains(string(log), "-orders 9") || !strings.Contains(out.String(), "-orders 9") {
		t.Errorf("the script's output goes to the console and to its log: %q / %q", log, out.String())
	}
}

// interrupter plays the first step, then sends the process SIGINT, as ctrl-C would; the week's own signal
// context turns it into a cancelled context.
type interrupter struct{ ran int }

func (i *interrupter) Run(ctx context.Context, s week.Step) (int, error) {
	if s.RunID == "PREFLIGHT" {
		return 0, nil
	}
	i.ran++
	if i.ran == 1 {
		_ = syscall.Kill(syscall.Getpid(), syscall.SIGINT)
		<-ctx.Done()
	}
	return 0, nil
}

func TestAnInterruptedWeekExitsOneNotZero(t *testing.T) {
	oldR, oldN := newRunner, now
	i := &interrupter{}
	newRunner = func(string, io.Writer) week.Runner { return i }
	now = func() time.Time { return time.Date(2026, 12, 7, 6, 0, 0, 0, time.UTC) }
	t.Cleanup(func() { newRunner, now = oldR, oldN })
	code, out, _ := runWeek(t, "-week-id", "AB12", "-seed", "5", "-days", "2")
	if code != 1 || !strings.Contains(out, "SKIP") || !strings.Contains(out, "FAILED") {
		t.Fatalf("exit %d\n%s", code, out)
	}
}
