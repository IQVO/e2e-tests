package main

// An offline check of features/scheduling_journey.feature against its step definitions, run with
// E2E_UNIT_ONLY=1 (TestMain then runs the plain tests instead of the whole godog suite against a live fleet):
//
//	E2E_UNIT_ONLY=1 go test -run '^TestSchedulingJourney' -count=1 .      (make scheduling-journey-dry-run)
//
// Every step of the feature must match exactly one definition, every definition of the journey must be used by
// the feature, and the arguments a definition captures must be the ones its function takes: the three ways a
// journey that cannot run here (workforce-scheduling is not released) can still rot unseen.

import (
	"os"
	"reflect"
	"regexp"
	"strings"
	"testing"
)

type recordedStep struct {
	expr *regexp.Regexp
	fn   reflect.Value
	used int
}

type stepRecorder struct{ steps []*recordedStep }

func (r *stepRecorder) Step(expr, stepFunc any) {
	r.steps = append(r.steps, &recordedStep{expr: regexp.MustCompile(expr.(string)), fn: reflect.ValueOf(stepFunc)})
}

var stepKeyword = regexp.MustCompile(`^(Given|When|Then|And|But)\s+(.*\S)\s*$`)

// featureSteps lists the step texts of a feature file in order (keywords removed).
func featureSteps(t *testing.T, path string) []string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, line := range strings.Split(string(raw), "\n") {
		if m := stepKeyword.FindStringSubmatch(strings.TrimSpace(line)); m != nil {
			out = append(out, m[2])
		}
	}
	return out
}

func TestSchedulingJourneyStepsAreAllDefined(t *testing.T) {
	rec := &stepRecorder{}
	registerSchedulingJourneySteps(rec, newWorld())
	steps := featureSteps(t, "features/scheduling_journey.feature")
	if len(steps) < 30 {
		t.Fatalf("read %d steps from the feature, want its whole scenario", len(steps))
	}
	for _, text := range steps {
		var matched []*recordedStep
		for _, d := range rec.steps {
			if d.expr.MatchString(text) {
				matched = append(matched, d)
			}
		}
		switch len(matched) {
		case 0:
			t.Errorf("undefined step: %s", text)
			continue
		case 1:
		default:
			t.Errorf("ambiguous step (%d definitions): %s", len(matched), text)
			continue
		}
		d := matched[0]
		d.used++
		if got, want := len(d.expr.FindStringSubmatch(text))-1, d.fn.Type().NumIn(); got != want {
			t.Errorf("step %q captures %d argument(s), its function takes %d", text, got, want)
		}
	}
	for _, d := range rec.steps {
		if d.used == 0 {
			t.Errorf("dead step definition: %s", d.expr)
		}
	}
}
