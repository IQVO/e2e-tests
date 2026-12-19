package week

import (
	"context"
	"fmt"
	"time"
)

// Runner plays one step. The real one starts the simulator's script; tests replace it.
type Runner interface {
	Run(ctx context.Context, s Step) (exit int, err error)
}

// Result is what one step did.
type Result struct {
	Step    Step      `json:"step"`
	Exit    int       `json:"exit"`
	Error   string    `json:"error,omitempty"`
	Started time.Time `json:"started"`
	Ended   time.Time `json:"ended"`
	Skipped bool      `json:"skipped,omitempty"`
}

// Passed is true for a step that ran and exited 0.
func (r Result) Passed() bool { return !r.Skipped && r.Error == "" && r.Exit == 0 }

// Report is the week: every step in plan order, and the verdict.
type Report struct {
	WeekID  string   `json:"weekId"`
	Seed    int64    `json:"seed"`
	Results []Result `json:"results"`
	Passed  int      `json:"passed"`
	Failed  int      `json:"failed"`
	Skipped int      `json:"skipped"`
}

// OK says every step of the week ran and passed.
func (r Report) OK() bool { return r.Failed == 0 && r.Skipped == 0 && r.Passed > 0 }

// Execute plays the steps in order. A failed step stops the week unless keepGoing, in which case every
// later step still runs; a step that never ran is reported Skipped, never silently dropped, so a short
// week cannot read as a green one.
func Execute(ctx context.Context, c Config, steps []Step, r Runner, keepGoing bool, now func() time.Time) Report {
	rep := Report{WeekID: c.WeekID, Seed: c.Seed}
	stopped := ""
	for _, s := range steps {
		res := Result{Step: s}
		switch {
		case stopped != "":
			res.Skipped, res.Error = true, stopped
		case ctx.Err() != nil:
			res.Skipped, res.Error = true, "interrupted: "+ctx.Err().Error()
			stopped = res.Error
		default:
			res.Started = now()
			exit, err := r.Run(ctx, s)
			res.Ended, res.Exit = now(), exit
			if err != nil {
				res.Error = err.Error()
			}
			if !res.Passed() && !keepGoing {
				stopped = fmt.Sprintf("an earlier step failed (day %d %s)", s.Day, s.Leg)
			}
		}
		switch {
		case res.Skipped:
			rep.Skipped++
		case res.Passed():
			rep.Passed++
		default:
			rep.Failed++
		}
		rep.Results = append(rep.Results, res)
	}
	return rep
}
