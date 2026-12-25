package main

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
)

// The scheduled shift of these scenarios: a UUIDv7 string, opaque to the day.
const sampleScheduledShift = "0194f3c2-7b1a-7c3e-8a5d-1234567890ab"

// scheduledPlan is warehouse-planning's answer to a labour plan that named a scheduled shift: the
// id echoed after shift_id, and window_source (caller: the sim sends shift_start and hours).
func scheduledPlan(status, heads int, id, windowSource string) answer {
	body := fmt.Sprintf(`{"site_id":"SIM1","shift_id":"S","path_id":"PICK","planned_heads":%d,"rate_units_per_hour":60,"hours":8,"installed_stations":6,"heads_source":"forecast","scheduled_shift_id":%q,"window_source":%q,"version":1,"warnings":[]}`, heads, id, windowSource)
	return answer{status, body}
}

func problem(status int, slug string) answer {
	return answer{status, fmt.Sprintf(`{"type":"https://problems.warehouse-planning/%s","status":%d}`, slug, status)}
}

// scheduledSim is plannerSim with the scenario's scheduled shift.
func scheduledSim(t *testing.T, f *fakeServices, id string) *sim {
	t.Helper()
	s := plannerSim(t, f)
	s.scheduled = scheduledShiftFromConfig(config{scheduledShiftID: id})
	return s
}

func labourPlanPuts(s *sim, f *fakeServices) []map[string]any {
	return requestsTo(f, http.MethodPut, "/warehouse-planning/labour-plans/SIM1/"+s.shiftID()+"/PICK")
}

func keysOf(m map[string]any) []string {
	var ks []string
	for k := range m {
		ks = append(ks, k)
	}
	slices.Sort(ks)
	return ks
}

// TestLegacyDayNeverSendsTheScheduledShift: a scenario without a scheduled shift (no
// -scheduled-shift-id) sends the labour plan it always sent, member for member, and no other
// request of the planner's morning carries the key either.
func TestLegacyDayNeverSendsTheScheduledShift(t *testing.T) {
	f := plannerFake([]answer{labourPlan(http.StatusCreated, 1, "forecast")}, []answer{proposalOf(1, "labour-plan")})
	s := plannerSim(t, f)
	if s.scheduled != nil {
		t.Fatalf("a config without scheduledShiftID built the scheduled shift %+v", s.scheduled)
	}
	if err := s.planTheDay(t.Context()); err != nil {
		t.Fatal(err)
	}
	plans := labourPlanPuts(s, f)
	if len(plans) != 1 {
		t.Fatalf("labour plan PUTs %v, want one", plans)
	}
	if got, want := keysOf(plans[0]), []string{"hours", "installed_stations", "rate_units_per_hour", "shift_start"}; !slices.Equal(got, want) {
		t.Errorf("legacy labour plan members %v, want exactly %v", got, want)
	}
	assertNoScheduledShiftAnywhere(t, f)
	if len(s.findings) != 0 {
		t.Errorf("findings %v, want none", s.findings)
	}
}

// assertNoScheduledShiftAnywhere: only warehouse-planning's labour plan takes the key. The
// workforce-management shift plan and proposal never carry it, in either spelling.
func assertNoScheduledShiftAnywhere(t *testing.T, f *fakeServices) {
	t.Helper()
	for _, path := range []string{proposalPath, shiftPlanPath} {
		for _, body := range requestsTo(f, http.MethodPost, path) {
			for k := range body {
				if strings.Contains(strings.ToLower(strings.ReplaceAll(k, "_", "")), "scheduledshift") {
					t.Errorf("POST %s carries %q: workforce-management's contract has no such member", path, k)
				}
			}
		}
	}
}

// TestScheduledShiftIsCarriedOnTheLabourPlanAlone: with a scheduled shift the labour plan names it
// next to the legacy shift id (in the path) and still sends its own window, so the plan is the
// legacy one plus the key; the shift plan and the proposal are untouched.
func TestScheduledShiftIsCarriedOnTheLabourPlanAlone(t *testing.T) {
	f := plannerFake([]answer{scheduledPlan(http.StatusCreated, 1, sampleScheduledShift, "caller")}, []answer{proposalOf(1, "labour-plan")})
	s := scheduledSim(t, f, sampleScheduledShift)
	if err := s.planTheDay(t.Context()); err != nil {
		t.Fatal(err)
	}
	plans := labourPlanPuts(s, f)
	if len(plans) != 1 || plans[0]["scheduled_shift_id"] != sampleScheduledShift {
		t.Fatalf("labour plan PUTs %v, want one naming scheduled_shift_id %s", plans, sampleScheduledShift)
	}
	if got, want := keysOf(plans[0]), []string{"hours", "installed_stations", "rate_units_per_hour", "scheduled_shift_id", "shift_start"}; !slices.Equal(got, want) {
		t.Errorf("scheduled labour plan members %v, want exactly %v (heads still derived, the sim's window still sent)", got, want)
	}
	if proposal := requestsTo(f, http.MethodPost, proposalPath); len(proposal) != 1 || len(proposal[0]) != 2 {
		t.Errorf("proposal %v, want exactly siteCode + shiftId", proposal)
	}
	assertNoScheduledShiftAnywhere(t, f)
	if len(s.findings) != 0 || !s.shiftPlanned {
		t.Errorf("findings %v, shift planned %v: want none and a committed plan", s.findings, s.shiftPlanned)
	}
}

// TestScheduledShiftAnswerIsChecked: the answer must echo the id the sim named and say where the
// window came from; either failing is a finding, never an abort.
func TestScheduledShiftAnswerIsChecked(t *testing.T) {
	for _, tc := range []struct {
		name string
		plan answer
		want string
	}{
		{"echoed", scheduledPlan(http.StatusCreated, 1, sampleScheduledShift, "caller"), ""},
		{"window from the shift is also a valid source", scheduledPlan(http.StatusCreated, 1, sampleScheduledShift, "scheduled-shift"), ""},
		{"another shift echoed", scheduledPlan(http.StatusCreated, 1, "0194f3c2-0000-7000-8000-000000000000", "caller"), "answered the labour plan with scheduled_shift_id"},
		{"no echo at all (a service that ignores the key)", labourPlan(http.StatusCreated, 1, "forecast"), "answered the labour plan with scheduled_shift_id"},
		{"no window_source", scheduledPlan(http.StatusCreated, 1, sampleScheduledShift, ""), "window_source"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := plannerFake([]answer{tc.plan}, []answer{proposalOf(1, "labour-plan")})
			s := scheduledSim(t, f, sampleScheduledShift)
			if err := s.planTheDay(t.Context()); err != nil {
				t.Fatalf("an echo that disagrees must not abort the day: %v", err)
			}
			switch {
			case tc.want == "" && len(s.findings) != 0:
				t.Errorf("findings %v, want none", s.findings)
			case tc.want != "" && (len(s.findings) != 1 || !strings.Contains(s.findings[0], tc.want)):
				t.Errorf("findings %v, want one saying %q", s.findings, tc.want)
			}
		})
	}
}

// TestUnknownScheduledShiftIsLagNotAFailure: 422 scheduled-shift-unknown means the shift's event is
// still on its way, so the SAME request is retried until warehouse-planning has the shift.
func TestUnknownScheduledShiftIsLagNotAFailure(t *testing.T) {
	unknown := problem(http.StatusUnprocessableEntity, "scheduled-shift-unknown")
	f := plannerFake([]answer{unknown, unknown, scheduledPlan(http.StatusCreated, 1, sampleScheduledShift, "caller")}, []answer{proposalOf(1, "labour-plan")})
	s := scheduledSim(t, f, sampleScheduledShift)
	if err := s.planTheDay(t.Context()); err != nil {
		t.Fatal(err)
	}
	plans := labourPlanPuts(s, f)
	if len(plans) != 3 {
		t.Fatalf("labour plan PUTs %d, want 3 (two refused by lag, then stored)", len(plans))
	}
	for i, p := range plans {
		if p["scheduled_shift_id"] != sampleScheduledShift {
			t.Errorf("PUT %d dropped the key: %v (lag must not cost the key)", i, p)
		}
	}
	if len(s.findings) != 0 {
		t.Errorf("findings %v, want none: lag is not a finding", s.findings)
	}
}

// TestRefusedScheduledShiftIsAFindingAndTheDayGoesOnWithoutTheKey: a shift that stays unknown past
// the wait, or that warehouse-planning refuses for good, is a finding; the plan is then committed
// without the key (it is never required), and only lag is retried.
func TestRefusedScheduledShiftIsAFindingAndTheDayGoesOnWithoutTheKey(t *testing.T) {
	for _, tc := range []struct {
		name    string
		refusal answer
		slug    string
		retried bool // lag: asked again before giving up
	}{
		{"unknown for good", problem(http.StatusUnprocessableEntity, "scheduled-shift-unknown"), "scheduled-shift-unknown", true},
		{"cancelled", problem(http.StatusConflict, "scheduled-shift-cancelled"), "scheduled-shift-cancelled", false},
		{"another site", problem(http.StatusUnprocessableEntity, "scheduled-shift-site-mismatch"), "scheduled-shift-site-mismatch", false},
		{"window not representable", problem(http.StatusUnprocessableEntity, "scheduled-shift-window-unrepresentable"), "scheduled-shift-window-unrepresentable", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// The refusal answers every keyed ask; the keyless plan gets the legacy answer.
			f := plannerFake(nil, []answer{proposalOf(1, "labour-plan")})
			inner := f.reply
			f.reply = func(r *http.Request) (int, string) {
				if r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/warehouse-planning/labour-plans/") {
					f.mu.Lock()
					_, keyed := f.body[len(f.body)-1]["scheduled_shift_id"]
					f.mu.Unlock()
					if keyed {
						return tc.refusal.status, tc.refusal.body
					}
					return http.StatusCreated, labourPlan(http.StatusCreated, 1, "forecast").body
				}
				return inner(r)
			}
			s := scheduledSim(t, f, sampleScheduledShift)
			if err := s.planTheDay(t.Context()); err != nil {
				t.Fatalf("a refused scheduled shift must not abort the day: %v", err)
			}
			plans := labourPlanPuts(s, f)
			if len(plans) < 2 {
				t.Fatalf("labour plan PUTs %v, want the refused one(s) and the keyless commit", plans)
			}
			last := plans[len(plans)-1]
			if _, keyed := last["scheduled_shift_id"]; keyed {
				t.Errorf("the committed plan %v still names the refused shift", last)
			}
			keyed := len(plans) - 1
			if tc.retried && keyed < 2 {
				t.Errorf("%d keyed asks, want the lag retried before giving up", keyed)
			}
			if !tc.retried && keyed != 1 {
				t.Errorf("%d keyed asks, want exactly one: %s is final, retrying it only hides it", keyed, tc.slug)
			}
			if len(s.findings) != 1 || !strings.Contains(s.findings[0], tc.slug) {
				t.Errorf("findings %v, want exactly one naming %s", s.findings, tc.slug)
			}
			if !s.shiftPlanned {
				t.Error("the shift plan must still be committed")
			}
		})
	}
}

// TestHeadsExceedStationsKeepsTheScheduledShift: the staffed-heads retry is the same plan plus
// planned_heads, so it names the shift too; after a refused shift it is keyless like the plan before.
func TestHeadsExceedStationsKeepsTheScheduledShift(t *testing.T) {
	exceed := problem(http.StatusUnprocessableEntity, "heads-exceed-stations")
	f := plannerFake([]answer{exceed, scheduledPlan(http.StatusCreated, 6, sampleScheduledShift, "caller")}, []answer{proposalOf(6, "labour-plan")})
	s := scheduledSim(t, f, sampleScheduledShift)
	if err := s.planTheDay(t.Context()); err != nil {
		t.Fatal(err)
	}
	plans := labourPlanPuts(s, f)
	if len(plans) != 2 || plans[0]["scheduled_shift_id"] != sampleScheduledShift || plans[1]["scheduled_shift_id"] != sampleScheduledShift || plans[1]["planned_heads"] != 6.0 {
		t.Fatalf("labour plans %v, want two naming the shift, the second with planned_heads 6", plans)
	}
}

func TestScheduledShiftIDIsValidatedBeforeTheDay(t *testing.T) {
	for _, tc := range []struct {
		id   string
		want string // "" = accepted
	}{
		{sampleScheduledShift, ""},
		{strings.Repeat("a", maxScheduledShiftIDLen), ""},
		{strings.Repeat("a", maxScheduledShiftIDLen+1), "at most"},
		{"", "empty"},
		{" " + sampleScheduledShift, "whitespace"},
		{sampleScheduledShift + "\n", "whitespace"},
		{"01\x00ab", "control"},
		{"01\x7fab", "control"},
	} {
		err := validScheduledShiftID(tc.id)
		switch {
		case tc.want == "" && err != nil:
			t.Errorf("id %q refused: %v", tc.id, err)
		case tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)):
			t.Errorf("id %q: error %v, want one saying %q", tc.id, err, tc.want)
		}
	}
	if scheduledShiftFromConfig(config{}) != nil {
		t.Error("no -scheduled-shift-id must be no scheduled shift")
	}
	if got := scheduledShiftFromConfig(config{scheduledShiftID: sampleScheduledShift}); got == nil || got.ID != sampleScheduledShift {
		t.Errorf("scheduled shift %+v, want the configured id", got)
	}
}

// TestLegacyDayDoesNotInterpretScheduledShiftRefusals: without a scheduled shift the labour plan is
// asked once and a refusal is the legacy abort, whatever its slug: no retry, no fallback, no finding.
func TestLegacyDayDoesNotInterpretScheduledShiftRefusals(t *testing.T) {
	f := plannerFake([]answer{problem(http.StatusUnprocessableEntity, "scheduled-shift-unknown")}, []answer{proposalOf(1, "labour-plan")})
	s := plannerSim(t, f)
	if err := s.planTheDay(t.Context()); err == nil || !strings.Contains(err.Error(), "scheduled-shift-unknown") {
		t.Fatalf("the refused labour plan must abort the planning, got %v", err)
	}
	if n := len(labourPlanPuts(s, f)); n != 1 || len(s.findings) != 0 {
		t.Errorf("%d labour plan PUTs and findings %v, want exactly one PUT and no finding", n, s.findings)
	}
}
