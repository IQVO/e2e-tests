package main

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// schedWorld is the planner's fake and workforce-scheduling's contract fake behind one server, with the order
// every request arrived in (across both), so a test can say the scheduler spoke BEFORE the planner.
type schedWorld struct {
	ws      *wsFake
	planner *fakeServices
	mu      sync.Mutex
	seq     []string
}

func newSchedWorld(t *testing.T, labourPlans []answer) (*schedWorld, *sim) {
	t.Helper()
	w := &schedWorld{ws: newWSFake(), planner: plannerFake(labourPlans, []answer{proposalOf(1, "labour-plan")})}
	srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		w.mu.Lock()
		w.seq = append(w.seq, r.Method+" "+r.URL.Path)
		w.mu.Unlock()
		if strings.HasPrefix(r.URL.Path, "/workforce-scheduling/") {
			w.ws.ServeHTTP(rw, r)
			return
		}
		w.planner.ServeHTTP(rw, r)
	}))
	t.Cleanup(srv.Close)
	s := newSim(config{gateway: srv.URL, runID: "T1", siteCode: "SIM1", cptSiteID: "SIM1", wesPickPath: "pick", seed: 1, schedule: true})
	s.cfg.pickers, s.cfg.flex, s.cfg.packers, s.cfg.slammers, s.cfg.rebinners = 5, 1, 3, 1, 1
	s.cfg.buildingID = "SIM1"
	s.clock = newSimClock(8 * time.Minute)
	// the shift starts at a second that is NOT whole, so a window that forgot to cut it to the minute fails
	// every run, not one in sixty
	s.clock.wallStart = time.Date(2026, 12, 27, 6, 0, 37, 0, time.Local)
	s.orders = []*orderRec{{lines: []orderLinePlan{{sku: "MUG", qty: 6}}}, {lines: []orderLinePlan{{sku: "BOOK", qty: 4}}}}
	s.proposalWait, s.proposalPoll = 250*time.Millisecond, 5*time.Millisecond
	s.staffTheFloor()
	return w, s
}

func (w *schedWorld) firstIndex(prefix string) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	for i, r := range w.seq {
		if strings.HasPrefix(r, prefix) {
			return i
		}
	}
	return -1
}

func (w *schedWorld) lastIndex(prefix string) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	last := -1
	for i, r := range w.seq {
		if strings.HasPrefix(r, prefix) {
			last = i
		}
	}
	return last
}

func keyedPlan(w *schedWorld) answer {
	// the planner answers whatever id the sim named: the fake echoes the first minted id
	w.ws.mu.Lock()
	defer w.ws.mu.Unlock()
	for id := range w.ws.shifts {
		return scheduledPlan(http.StatusCreated, 1, id, "caller")
	}
	return labourPlan(http.StatusCreated, 1, "forecast")
}

// TestLegacyDayNeverCallsWorkforceScheduling: without -schedule the day is the day it always was, and
// workforce-scheduling is not even in the health sweep.
func TestLegacyDayNeverCallsWorkforceScheduling(t *testing.T) {
	f := plannerFake([]answer{labourPlan(http.StatusCreated, 1, "forecast")}, []answer{proposalOf(1, "labour-plan")})
	s := plannerSim(t, f)
	if s.cfg.schedule {
		t.Fatal("a config without -schedule turned the scheduler on")
	}
	if slices.Contains(s.services(), svcScheduling) {
		t.Fatalf("services %v list workforce-scheduling for a day that never calls it", s.services())
	}
	if err := s.planTheDay(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, p := range f.path {
		if strings.HasPrefix(p, "/"+svcScheduling+"/") {
			t.Errorf("the legacy day called %s", p)
		}
	}
}

// TestTheSchedulerSpeaksBeforeThePlannerAndTheLabourPlanCarriesTheMintedShift: the shift id comes from
// workforce-scheduling's answer (never from the sim), the whole scheduler step precedes the forecast PUT, and
// the labour plan names exactly that id next to the legacy shift id, still sending its own window.
func TestTheSchedulerSpeaksBeforeThePlannerAndTheLabourPlanCarriesTheMintedShift(t *testing.T) {
	w, s := newSchedWorld(t, []answer{labourPlan(http.StatusCreated, 1, "forecast")})
	// the planner's fake echoes the id the sim named: swap the canned answer for one built from the minted shift
	if err := s.scheduleTheDay(t.Context()); err != nil {
		t.Fatal(err)
	}
	if s.scheduled == nil || s.scheduled.ID == "" {
		t.Fatalf("no scheduled shift after the scheduler step: %+v findings %v", s.scheduled, s.findings)
	}
	minted := ""
	for id := range w.ws.shifts {
		minted = id
	}
	if s.scheduled.ID != minted {
		t.Fatalf("the sim carries %q, workforce-scheduling minted %q", s.scheduled.ID, minted)
	}
	w.planner = plannerFake([]answer{scheduledPlan(http.StatusCreated, 1, minted, "caller")}, []answer{proposalOf(1, "labour-plan")})
	if err := s.planTheDay(t.Context()); err != nil {
		t.Fatal(err)
	}
	if last, first := w.lastIndex("POST /workforce-scheduling/"), w.firstIndex("PUT /warehouse-planning/"); last < 0 || first < 0 || last > first {
		t.Fatalf("the scheduler's last write is request %d, the planner's first is %d: the scheduler must finish first (%v)", last, first, w.seq)
	}
	plans := requestsTo(w.planner, http.MethodPut, "/warehouse-planning/labour-plans/SIM1/"+s.shiftID()+"/PICK")
	if len(plans) != 1 || plans[0]["scheduled_shift_id"] != minted {
		t.Fatalf("labour plan PUTs %v, want one naming scheduled_shift_id %s (the optional key, exactly as the scenario flag sends it)", plans, minted)
	}
	if len(s.findings) != 0 {
		t.Errorf("findings %v, want none", s.findings)
	}
}

// TestTheShiftIsAWholeMinuteEightHourWindowOnItsOwnLocalDate: what workforce-scheduling accepts (instants
// of whole minutes, the local date the start's own offset gives) and what the labour plan's hours say.
func TestTheShiftIsAWholeMinuteEightHourWindowOnItsOwnLocalDate(t *testing.T) {
	w, s := newSchedWorld(t, nil)
	if err := s.scheduleTheDay(t.Context()); err != nil {
		t.Fatal(err)
	}
	posts := w.ws.calls(http.MethodPost, "/sites/{site}/scheduled-shifts")
	if len(posts) != 1 {
		t.Fatalf("%d shift POSTs, want one", len(posts))
	}
	b := posts[0].Body
	start, err1 := time.Parse(time.RFC3339, b["start"].(string))
	end, err2 := time.Parse(time.RFC3339, b["end"].(string))
	if err1 != nil || err2 != nil {
		t.Fatalf("window %v %v", err1, err2)
	}
	if start.Second() != 0 || end.Second() != 0 || end.Sub(start) != time.Duration(plannedShiftHours)*time.Hour {
		t.Errorf("window %s .. %s, want whole minutes and %.0f hours", start, end, plannedShiftHours)
	}
	if b["date"] != start.Format("2006-01-02") {
		t.Errorf("date %v, want the local date of the start %s", b["date"], start.Format("2006-01-02"))
	}
	if d := s.shiftStart().Sub(start); d < 0 || d >= time.Minute {
		t.Errorf("the shift starts %s before the sim's own shift_start: want within the same minute, so the plan's caller window agrees", d)
	}
	if code, _ := b["code"].(string); code != "DAY-T1" || b["pattern_code"] != nil {
		t.Errorf("code %v pattern_code %v, want a one-off shift DAY-T1 named for the run", b["code"], b["pattern_code"])
	}
	if posts[0].Key == "" {
		t.Error("the shift POST carried no Idempotency-Key")
	}
}

// TestEveryAssociateIsRegisteredQualifiedAssignedAndTheRosterPublishedOnce: the roster is the sim's own floor:
// a profile per associate at the sim's site, a qualification per path it can work (the path id, byte for
// byte), an assignment to the minted shift on its path, one publication.
func TestEveryAssociateIsRegisteredQualifiedAssignedAndTheRosterPublishedOnce(t *testing.T) {
	w, s := newSchedWorld(t, nil)
	if err := s.scheduleTheDay(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(s.findings) != 0 {
		t.Fatalf("findings %v", s.findings)
	}
	want := len(s.associates) // 5 pickers + 3 packers + 1 slam + 1 rebin + 1 flex
	if got := len(w.ws.profiles); got != want {
		t.Errorf("%d profiles, want one per associate (%d)", got, want)
	}
	for _, a := range s.associates {
		p := w.ws.profiles[a.id]
		if p == nil || p.Home != "SIM1" {
			t.Errorf("associate %s: profile %+v, want one based at SIM1", a.id, p)
			continue
		}
		paths := []string{a.path}
		if a.role == roleFlex {
			paths = []string{"PICK", "PACK"}
		}
		for _, path := range paths {
			if _, held := p.Quals[path]; !held {
				t.Errorf("associate %s holds %v, want %q (the path id: workforce-scheduling compares it byte for byte)", a.id, p.Quals, path)
			}
		}
		if len(p.Quals) != len(paths) {
			t.Errorf("associate %s holds %v, want exactly %v", a.id, p.Quals, paths)
		}
	}
	sched := w.ws.schedules["SIM1|"+w.ws.onlyShift().Date+"|"+w.ws.onlyShift().Date]
	if sched == nil || sched.Status != "PUBLISHED" || len(sched.Assign) != want {
		t.Fatalf("schedule %+v, want PUBLISHED with %d assignments", sched, want)
	}
	for _, a := range sched.Assign {
		if a["scheduled_shift_id"] != s.scheduled.ID {
			t.Errorf("assignment %v is not on the minted shift %s", a, s.scheduled.ID)
		}
	}
	if n := len(w.ws.calls(http.MethodPost, "/sites/{site}/work-schedules/{from}/{to}/publications")); n != 1 {
		t.Errorf("%d publications, want one", n)
	}
	// the publication is the LAST write: everything it judges is already in
	if w.lastIndex("POST /workforce-scheduling/sites/SIM1/work-schedules/") < 0 {
		t.Error("no schedule write seen")
	}
	idx := -1
	w.mu.Lock()
	for i, r := range w.seq {
		if strings.HasSuffix(r, "/publications") {
			idx = i
		}
	}
	lastAssign := -1
	for i, r := range w.seq {
		if strings.HasSuffix(r, "/assignments") {
			lastAssign = i
		}
	}
	w.mu.Unlock()
	if idx < lastAssign {
		t.Errorf("the roster was published at request %d, before the last assignment at %d", idx, lastAssign)
	}
}

func (f *wsFake) onlyShift() *wsShift {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, s := range f.shifts {
		return s
	}
	return &wsShift{}
}

// TestASecondRunAddsNoWrite: readiness reads first and writes only the missing link: the same day again finds
// the shift, the profiles, the qualifications, the schedule, every assignment and the publication, and POSTs
// nothing.
func TestASecondRunAddsNoWrite(t *testing.T) {
	w, s := newSchedWorld(t, nil)
	if err := s.scheduleTheDay(t.Context()); err != nil {
		t.Fatal(err)
	}
	first := s.scheduled.ID
	before := w.ws.writes()
	s.scheduled = nil
	if err := s.scheduleTheDay(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := w.ws.writes(); got != before {
		t.Errorf("a second run wrote %d more time(s), want none", got-before)
	}
	if s.scheduled == nil || s.scheduled.ID != first {
		t.Errorf("the second run carries %+v, want the same shift %s", s.scheduled, first)
	}
	if len(s.findings) != 0 {
		t.Errorf("findings %v", s.findings)
	}
}

// TestARefusedShiftIsAFindingAndTheDayGoesOnKeyless: a shift workforce-scheduling will not take stops the
// scheduler step (nothing to roster), is a finding, and the day carries no scheduled_shift_id: the key is
// optional everywhere, so the legacy plan is what is committed.
func TestARefusedShiftIsAFindingAndTheDayGoesOnKeyless(t *testing.T) {
	w, s := newSchedWorld(t, []answer{labourPlan(http.StatusCreated, 1, "forecast")})
	w.ws.failRoute["POST /sites/{site}/scheduled-shifts"] = [2]string{"422", "invalid-window"}
	if err := s.scheduleTheDay(t.Context()); err != nil {
		t.Fatalf("a refused shift must not abort the day: %v", err)
	}
	if s.scheduled != nil {
		t.Fatalf("scheduled shift %+v after a refusal", s.scheduled)
	}
	if len(s.findings) != 1 || !strings.Contains(s.findings[0], "invalid-window") {
		t.Fatalf("findings %v, want exactly one naming invalid-window", s.findings)
	}
	if n := len(w.ws.calls(http.MethodPost, "/work-profiles")); n != 0 {
		t.Errorf("%d profiles registered for a shift that does not exist", n)
	}
	if err := s.planTheDay(t.Context()); err != nil {
		t.Fatal(err)
	}
	plans := requestsTo(w.planner, http.MethodPut, "/warehouse-planning/labour-plans/SIM1/"+s.shiftID()+"/PICK")
	if len(plans) != 1 {
		t.Fatalf("labour plans %v", plans)
	}
	if _, keyed := plans[0]["scheduled_shift_id"]; keyed {
		t.Errorf("the legacy plan %v carries the key", plans[0])
	}
}

// TestARosterRefusalIsAFindingButTheShiftStillGoesOnTheLabourPlan: the shift exists (and was announced), so
// the labour plan may name it; the roster that failed is told as a finding naming the call.
func TestARosterRefusalIsAFindingButTheShiftStillGoesOnTheLabourPlan(t *testing.T) {
	for _, tc := range []struct{ route, status, slug string }{
		{"POST /sites/{site}/work-schedules/{from}/{to}/assignments", "422", "qualification-missing"},
		{"POST /sites/{site}/work-schedules/{from}/{to}/publications", "422", "schedule-not-publishable"},
		{"POST /work-profiles", "503", "temporarily-unavailable"},
	} {
		t.Run(tc.slug, func(t *testing.T) {
			w, s := newSchedWorld(t, nil)
			w.ws.failRoute[tc.route] = [2]string{tc.status, tc.slug}
			if err := s.scheduleTheDay(t.Context()); err != nil {
				t.Fatalf("a roster refusal must not abort the day: %v", err)
			}
			if s.scheduled == nil {
				t.Fatal("the shift exists: the day should still carry it")
			}
			if len(s.findings) == 0 || !strings.Contains(strings.Join(s.findings, "|"), tc.slug) {
				t.Fatalf("findings %v, want one naming %s", s.findings, tc.slug)
			}
		})
	}
}

// TestAMissingRouteFailsAtOnceAndNamesIt: a gateway that does not route workforce-scheduling (its release is
// not deployed) answers a bare 404, which is not a problem document: one finding that names the route, no
// further call, no waiting out a timeout.
func TestAMissingRouteFailsAtOnceAndNamesIt(t *testing.T) {
	w, s := newSchedWorld(t, nil)
	w.ws.missingRoute = true
	start := time.Now()
	if err := s.scheduleTheDay(t.Context()); err != nil {
		t.Fatalf("a missing route must not abort the day: %v", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Errorf("took %s: a missing route is waited out", time.Since(start))
	}
	if s.scheduled != nil {
		t.Errorf("scheduled shift %+v from a service that is not routed", s.scheduled)
	}
	if n := len(w.ws.log); n != 1 {
		t.Errorf("%d calls to a route that is not there, want the first one only", n)
	}
	if len(s.findings) != 1 || !strings.Contains(s.findings[0], "workforce-scheduling") || !strings.Contains(s.findings[0], "not routed") {
		t.Errorf("findings %v, want one saying workforce-scheduling is not routed", s.findings)
	}
}

// TestAShiftThatIsListedButNotMineIsNotTaken: ensuring the shift reads by the run's own code; a cancelled shift
// of the same code is a finding, never a shift to carry.
func TestACancelledShiftOfTheRunsCodeIsNotCarried(t *testing.T) {
	w, s := newSchedWorld(t, nil)
	if err := s.scheduleTheDay(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, sh := range w.ws.shifts {
		sh.Status = "CANCELLED"
	}
	s.scheduled = nil
	s.findings = nil
	if err := s.scheduleTheDay(t.Context()); err != nil {
		t.Fatal(err)
	}
	if s.scheduled != nil {
		t.Errorf("a cancelled shift is carried: %+v", s.scheduled)
	}
	if len(s.findings) != 1 || !strings.Contains(s.findings[0], "cancelled") {
		t.Errorf("findings %v, want one naming the cancelled shift", s.findings)
	}
}

// TestScheduleAndAnExplicitShiftAreMutuallyExclusive: the scheduler mints the shift, so a shift named on the
// command line next to it is a configuration error before any call.
func TestScheduleAndAnExplicitShiftAreMutuallyExclusive(t *testing.T) {
	if err := validateScheduleFlags(config{schedule: true, scheduledShiftID: sampleScheduledShift}); err == nil || !strings.Contains(err.Error(), "scheduled-shift-id") {
		t.Fatalf("err = %v, want a refusal naming -scheduled-shift-id", err)
	}
	for _, c := range []config{{}, {schedule: true}, {scheduledShiftID: sampleScheduledShift}} {
		if err := validateScheduleFlags(c); err != nil {
			t.Errorf("config %+v refused: %v", c, err)
		}
	}
}

// TestTheSchedulerIsInTheHealthSweepAndTheAuditOnlyWhenOn: with -schedule the day needs workforce-scheduling
// healthy and the tap must see its two run-attributable events; without it both are exactly as before.
func TestTheSchedulerIsInTheHealthSweepAndTheAuditOnlyWhenOn(t *testing.T) {
	on := &sim{cfg: config{schedule: true}}
	if !slices.Contains(on.services(), svcScheduling) {
		t.Errorf("services %v with -schedule, want workforce-scheduling in the health sweep", on.services())
	}
	if !slices.Contains(tappedTopicsFor(config{schedule: true}), schedulingEventsTopic) || slices.Contains(tappedTopicsFor(config{}), schedulingEventsTopic) {
		t.Error("the tap must read the scheduling topic exactly when the scheduler is on")
	}
	tap := &eventTap{Counts: map[string]map[string]int{}}
	on.tap, on.slotsImported = tap, 1
	missing, required := on.missingEvents()
	for _, want := range []string{"ShiftScheduled on " + schedulingEventsTopic, "AssociateScheduled on " + schedulingEventsTopic} {
		if !slices.Contains(missing, want) {
			t.Errorf("missing %v does not report %q", missing, want)
		}
	}
	off := &sim{tap: &eventTap{Counts: map[string]map[string]int{}}, slotsImported: 1}
	_, requiredOff := off.missingEvents()
	if required != requiredOff+2 || requiredOff != 28 {
		t.Errorf("required %d with the scheduler and %d without, want 30 and 28", required, requiredOff)
	}
	tap.Counts[schedulingEventsTopic] = map[string]int{"ShiftScheduled": 1, "AssociateScheduled": 13}
	missing, _ = on.missingEvents()
	for _, m := range missing {
		if strings.Contains(m, "ShiftScheduled") || strings.Contains(m, "AssociateScheduled") {
			t.Errorf("%q reported missing although the scheduler's events were seen", m)
		}
	}
}

// TestTheShiftCodeFitsWhatTheSchedulerAccepts: a run id as long as a real one (a UUID with a prefix) must still
// give a code of at most 32 characters, from the alphabet the scheduler accepts.
func TestTheShiftCodeFitsWhatTheSchedulerAccepts(t *testing.T) {
	got := shiftCode("run/with spaces and a-very-long-identifier-0123456789abcdef-0123456789")
	if len(got) != 32 {
		t.Fatalf("code %q is %d characters, want it cut to 32", got, len(got))
	}
	if strings.ContainsAny(got, "/ ") {
		t.Fatalf("code %q keeps a character the scheduler refuses", got)
	}
	if short := shiftCode("r1"); short != "DAY-r1" {
		t.Fatalf("a short run gives %q, want DAY-r1", short)
	}
}
