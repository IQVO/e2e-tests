package main

// Step definitions for features/scheduling_journey.feature: a labour plan meets a published roster, the gap is
// filled by the planner and a VET, the floor shows up and the adherence is judged.
//
// Contexts (all driven black-box, over REST, never through a sibling's Go packages):
//
//	workforce-scheduling  the shift calendar, the work profiles, the roster, the coverage, the flex offers and the
//	                      adherence; it consumes warehouse-planning's LabourPlanCommitted and workforce-management's
//	                      AssociateShiftStarted and publishes everything it decides
//	warehouse-planning    the workload forecast and the labour plan, which names the scheduled shift
//	workforce-management  starts the associates' shifts
//
// Kafka is READ for what the services publish and never written. Every judgement of a message (its type, source,
// data schema, subject, key and version) is internal/schedjourney's, proven offline against the producers' own
// recorded examples; this file only does the I/O and says which message a step is about.

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/claudioed/warehouse-e2e/internal/schedjourney"
)

var (
	workforceSchedulingBaseURL = envOrDefault("WORKFORCE_SCHEDULING_BASE_URL", "http://localhost:8117")
	// The no-show limit workforce-scheduling was started with (env.sh, exported by scripts/04-run-tests.sh): the
	// wait for an absence is derived from it, never typed twice.
	noShowAfterText = envOrDefault("WORKFORCE_SCHEDULING_ATTENDANCE_NO_SHOW_AFTER", "1m")
)

const (
	// sjWait bounds every wait that depends on a consumer and an outbox relay; the no-show wait is derived.
	sjWait = 60 * time.Second
	// sjSlack is what a no-show wait adds to the limit: a sweeper pass, the outbox relay and the broker.
	sjSlack = 90 * time.Second
)

type sjShift struct {
	ID, Code, Date, Site string
	Start, End           time.Time
}

// schedJourneyState is what one scenario remembers: the shifts it declared by label, where each topic ended
// before the first write, the proposal it read, the offer it opened and the version the roster was published at.
type schedJourneyState struct {
	token      string
	marks      map[string]map[int]int64
	shifts     map[string]*sjShift
	proposal   []map[string]any
	offerID    string
	publishedV int64
	site       string
}

func (w *world) schj() *schedJourneyState {
	if w.sj == nil {
		w.sj = &schedJourneyState{marks: map[string]map[int]int64{}, shifts: map[string]*sjShift{}}
	}
	return w.sj
}

// js expands the journey's own token. The run token is fixed for a prepared fleet, but this journey lives in time
// (a shift that starts in minutes, an offer, an absence), so a second invocation against the same fleet must not
// meet the first one's site: <journey> is the tail of the run token plus the second the scenario began.
func (w *world) js(id string) string {
	st := w.schj()
	if st.token == "" {
		st.token = schedjourney.Tail(w.rs("<run>"), 12) + time.Now().UTC().Format("0102150405")
	}
	return strings.ReplaceAll(w.rs(id), "<journey>", st.token)
}

// stepRegistrar is what the registration needs of a scenario context: *godog.ScenarioContext satisfies it, and
// so does the recorder of TestSchedulingJourneyStepsAreAllDefined, which binds the feature's steps offline.
type stepRegistrar interface {
	Step(expr, stepFunc any)
}

func registerSchedulingJourneySteps(sc stepRegistrar, w *world) {
	sc.Step(`^workforce-scheduling, warehouse-planning and workforce-management are healthy$`, w.schedulingContextsAreHealthy)
	sc.Step(`^the journey watches the topics of workforce-scheduling, warehouse-planning and workforce-management$`, w.journeyWatchesTheTopics)

	// the scheduler
	sc.Step(`^site "([^"]*)" has a scheduled shift "([^"]*)" starting in (\d+) minutes and lasting (\d+) hours in workforce-scheduling$`, w.declareShift)
	sc.Step(`^associate "([^"]*)" based at site "([^"]*)" is qualified for "([^"]*)" in workforce-scheduling$`, w.registerQualified)
	sc.Step(`^associate "([^"]*)" based at site "([^"]*)" holds no qualification in workforce-scheduling$`, w.registerUnqualified)
	sc.Step(`^the roster of site "([^"]*)" for the day of shift "([^"]*)" is published in workforce-scheduling with "([^"]*)" on path "([^"]*)"$`, w.publishRoster)
	sc.Step(`^workforce-scheduling published "ShiftScheduled" for shift "([^"]*)" at version (\d+)$`, w.sawShiftScheduled)
	sc.Step(`^workforce-scheduling published "SchedulePublished" for the roster of site "([^"]*)" for the day of shift "([^"]*)" holding (\d+) assignments?$`, w.sawSchedulePublished)
	sc.Step(`^workforce-scheduling published "AssociateScheduled" for "([^"]*)" on path "([^"]*)" in the roster of site "([^"]*)" for the day of shift "([^"]*)"$`, w.sawAssociateScheduled)

	// warehouse-planning
	sc.Step(`^warehouse-planning holds a workload forecast of (\d+) units for site "([^"]*)" on path "([^"]*)" due (\d+) hours into shift "([^"]*)"$`, w.holdForecast)
	sc.Step(`^warehouse-planning commits the labour plan "([^"]*)" of site "([^"]*)" on path "([^"]*)" naming shift "([^"]*)" at (\d+) units an hour on (\d+) stations$`, w.commitLabourPlan)
	sc.Step(`^the labour plan holds (\d+) heads derived from the forecast and takes its window from the scheduled shift$`, w.labourPlanHolds)
	sc.Step(`^warehouse-planning published "LabourPlanCommitted" about "([^"]*)" naming shift "([^"]*)" with (\d+) heads at version (\d+)$`, w.sawLabourPlanCommitted)

	// the coverage, the proposal, the VET
	sc.Step(`^workforce-scheduling eventually shows the coverage of shift "([^"]*)" on path "([^"]*)" requiring (\d+) heads with (\d+) published and a gap of (\d+)$`, w.coverageEventuallyShows)
	sc.Step(`^workforce-scheduling published "CoverageGapDetected" for shift "([^"]*)" on path "([^"]*)" in site "([^"]*)" with a gap of (\d+) of (\d+) required$`, w.sawCoverageGap)
	sc.Step(`^the planner reads the schedule proposal of site "([^"]*)" for the day of shift "([^"]*)" on path "([^"]*)"$`, w.readProposal)
	sc.Step(`^the proposal fills shift "([^"]*)" on path "([^"]*)" with exactly "([^"]*)" in that order and leaves nothing unfilled$`, w.proposalFillsExactly)
	sc.Step(`^the planner applies the first proposed assignment in workforce-scheduling$`, w.applyFirstProposed)
	sc.Step(`^the planner opens a VET of (\d+) heads? on shift "([^"]*)" on path "([^"]*)" at site "([^"]*)" in workforce-scheduling closing when the shift starts$`, w.openVET)
	sc.Step(`^workforce-scheduling published "FlexOfferOpened" for shift "([^"]*)" on path "([^"]*)" in site "([^"]*)" offering (\d+) heads? at version (\d+)$`, w.sawFlexOpened)
	sc.Step(`^associate "([^"]*)" is refused the open flex offer with (\d+) "([^"]*)" in workforce-scheduling$`, w.refusedTheOffer)
	sc.Step(`^associate "([^"]*)" accepts the open flex offer in workforce-scheduling$`, w.acceptTheOffer)
	sc.Step(`^the flex offer is filled with (\d+) heads? accepted$`, w.offerIsFilled)
	sc.Step(`^workforce-scheduling published "FlexOfferAccepted" for shift "([^"]*)" on path "([^"]*)" in site "([^"]*)" with (\d+) heads? accepted at version (\d+)$`, w.sawFlexAccepted)
	sc.Step(`^workforce-scheduling published "FlexOfferClosed" for shift "([^"]*)" on path "([^"]*)" in site "([^"]*)" with reason "([^"]*)" at version (\d+)$`, w.sawFlexClosed)
	sc.Step(`^the coverage of shift "([^"]*)" on path "([^"]*)" in site "([^"]*)" was announced as gaps "([^"]*)" in that order, each at a higher version, the last one the version the read shows$`, w.gapsInOrder)

	// the floor and the adherence
	sc.Step(`^associate "([^"]*)" starts a shift at site "([^"]*)" in workforce-management$`, w.startShift)
	sc.Step(`^workforce-management published "AssociateShiftStarted" for "([^"]*)" at site "([^"]*)"$`, w.sawShiftStarted)
	sc.Step(`^workforce-scheduling eventually shows "([^"]*)" on shift "([^"]*)" as "([^"]*)"$`, w.adherenceEventuallyShows)
	sc.Step(`^workforce-scheduling eventually shows "([^"]*)" on shift "([^"]*)" as "no_show" once the no-show limit has passed$`, w.noShowEventuallyShows)
	sc.Step(`^workforce-scheduling published "ScheduleAdherenceMissed" for "([^"]*)" on shift "([^"]*)" in site "([^"]*)" with outcome "([^"]*)" at version (\d+)$`, w.sawAdherenceMissed)
	sc.Step(`^no "ScheduleAdherenceMissed" was published for "([^"]*)" or "([^"]*)" on shift "([^"]*)" in site "([^"]*)"$`, w.noMissFor)
	sc.Step(`^every message of the journey keeps its producer's contract and its order$`, w.everyMessageKeepsItsContract)
}

// ---------------------------------------------------------------------
// plumbing
// ---------------------------------------------------------------------

func (w *world) schedulingContextsAreHealthy() error {
	for name, base := range map[string]string{
		"workforce-scheduling": workforceSchedulingBaseURL, "warehouse-planning": warehousePlanningBaseURL, "workforce-management": workforceBaseURL,
	} {
		if err := w.doJSON(http.MethodGet, base+"/healthz", nil); err != nil {
			return fmt.Errorf("%s not reachable: %w", name, err)
		}
		if w.last.status != http.StatusOK {
			return fmt.Errorf("%s /healthz returned %d, body=%s", name, w.last.status, w.last.body)
		}
	}
	return nil
}

func (w *world) journeyWatchesTheTopics() error {
	for _, topic := range []string{schedjourney.TopicScheduling, schedjourney.TopicPlanning, schedjourney.TopicWorkforce} {
		ends, err := schedTopicEnds(topic)
		if err != nil {
			return err
		}
		w.schj().marks[topic] = ends
	}
	return nil
}

func (w *world) shiftOf(label string) (*sjShift, error) {
	s := w.schj().shifts[label]
	if s == nil {
		return nil, fmt.Errorf("no shift %q was declared in this scenario", label)
	}
	return s, nil
}

// eventuallyEvents polls the topic from the scenario's mark until check accepts what has been published, or
// sjWait has passed on the wall clock, and reports the last refusal.
func (w *world) eventuallyEvents(topic string, check func([]schedjourney.Event) error) error {
	return schedjourney.Eventually(schedjourney.WallClock{}, sjWait, 500*time.Millisecond, func() error {
		events, err := scanSchedTopic(topic, w.schj().marks[topic])
		if err != nil {
			return err
		}
		return check(events)
	})
}

// sawOne waits for exactly the message a step names (internal/schedjourney.Expect.Judge): the contract's type, the
// subject, the version and the members that must equal what is given. The producer's contract is checked on every
// message of that type and subject, not only on the one that matched.
func (w *world) sawOne(contract, subject string, wantVersion int64, members map[string]any) (schedjourney.Event, error) {
	c, ok := schedjourney.ContractByName(contract)
	if !ok {
		return schedjourney.Event{}, fmt.Errorf("the journey has no contract for %s", contract)
	}
	x := schedjourney.Expect{Contract: c, Subject: subject, Version: wantVersion, Members: members}
	var found schedjourney.Event
	err := w.eventuallyEvents(c.Topic, func(events []schedjourney.Event) (jerr error) {
		found, jerr = x.Judge(events)
		return jerr
	})
	return found, err
}

func (w *world) schedProblemIs(status int, slug string) error {
	return refused(w.last.status, w.last.json(), status, slug)
}

func (w *world) schedulingURL(path string) string { return workforceSchedulingBaseURL + path }

// ---------------------------------------------------------------------
// the scheduler: the shift, the associates, the roster
// ---------------------------------------------------------------------

func (w *world) declareShift(site, label string, minutes, hours int) error {
	site = w.js(site)
	start := schedjourney.ShiftStart(time.Now(), minutes)
	s := &sjShift{Site: site, Code: label + "-" + w.js("<journey>"), Date: start.Format("2006-01-02"), Start: start, End: start.Add(time.Duration(hours) * time.Hour)}
	err := w.doJSON(http.MethodPost, w.schedulingURL("/sites/"+url.PathEscape(site)+"/scheduled-shifts"), map[string]any{
		"code": s.Code, "date": s.Date, "start": start.Format(time.RFC3339), "end": s.End.Format(time.RFC3339),
	})
	if err := w.expectOK2xx(err); err != nil {
		return fmt.Errorf("declare shift %s: %w", label, err)
	}
	s.ID = text(w.last.json(), "scheduled_shift_id")
	if s.ID == "" || text(w.last.json(), "status") != "SCHEDULED" {
		return fmt.Errorf("shift %s answered %s, want a SCHEDULED shift with an id", label, w.last.body)
	}
	w.schj().shifts[label] = s
	w.schj().site = site
	return nil
}

func (w *world) register(associate, site string) error {
	err := w.doJSON(http.MethodPost, w.schedulingURL("/work-profiles"), map[string]any{
		"associate_id": w.js(associate), "home_site": w.js(site), "employment": "EMPLOYEE", "contracted_weekly_minutes": 2400,
	})
	if err := w.expectOK2xx(err); err != nil {
		return fmt.Errorf("register %s: %w", associate, err)
	}
	return nil
}

func (w *world) registerQualified(associate, site, path string) error {
	if err := w.register(associate, site); err != nil {
		return err
	}
	// Held from the day before: workforce-scheduling judges the qualification on the day of the shift.
	err := w.doJSON(http.MethodPost, w.schedulingURL("/work-profiles/"+url.PathEscape(w.js(associate))+"/qualifications"),
		map[string]any{"name": path, "valid_from": time.Now().UTC().AddDate(0, 0, -1).Format("2006-01-02")})
	if err := w.expectOK2xx(err); err != nil {
		return fmt.Errorf("grant %s to %s: %w", path, associate, err)
	}
	return nil
}

func (w *world) registerUnqualified(associate, site string) error { return w.register(associate, site) }

func (w *world) publishRoster(site, label, associate, path string) error {
	s, err := w.shiftOf(label)
	if err != nil {
		return err
	}
	base := "/sites/" + url.PathEscape(w.js(site)) + "/work-schedules"
	period := base + "/" + s.Date + "/" + s.Date
	steps := []struct {
		what, method, path string
		body               any
	}{
		{"open the schedule", http.MethodPost, base, map[string]any{"from": s.Date, "to": s.Date}},
		{"assign " + associate, http.MethodPost, period + "/assignments", map[string]any{"associate_id": w.js(associate), "scheduled_shift_id": s.ID, "intended_path": path}},
		{"publish the schedule", http.MethodPost, period + "/publications", nil},
	}
	for _, st := range steps {
		if err := w.expectOK2xx(w.doJSON(st.method, w.schedulingURL(st.path), st.body)); err != nil {
			return fmt.Errorf("%s: %w", st.what, err)
		}
	}
	v, ok := w.last.json()["version"].(float64)
	if !ok || text(w.last.json(), "status") != "PUBLISHED" {
		return fmt.Errorf("the publication answered %s, want a PUBLISHED schedule with a version", w.last.body)
	}
	w.schj().publishedV = int64(v)
	return nil
}

func (w *world) sawShiftScheduled(label string, version int) error {
	s, err := w.shiftOf(label)
	if err != nil {
		return err
	}
	e, err := w.sawOne("ShiftScheduled", s.ID, int64(version), map[string]any{"scheduled_shift_id": s.ID, "site": s.Site, "shift_code": s.Code})
	if err != nil {
		return err
	}
	for member, want := range map[string]time.Time{"starts_at": s.Start, "ends_at": s.End} {
		got, perr := time.Parse(time.RFC3339, e.Str(member))
		if perr != nil || !got.Equal(want) {
			return fmt.Errorf("ShiftScheduled %s = %q, want the instant %s the shift was declared with", member, e.Str(member), want.Format(time.RFC3339))
		}
	}
	return nil
}

func (w *world) sawSchedulePublished(site, label string, n int) error {
	s, err := w.shiftOf(label)
	if err != nil {
		return err
	}
	_, err = w.sawOne("SchedulePublished", schedjourney.ScheduleSubject(w.js(site), s.Date, s.Date), w.schj().publishedV,
		map[string]any{"site": w.js(site), "from": s.Date, "to": s.Date, "assignment_count": n})
	return err
}

func (w *world) sawAssociateScheduled(associate, path, site, label string) error {
	s, err := w.shiftOf(label)
	if err != nil {
		return err
	}
	// "one AssociateScheduled per assignment follows SchedulePublished at the SAME version"
	_, err = w.sawOne("AssociateScheduled", schedjourney.AssignmentSubject(w.js(site), s.Date, s.Date, w.js(associate)), w.schj().publishedV,
		map[string]any{"scheduled_shift_id": s.ID, "associate_id": w.js(associate), "intended_path": path})
	return err
}

// ---------------------------------------------------------------------
// warehouse-planning: the forecast and the labour plan
// ---------------------------------------------------------------------

func (w *world) holdForecast(units int, site, path string, hoursIn int, label string) error {
	s, err := w.shiftOf(label)
	if err != nil {
		return err
	}
	cpt := s.Start.Add(time.Duration(hoursIn) * time.Hour).Format(time.RFC3339)
	err = w.doJSON(http.MethodPut, warehousePlanningBaseURL+"/workload-forecasts/"+url.PathEscape(w.js(site))+"/"+url.PathEscape(path),
		map[string]any{"buckets": []map[string]any{{"cpt": cpt, "quantity": units}}})
	return w.expectOK2xx(err)
}

// commitLabourPlan names the scheduled shift and sends NEITHER shift_start NOR hours: the shift owns the window
// (warehouse-planning ADR 0029). Its local copy of ShiftScheduled arrives over Kafka, so 422
// scheduled-shift-unknown is the one answer waited out, on the same request, until sjWait.
func (w *world) commitLabourPlan(legacy, site, path, label string, rate, stations int) error {
	s, err := w.shiftOf(label)
	if err != nil {
		return err
	}
	target := warehousePlanningBaseURL + "/labour-plans/" + url.PathEscape(w.js(site)) + "/" + url.PathEscape(w.js(legacy)) + "/" + url.PathEscape(path)
	body := map[string]any{"rate_units_per_hour": rate, "installed_stations": stations, "scheduled_shift_id": s.ID}
	return schedjourney.Eventually(schedjourney.WallClock{}, sjWait, 500*time.Millisecond, func() error {
		if err := w.doJSON(http.MethodPut, target, body); err != nil {
			return err
		}
		if w.last.status == http.StatusUnprocessableEntity && strings.Contains(string(w.last.body), "scheduled-shift-unknown") {
			return errors.New("warehouse-planning has not read the ShiftScheduled of the shift yet (422 scheduled-shift-unknown)")
		}
		return nil
	})
}

func (w *world) labourPlanHolds(heads int) error {
	if w.last.status != http.StatusCreated && w.last.status != http.StatusOK {
		return fmt.Errorf("the labour plan answered %d %s", w.last.status, w.last.body)
	}
	plan := w.last.json()
	if got, _ := plan["planned_heads"].(float64); int(got) != heads || text(plan, "heads_source") != "forecast" {
		return fmt.Errorf("labour plan %v, want %d heads with heads_source forecast", plan, heads)
	}
	if text(plan, "window_source") != "scheduled-shift" {
		return fmt.Errorf("window_source %q, want scheduled-shift (the plan sent no shift_start and no hours)", text(plan, "window_source"))
	}
	return nil
}

func (w *world) sawLabourPlanCommitted(subject, label string, heads, version int) error {
	s, err := w.shiftOf(label)
	if err != nil {
		return err
	}
	e, err := w.sawOne("LabourPlanCommitted", w.js(subject), int64(version), map[string]any{"planned_heads": heads, "scheduled_shift_id": s.ID})
	if err != nil {
		return err
	}
	if got, perr := time.Parse(time.RFC3339, e.Str("shift_start")); perr != nil || !got.Equal(s.Start) {
		return fmt.Errorf("LabourPlanCommitted shift_start = %q, want the scheduled shift's start %s", e.Str("shift_start"), s.Start.Format(time.RFC3339))
	}
	return nil
}

// ---------------------------------------------------------------------
// workforce-scheduling: the coverage, the proposal, the flex offer
// ---------------------------------------------------------------------

func (w *world) coverageEventuallyShows(label, path string, required, published, gap int) error {
	s, err := w.shiftOf(label)
	if err != nil {
		return err
	}
	return schedjourney.Eventually(schedjourney.WallClock{}, sjWait, 500*time.Millisecond, func() error {
		if err := w.doJSON(http.MethodGet, w.schedulingURL("/coverage/"+s.ID+"/"+url.PathEscape(path)), nil); err != nil {
			return err
		}
		if w.last.status != http.StatusOK {
			return fmt.Errorf("GET /coverage/%s/%s answered %d %s", label, path, w.last.status, w.last.body)
		}
		row := w.last.json()
		got := func(k string) int { v, _ := row[k].(float64); return int(v) }
		if got("required_heads") != required || got("published_heads") != published || got("gap_heads") != gap {
			return fmt.Errorf("coverage requires %d, published %d, gap %d; want %d, %d, %d", got("required_heads"), got("published_heads"), got("gap_heads"), required, published, gap)
		}
		return nil
	})
}

func (w *world) sawCoverageGap(label, path, site string, gap, required int) error {
	s, err := w.shiftOf(label)
	if err != nil {
		return err
	}
	_, err = w.sawOne("CoverageGapDetected", schedjourney.CoverageSubject(w.js(site), s.ID, path), 0, map[string]any{
		"site": w.js(site), "scheduled_shift_id": s.ID, "path_id": path, "required_heads": required, "published_heads": required - gap, "gap_heads": gap})
	return err
}

func (w *world) readProposal(site, label, path string) error {
	s, err := w.shiftOf(label)
	if err != nil {
		return err
	}
	q := url.Values{"from": {s.Date}, "to": {s.Date}, "path": {path}}
	if err := w.expectOK2xx(w.doJSON(http.MethodGet, w.schedulingURL("/sites/"+url.PathEscape(w.js(site))+"/schedule-proposals?"+q.Encode()), nil)); err != nil {
		return fmt.Errorf("schedule proposal: %w", err)
	}
	body := w.last.json()
	w.schj().proposal = nil
	for _, p := range anyList(body["proposed"]) {
		if m, ok := p.(map[string]any); ok {
			w.schj().proposal = append(w.schj().proposal, m)
		}
	}
	if unfilled := anyList(body["unfilled"]); len(unfilled) != 0 {
		return fmt.Errorf("the proposal left gaps open: %v", unfilled)
	}
	return nil
}

func anyList(v any) []any { l, _ := v.([]any); return l }

func (w *world) proposalFillsExactly(label, path, want string) error {
	s, err := w.shiftOf(label)
	if err != nil {
		return err
	}
	var got []string
	for _, p := range w.schj().proposal {
		if text(p, "scheduled_shift_id") != s.ID || text(p, "intended_path") != path {
			return fmt.Errorf("the proposal names %v, want only shift %s on path %s", p, label, path)
		}
		got = append(got, text(p, "associate_id"))
	}
	var wantIDs []string
	for _, id := range strings.Split(want, ",") {
		wantIDs = append(wantIDs, w.js(strings.TrimSpace(id)))
	}
	if strings.Join(got, ",") != strings.Join(wantIDs, ",") {
		return fmt.Errorf("the proposal fills with %v, want %v in that order (fewest minutes in the window, then associate id)", got, wantIDs)
	}
	return nil
}

// applyFirstProposed is what the contract tells the planner to do with an entry: the body of the assignment
// call is the entry's own associate, shift and path.
func (w *world) applyFirstProposed() error {
	st := w.schj()
	if len(st.proposal) == 0 {
		return errors.New("there is no proposal to apply: the step before read an empty one")
	}
	e := st.proposal[0]
	var shift *sjShift
	for _, s := range st.shifts {
		if s.ID == text(e, "scheduled_shift_id") {
			shift = s
		}
	}
	if shift == nil {
		return fmt.Errorf("the proposal names a shift this scenario did not declare: %v", e)
	}
	path := "/sites/" + url.PathEscape(shift.Site) + "/work-schedules/" + shift.Date + "/" + shift.Date + "/assignments"
	return w.expectOK2xx(w.doJSON(http.MethodPost, w.schedulingURL(path), map[string]any{
		"associate_id": text(e, "associate_id"), "scheduled_shift_id": text(e, "scheduled_shift_id"), "intended_path": text(e, "intended_path")}))
}

func (w *world) openVET(heads int, label, path, site string) error {
	s, err := w.shiftOf(label)
	if err != nil {
		return err
	}
	err = w.doJSON(http.MethodPost, w.schedulingURL("/sites/"+url.PathEscape(w.js(site))+"/flex-offers"), map[string]any{
		"scheduled_shift_id": s.ID, "path": path, "kind": "VET", "heads_offered": heads,
		"opens_at": time.Now().UTC().Truncate(time.Minute).Format(time.RFC3339), "closes_at": s.Start.Format(time.RFC3339), "reason_code": "UNDERSTAFFED",
	})
	if err := w.expectOK2xx(err); err != nil {
		return fmt.Errorf("open the VET: %w", err)
	}
	w.schj().offerID = text(w.last.json(), "id")
	if w.schj().offerID == "" || text(w.last.json(), "state") != "OPEN" {
		return fmt.Errorf("the VET answered %s, want an OPEN offer with an id", w.last.body)
	}
	return nil
}

func (w *world) sawFlexOpened(label, path, site string, heads, version int) error {
	s, err := w.shiftOf(label)
	if err != nil {
		return err
	}
	_, err = w.sawOne("FlexOfferOpened", schedjourney.FlexSubject(w.js(site), s.ID, path), int64(version), map[string]any{
		"flex_offer_id": w.schj().offerID, "kind": "VET", "heads_offered": heads, "heads_accepted": 0, "path": path})
	return err
}

func (w *world) refusedTheOffer(associate string, status int, slug string) error {
	err := w.doJSON(http.MethodPost, w.schedulingURL("/flex-offers/"+url.PathEscape(w.schj().offerID)+"/acceptances"), map[string]any{"associate_id": w.js(associate)})
	if err != nil {
		return err
	}
	if err := w.schedProblemIs(status, slug); err != nil {
		return fmt.Errorf("%s accepting the offer: %w", associate, err)
	}
	if err := w.doJSON(http.MethodGet, w.schedulingURL("/flex-offers/"+url.PathEscape(w.schj().offerID)), nil); err != nil {
		return err
	}
	if got, _ := w.last.json()["heads_accepted"].(float64); got != 0 || text(w.last.json(), "state") != "OPEN" {
		return fmt.Errorf("a refused acceptance changed the offer: %s", w.last.body)
	}
	return nil
}

func (w *world) acceptTheOffer(associate string) error {
	err := w.doJSON(http.MethodPost, w.schedulingURL("/flex-offers/"+url.PathEscape(w.schj().offerID)+"/acceptances"), map[string]any{"associate_id": w.js(associate)})
	return w.expectOK2xx(err)
}

func (w *world) offerIsFilled(heads int) error {
	o := w.last.json()
	if got, _ := o["heads_accepted"].(float64); int(got) != heads || text(o, "state") != "FILLED" || text(o, "close_reason") != "FILLED" {
		return fmt.Errorf("the offer after the acceptance is %s, want FILLED with %d head(s)", w.last.body, heads)
	}
	if replayed, _ := o["replayed"].(bool); replayed {
		return errors.New("the acceptance was a replay: the head was already held")
	}
	return nil
}

func (w *world) sawFlexAccepted(label, path, site string, heads, version int) error {
	s, err := w.shiftOf(label)
	if err != nil {
		return err
	}
	_, err = w.sawOne("FlexOfferAccepted", schedjourney.FlexSubject(w.js(site), s.ID, path), int64(version), map[string]any{
		"flex_offer_id": w.schj().offerID, "heads_accepted": heads, "path": path})
	return err
}

func (w *world) sawFlexClosed(label, path, site, reason string, version int) error {
	s, err := w.shiftOf(label)
	if err != nil {
		return err
	}
	_, err = w.sawOne("FlexOfferClosed", schedjourney.FlexSubject(w.js(site), s.ID, path), int64(version), map[string]any{
		"flex_offer_id": w.schj().offerID, "reason": reason, "path": path})
	return err
}

func (w *world) gapsInOrder(label, path, site, gaps string) error {
	s, err := w.shiftOf(label)
	if err != nil {
		return err
	}
	var want []int64
	for _, g := range strings.Split(gaps, ",") {
		var n int64
		if _, err := fmt.Sscan(strings.TrimSpace(g), &n); err != nil {
			return fmt.Errorf("gaps %q: %w", gaps, err)
		}
		want = append(want, n)
	}
	c, _ := schedjourney.ContractByName("CoverageGapDetected")
	subject := schedjourney.CoverageSubject(w.js(site), s.ID, path)
	var last int64
	if err := w.eventuallyEvents(c.Topic, func(events []schedjourney.Event) error {
		var gerr error
		last, gerr = schedjourney.GapsInOrder(events, c.Type, subject, want)
		return gerr
	}); err != nil {
		return err
	}
	if err := w.doJSON(http.MethodGet, w.schedulingURL("/coverage/"+s.ID+"/"+url.PathEscape(path)), nil); err != nil {
		return err
	}
	if got, _ := w.last.json()["version"].(float64); int64(got) != last {
		return fmt.Errorf("the last announcement carries version %d, the coverage read shows version %v: a consumer keeping the highest version would hold a different row than the service", last, w.last.json()["version"])
	}
	return nil
}

// ---------------------------------------------------------------------
// the floor and the adherence
// ---------------------------------------------------------------------

func (w *world) startShift(associate, site string) error {
	err := w.doJSON(http.MethodPost, workforceBaseURL+"/associates/"+url.PathEscape(w.js(associate))+"/shift-starts",
		map[string]any{"certifications": []string{"pick"}, "siteCode": w.js(site)})
	if err := w.expectOK2xx(err); err != nil {
		return fmt.Errorf("start the shift of %s: %w", associate, err)
	}
	return nil
}

func (w *world) sawShiftStarted(associate, site string) error {
	id := w.js(associate)
	_, err := w.sawOne("AssociateShiftStarted", id, 0, map[string]any{"associate_id": id, "site_code": w.js(site)})
	return err
}

func (w *world) adherenceOf(associate, label string) (map[string]any, error) {
	s, err := w.shiftOf(label)
	if err != nil {
		return nil, err
	}
	if err := w.doJSON(http.MethodGet, w.schedulingURL("/adherence/"+s.ID+"/"+url.PathEscape(w.js(associate))), nil); err != nil {
		return nil, err
	}
	if w.last.status != http.StatusOK {
		return nil, fmt.Errorf("GET /adherence/%s/%s answered %d %s", label, associate, w.last.status, w.last.body)
	}
	return w.last.json(), nil
}

func (w *world) adherenceEventuallyShows(associate, label, status string) error {
	return schedjourney.Eventually(schedjourney.WallClock{}, sjWait, 500*time.Millisecond, func() error {
		row, err := w.adherenceOf(associate, label)
		if err != nil {
			return err
		}
		if text(row, "status") != status {
			return fmt.Errorf("adherence of %s is %q, want %q", associate, text(row, "status"), status)
		}
		if status == "on_time" && text(row, "started_at") == "" {
			return fmt.Errorf("adherence of %s is on_time without the start it was judged by: %v", associate, row)
		}
		return nil
	})
}

func (w *world) noShowEventuallyShows(associate, label string) error {
	s, err := w.shiftOf(label)
	if err != nil {
		return err
	}
	limit, err := time.ParseDuration(noShowAfterText)
	if err != nil {
		return fmt.Errorf("WORKFORCE_SCHEDULING_ATTENDANCE_NO_SHOW_AFTER=%q: %w", noShowAfterText, err)
	}
	wait := schedjourney.NoShowWait(time.Now(), s.Start, limit, sjSlack)
	return schedjourney.Eventually(schedjourney.WallClock{}, wait, time.Second, func() error {
		row, err := w.adherenceOf(associate, label)
		if err != nil {
			return err
		}
		if text(row, "status") != "no_show" {
			return fmt.Errorf("adherence of %s is %q, want no_show (the shift started %s, the limit is %s)", associate, text(row, "status"), s.Start.Format(time.RFC3339), limit)
		}
		return nil
	})
}

func (w *world) sawAdherenceMissed(associate, label, site, outcome string, version int) error {
	s, err := w.shiftOf(label)
	if err != nil {
		return err
	}
	_, err = w.sawOne("ScheduleAdherenceMissed", schedjourney.AdherenceSubject(w.js(site), s.ID, w.js(associate)), int64(version), map[string]any{
		"site": w.js(site), "scheduled_shift_id": s.ID, "associate_id": w.js(associate), "outcome": outcome})
	return err
}

func (w *world) noMissFor(a, b, label, site string) error {
	s, err := w.shiftOf(label)
	if err != nil {
		return err
	}
	c, _ := schedjourney.ContractByName("ScheduleAdherenceMissed")
	events, err := scanSchedTopic(c.Topic, w.schj().marks[c.Topic])
	if err != nil {
		return err
	}
	for _, who := range []string{a, b} {
		if got := schedjourney.Find(events, c.Type, schedjourney.AdherenceSubject(w.js(site), s.ID, w.js(who))); len(got) != 0 {
			return fmt.Errorf("%d ScheduleAdherenceMissed about %s, who came on time: %+v", len(got), who, got[0].Data)
		}
	}
	return nil
}

// everyMessageKeepsItsContract is the catch-all: every message of a journey type the three topics carried
// since the marks, about this journey's site, shift or associates, passes its producer's contract (the key is
// the subject, the schema and the source are the producer's, a version is a whole number from 1), and the
// versions of one subject never go backwards inside a partition.
func (w *world) everyMessageKeepsItsContract() error {
	st := w.schj()
	mine := func(e schedjourney.Event) bool {
		if strings.Contains(e.Subject, st.token) || e.Str("site") == st.site || e.Str("site_code") == st.site {
			return true
		}
		for _, s := range st.shifts {
			if e.Subject == s.ID {
				return true
			}
		}
		return false
	}
	checked := 0
	for _, topic := range []string{schedjourney.TopicScheduling, schedjourney.TopicPlanning, schedjourney.TopicWorkforce} {
		events, err := scanSchedTopic(topic, st.marks[topic])
		if err != nil {
			return err
		}
		n, err := schedjourney.Audit(events, topic, mine)
		if err != nil {
			return err
		}
		checked += n
	}
	if checked == 0 {
		return errors.New("the catch-all found no message of the journey on the three topics: it would pass on nothing")
	}
	return nil
}
