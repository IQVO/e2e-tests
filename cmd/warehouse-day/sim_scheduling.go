package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
)

// The scheduler's step (-schedule / DAY_SCHEDULE): the scheduler of the day speaks to workforce-scheduling
// BEFORE the planner's morning. It declares the day's shift as a one-off ScheduledShift, registers the sim's
// associates (a work profile at the sim's site and a qualification per path they can work), assigns each to the
// shift on its own path and publishes the roster. The shift id workforce-scheduling mints is the
// scheduled_shift_id the labour plan then carries next to the legacy shift id (scheduled_shift.go: the key is
// optional everywhere and warehouse-planning's local copy of ShiftScheduled may still be on its way, which
// putLabourPlan already waits out).
//
// Like every actor here it is REST-only against the published contract (apis/openapi.yaml of
// workforce-scheduling) and never aborts the day: a refusal is a finding, and a shift that could not be
// scheduled leaves the day exactly the legacy day (no key sent). The step reads before it writes (the shift by
// its run's code, the profile, its qualifications, the schedule and its assignments), so a second run of the
// same day adds no write.

const (
	// svcScheduling is workforce-scheduling's service name: also the gateway path segment (Kong
	// /api/workforce-scheduling) and the metrics prefix.
	svcScheduling = "workforce-scheduling"
	// schedulingEventsTopic is the one topic it publishes the shift calendar, the roster, the coverage and the
	// adherence on.
	schedulingEventsTopic = "warehouse.workforce-scheduling.events"
)

// validateScheduleFlags refuses the combination that has two sources of the shift: the scheduler mints it, so a
// shift id named on the command line next to -schedule is a configuration error before any call.
func validateScheduleFlags(c config) error {
	if c.schedule && c.scheduledShiftID != "" {
		return errors.New("-schedule mints the scheduled shift itself: it cannot be combined with -scheduled-shift-id")
	}
	return nil
}

// services is every context this day calls: the health sweep checks each.
func (s *sim) services() []string {
	if s.cfg.schedule {
		return append(slices.Clone(allServices), svcScheduling)
	}
	return allServices
}

// schedulerEvents are the scheduler's event types the audit requires when the step ran, each attributable to
// this run (the shift's code and every associate id carry the run id). SchedulePublished is not required: its
// subject is site/from/to, shared by every run of the day, so a run cannot be told apart in it.
var schedulerEvents = []struct {
	typ    string
	topics []string
}{
	{"ShiftScheduled", []string{schedulingEventsTopic}},
	{"AssociateScheduled", []string{schedulingEventsTopic}},
}

// notRouted is the answer to a route the gateway does not have: not a problem document of a service.
var errNotRouted = errors.New("workforce-scheduling is not routed: the gateway answered a bare 404 (the release that adds it is not deployed, or its Kong route is missing)")

// problemSlug is the last segment of a problem document's type, "" when the body is not one.
func problemSlug(body []byte) string {
	var p struct {
		Type string `json:"type"`
	}
	if json.Unmarshal(body, &p) != nil || p.Type == "" {
		return ""
	}
	return p.Type[strings.LastIndex(p.Type, "/")+1:]
}

// schedCall is one call to workforce-scheduling. A 404 that is not a problem document is the gateway's
// no-route answer and ends the step at once (errNotRouted); every other answer is the caller's to judge.
func (s *sim) schedCall(ctx context.Context, method, route, path string, body any) (resp, error) {
	r := s.api.Call(ctx, svcScheduling, method, route, path, body)
	if r.Status == http.StatusNotFound && problemSlug(r.Body) == "" {
		return r, errNotRouted
	}
	return r, nil
}

func refusal(what string, r resp) error {
	if r.Status == 0 {
		return fmt.Errorf("%s: %s", what, truncate(string(r.Body), 160))
	}
	slug := problemSlug(r.Body)
	if slug == "" {
		slug = truncate(strings.TrimSpace(string(r.Body)), 120)
	}
	return fmt.Errorf("%s -> %d %s", what, r.Status, slug)
}

// schedulerShift is the day's shift as the scheduler declares it.
type schedulerShift struct {
	ID, Date string
	Start    time.Time
}

// scheduleTheDay is the scheduler's step. It returns an error only when the context ends; everything else is a
// finding.
func (s *sim) scheduleTheDay(ctx context.Context) error {
	shift, err := s.ensureShift(ctx)
	if err != nil {
		s.finding("workforce-scheduling: %v: the day goes on without scheduled_shift_id", err)
		return ctx.Err()
	}
	s.scheduled = &scheduledShift{ID: shift.ID}
	logf("scheduler", "shift %s scheduled at %s (%s, %.0f h): scheduled_shift_id %s", shiftCode(s.cfg.runID), s.cfg.siteCode, shift.Date, plannedShiftHours, shift.ID)
	if err := s.rosterTheFloor(ctx, shift); err != nil {
		s.finding("workforce-scheduling roster: %v: the labour plan still names the shift", err)
	}
	return ctx.Err()
}

// shiftCode is the run's one-off shift code: a pattern the service accepts (letters, digits, '.', '_', '-',
// at most 32, not starting with a separator).
func shiftCode(run string) string {
	var b strings.Builder
	for _, r := range "DAY-" + run {
		switch {
		case r >= '0' && r <= '9', r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r == '.', r == '_', r == '-':
			b.WriteRune(r)
		default:
			b.WriteByte('-')
		}
	}
	out := b.String()
	if len(out) > 32 {
		out = out[:32]
	}
	return out
}

// wholeMinute is t at the start of its minute, in its own zone.
func wholeMinute(t time.Time) time.Time {
	return time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), 0, 0, t.Location())
}

type shiftRow struct {
	ID     string `json:"scheduled_shift_id"`
	Date   string `json:"date"`
	Code   string `json:"code"`
	Status string `json:"status"`
}

// ensureShift finds the run's shift by its code or declares it. The shift is the sim's own shift window
// (shiftStart, whole minutes, plannedShiftHours long) so the labour plan's window and the shift agree.
func (s *sim) ensureShift(ctx context.Context) (schedulerShift, error) {
	start := wholeMinute(s.shiftStart().In(time.Local))
	date := start.Format("2006-01-02")
	code := shiftCode(s.cfg.runID)
	site := url.PathEscape(s.cfg.siteCode)
	listRoute := "/sites/{site}/scheduled-shifts"
	listPath := "/sites/" + site + "/scheduled-shifts?code=" + url.QueryEscape(code) + "&from=" + date + "&to=" + date

	find := func() (*shiftRow, error) {
		r, err := s.schedCall(ctx, http.MethodGet, listRoute, listPath, nil)
		if err != nil {
			return nil, err
		}
		if !r.OK() {
			return nil, refusal("GET "+listRoute, r)
		}
		var page struct {
			Items []shiftRow `json:"items"`
		}
		if err := r.Decode(&page); err != nil {
			return nil, err
		}
		for i := range page.Items {
			if page.Items[i].Code == code && page.Items[i].Date == date {
				return &page.Items[i], nil
			}
		}
		return nil, nil
	}
	use := func(row *shiftRow) (schedulerShift, error) {
		if row.Status == "CANCELLED" {
			return schedulerShift{}, fmt.Errorf("the shift %s of this run is cancelled", code)
		}
		if err := validScheduledShiftID(row.ID); err != nil {
			return schedulerShift{}, err
		}
		return schedulerShift{ID: row.ID, Date: date, Start: start}, nil
	}
	row, err := find()
	if err != nil {
		return schedulerShift{}, err
	}
	if row != nil {
		return use(row)
	}
	r, err := s.schedCall(ctx, http.MethodPost, listRoute, "/sites/"+site+"/scheduled-shifts", map[string]any{
		"code": code, "date": date, "start": start.Format(time.RFC3339), "end": start.Add(time.Duration(plannedShiftHours * float64(time.Hour))).Format(time.RFC3339),
	})
	if err != nil {
		return schedulerShift{}, err
	}
	switch {
	case r.Status == http.StatusCreated:
		var made shiftRow
		if err := r.Decode(&made); err != nil {
			return schedulerShift{}, err
		}
		return use(&made)
	case r.Status == http.StatusConflict && problemSlug(r.Body) == "shift-already-scheduled":
		// lost a race with another run of the same code: read what is there
		if row, err = find(); err == nil && row != nil {
			return use(row)
		}
	}
	return schedulerShift{}, refusal("POST "+listRoute, r)
}

// pathsOf is every process path the associate can work: the paths whose required capability is among its
// certifications, in the catalogue's order (a flex associate holds PICK and PACK).
func pathsOf(a *associate) []string {
	var out []string
	for _, p := range processPaths {
		if slices.Contains(a.certs, p.capability) {
			out = append(out, p.id)
		}
	}
	if len(out) == 0 {
		out = append(out, a.path)
	}
	return out
}

type scheduleView struct {
	Status      string `json:"status"`
	Assignments []struct {
		AssociateID string `json:"associate_id"`
		ShiftID     string `json:"scheduled_shift_id"`
	} `json:"assignments"`
}

// rosterTheFloor registers the associates and publishes the roster of the shift's day.
func (s *sim) rosterTheFloor(ctx context.Context, shift schedulerShift) error {
	for _, a := range s.associates {
		if err := s.ensureWorker(ctx, a, shift.Date); err != nil {
			return err
		}
	}
	site := url.PathEscape(s.cfg.siteCode)
	base := "/sites/" + site + "/work-schedules/" + shift.Date + "/" + shift.Date
	view, err := s.ensureSchedule(ctx, site, shift.Date, base)
	if err != nil {
		return err
	}
	has := map[string]bool{}
	for _, as := range view.Assignments {
		has[as.AssociateID+"|"+as.ShiftID] = true
	}
	for _, a := range s.associates {
		if has[a.id+"|"+shift.ID] {
			continue
		}
		r, err := s.schedCall(ctx, http.MethodPost, "/sites/{site}/work-schedules/{from}/{to}/assignments", base+"/assignments",
			map[string]any{"associate_id": a.id, "scheduled_shift_id": shift.ID, "intended_path": a.path})
		if err != nil {
			return err
		}
		if !r.OK() && !(r.Status == http.StatusConflict && problemSlug(r.Body) == "already-assigned") {
			return refusal("assign "+a.id+" to "+a.path, r)
		}
	}
	if view.Status == "PUBLISHED" {
		return nil // an amendment of a published roster was announced by the assignment itself
	}
	r, err := s.schedCall(ctx, http.MethodPost, "/sites/{site}/work-schedules/{from}/{to}/publications", base+"/publications", nil)
	if err != nil {
		return err
	}
	if !r.OK() && !(r.Status == http.StatusConflict && problemSlug(r.Body) == "schedule-already-published") {
		return refusal("publish the roster", r)
	}
	logf("scheduler", "roster of %s published: %d associates on %s", shift.Date, len(s.associates), shiftCode(s.cfg.runID))
	return nil
}

// ensureSchedule reads the one-day schedule of the shift's date, opening it when there is none.
func (s *sim) ensureSchedule(ctx context.Context, site, date, base string) (scheduleView, error) {
	const route = "/sites/{site}/work-schedules/{from}/{to}"
	read := func() (scheduleView, resp, error) {
		r, err := s.schedCall(ctx, http.MethodGet, route, base, nil)
		var v scheduleView
		if err == nil && r.OK() {
			err = r.Decode(&v)
		}
		return v, r, err
	}
	v, r, err := read()
	if err != nil {
		return v, err
	}
	if r.OK() {
		return v, nil
	}
	if r.Status != http.StatusNotFound {
		return v, refusal("GET "+route, r)
	}
	r, err = s.schedCall(ctx, http.MethodPost, "/sites/{site}/work-schedules", "/sites/"+site+"/work-schedules", map[string]any{"from": date, "to": date})
	if err != nil {
		return v, err
	}
	if !r.OK() && !(r.Status == http.StatusConflict && problemSlug(r.Body) == "schedule-exists") {
		return v, refusal("open the schedule of "+date, r)
	}
	if v, r, err = read(); err != nil || !r.OK() {
		if err == nil {
			err = refusal("GET "+route, r)
		}
		return v, err
	}
	return v, nil
}

// ensureWorker registers the associate at the sim's site and grants a qualification named like each path it
// can work, valid from the day of the shift (workforce-scheduling compares the name byte for byte with the
// intended path, and judges it on the day of the shift).
func (s *sim) ensureWorker(ctx context.Context, a *associate, date string) error {
	id := url.PathEscape(a.id)
	r, err := s.schedCall(ctx, http.MethodGet, "/work-profiles/{associate_id}", "/work-profiles/"+id, nil)
	if err != nil {
		return err
	}
	held := map[string]bool{}
	switch {
	case r.OK():
		var p struct {
			Quals []struct {
				Name string `json:"name"`
			} `json:"qualifications"`
		}
		if err := r.Decode(&p); err != nil {
			return err
		}
		for _, q := range p.Quals {
			held[q.Name] = true
		}
	case r.Status == http.StatusNotFound:
		r, err = s.schedCall(ctx, http.MethodPost, "/work-profiles", "/work-profiles", map[string]any{
			"associate_id": a.id, "home_site": s.cfg.siteCode, "employment": "EMPLOYEE", "contracted_weekly_minutes": 2400,
		})
		if err != nil {
			return err
		}
		if !r.OK() && !(r.Status == http.StatusConflict && problemSlug(r.Body) == "profile-exists") {
			return refusal("register "+a.id, r)
		}
	default:
		return refusal("GET /work-profiles/{associate_id}", r)
	}
	for _, path := range pathsOf(a) {
		if held[path] {
			continue
		}
		r, err := s.schedCall(ctx, http.MethodPost, "/work-profiles/{associate_id}/qualifications", "/work-profiles/"+id+"/qualifications",
			map[string]any{"name": path, "valid_from": date})
		if err != nil {
			return err
		}
		if !r.OK() && !(r.Status == http.StatusConflict && problemSlug(r.Body) == "no-change") {
			return refusal("grant "+path+" to "+a.id, r)
		}
	}
	return nil
}
