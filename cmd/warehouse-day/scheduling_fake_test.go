package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"
)

// wsFake is a contract fake of workforce-scheduling: the slice of apis/openapi.yaml the scheduler's step uses
// (scheduled shifts, work profiles and qualifications, the work schedule with its assignments and its
// publication), with the real problem slugs and the rules the step relies on (a body that is not the contract is
// a 4xx, every POST needs an Idempotency-Key, an assignment needs the qualification of its intended path on the
// day, a published schedule cannot be published again). It keeps its state behind one lock and records every
// request, so a test can assert what the sim sent and in which order. Lag is a countdown, never a sleep.
type wsFake struct {
	mu        sync.Mutex
	next      int
	shifts    map[string]*wsShift // id -> shift
	profiles  map[string]*wsProfile
	schedules map[string]*wsSchedule // "site|from|to"
	log       []wsCall

	// failRoute turns the first match of "METHOD /templated/path" into this answer (status, slug).
	failRoute map[string][2]string
	// missingRoute makes every call answer the gateway's bare no-route 404.
	missingRoute bool
	// shiftListLag: the first n list reads of the shifts answer an empty page although the shift exists.
	shiftListLag int
}

type wsCall struct {
	Method, Route string
	Body          map[string]any
	Key           string
}

type wsShift struct {
	ID, Site, Date, Code, Start, End, Status string
}

type wsProfile struct {
	ID, Home string
	Quals    map[string][2]string // name -> valid_from, valid_until
}

type wsSchedule struct {
	Site, From, To, Status string
	Assign                 []map[string]any
}

func newWSFake() *wsFake {
	return &wsFake{shifts: map[string]*wsShift{}, profiles: map[string]*wsProfile{}, schedules: map[string]*wsSchedule{}, failRoute: map[string][2]string{}}
}

var wsCodePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,31}$`)

func (f *wsFake) problem(w http.ResponseWriter, status int, slug string) {
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	_, _ = fmt.Fprintf(w, `{"type":"https://errors.workforce-scheduling.warehouse-systems.dev/%s","title":%q,"status":%d}`, slug, slug, status)
}

func (f *wsFake) reply(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// ServeHTTP routes /workforce-scheduling/... (the gateway shape the tests configure).
func (f *wsFake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	raw, _ := io.ReadAll(r.Body)
	var body map[string]any
	_ = json.Unmarshal(raw, &body)
	path := strings.TrimPrefix(r.URL.Path, "/workforce-scheduling")
	route := wsRoute(path)
	f.log = append(f.log, wsCall{Method: r.Method, Route: route, Body: body, Key: r.Header.Get("Idempotency-Key")})
	if f.missingRoute {
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, `{"message":"no Route matched with those values"}`)
		return
	}
	if fail, ok := f.failRoute[r.Method+" "+route]; ok {
		delete(f.failRoute, r.Method+" "+route)
		status := 0
		_, _ = fmt.Sscan(fail[0], &status)
		f.problem(w, status, fail[1])
		return
	}
	if r.Method == http.MethodPost && r.Header.Get("Idempotency-Key") == "" {
		f.problem(w, http.StatusBadRequest, "idempotency-key-required")
		return
	}
	seg := strings.Split(strings.Trim(path, "/"), "/")
	switch {
	case r.Method == http.MethodGet && path == "/healthz":
		f.reply(w, 200, map[string]string{"status": "ok"})
	case len(seg) == 3 && seg[0] == "sites" && seg[2] == "scheduled-shifts":
		f.shiftsRoute(w, r, seg[1], body)
	case path == "/work-profiles" && r.Method == http.MethodPost:
		f.registerProfile(w, body)
	case len(seg) == 2 && seg[0] == "work-profiles" && r.Method == http.MethodGet:
		f.getProfile(w, seg[1])
	case len(seg) == 3 && seg[0] == "work-profiles" && seg[2] == "qualifications" && r.Method == http.MethodPost:
		f.grant(w, seg[1], body)
	case len(seg) == 3 && seg[0] == "sites" && seg[2] == "work-schedules" && r.Method == http.MethodPost:
		f.openSchedule(w, seg[1], body)
	case len(seg) == 5 && seg[0] == "sites" && seg[2] == "work-schedules" && r.Method == http.MethodGet:
		f.getSchedule(w, seg[1], seg[3], seg[4])
	case len(seg) == 6 && seg[0] == "sites" && seg[2] == "work-schedules" && seg[5] == "assignments" && r.Method == http.MethodPost:
		f.assign(w, seg[1], seg[3], seg[4], body)
	case len(seg) == 6 && seg[0] == "sites" && seg[2] == "work-schedules" && seg[5] == "publications" && r.Method == http.MethodPost:
		f.publish(w, seg[1], seg[3], seg[4])
	default:
		f.problem(w, http.StatusNotFound, "not-found")
	}
}

// wsRoute templates a concrete path the way the sim's statistics do.
func wsRoute(path string) string {
	seg := strings.Split(strings.Trim(path, "/"), "/")
	switch {
	case len(seg) == 3 && seg[0] == "sites":
		return "/sites/{site}/" + seg[2]
	case len(seg) == 2 && seg[0] == "work-profiles":
		return "/work-profiles/{associate_id}"
	case len(seg) == 3 && seg[0] == "work-profiles":
		return "/work-profiles/{associate_id}/" + seg[2]
	case len(seg) == 5 && seg[0] == "sites":
		return "/sites/{site}/work-schedules/{from}/{to}"
	case len(seg) == 6 && seg[0] == "sites":
		return "/sites/{site}/work-schedules/{from}/{to}/" + seg[5]
	}
	return path
}

func (f *wsFake) mint() string {
	f.next++
	return fmt.Sprintf("0194f3c2-7b1a-7c3e-8a5d-%012d", f.next)
}

func (f *wsFake) shiftsRoute(w http.ResponseWriter, r *http.Request, site string, body map[string]any) {
	if r.Method == http.MethodGet {
		if f.shiftListLag > 0 {
			f.shiftListLag--
			f.reply(w, 200, map[string]any{"items": []any{}})
			return
		}
		items := []any{}
		ids := make([]string, 0, len(f.shifts))
		for id := range f.shifts {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		for _, id := range ids {
			s := f.shifts[id]
			if s.Site == site && (r.URL.Query().Get("code") == "" || r.URL.Query().Get("code") == s.Code) {
				items = append(items, s.json())
			}
		}
		f.reply(w, 200, map[string]any{"items": items})
		return
	}
	code, _ := body["code"].(string)
	date, _ := body["date"].(string)
	start, _ := body["start"].(string)
	end, _ := body["end"].(string)
	st, err1 := time.Parse(time.RFC3339, start)
	en, err2 := time.Parse(time.RFC3339, end)
	switch {
	case !wsCodePattern.MatchString(code):
		f.problem(w, 422, "invalid-shift-code")
		return
	case err1 != nil || err2 != nil || st.Second() != 0 || en.Second() != 0 || !en.After(st):
		f.problem(w, 422, "invalid-window")
		return
	case date != st.Format("2006-01-02"):
		f.problem(w, 422, "invalid-local-date")
		return
	}
	for _, s := range f.shifts {
		if s.Site == site && s.Date == date && s.Code == code {
			f.problem(w, 409, "shift-already-scheduled")
			return
		}
	}
	s := &wsShift{ID: f.mint(), Site: site, Date: date, Code: code, Start: start, End: end, Status: "SCHEDULED"}
	f.shifts[s.ID] = s
	f.reply(w, 201, s.json())
}

func (s *wsShift) json() map[string]any {
	return map[string]any{"scheduled_shift_id": s.ID, "site": s.Site, "date": s.Date, "code": s.Code, "start": s.Start,
		"end": s.End, "breaks": []any{}, "status": s.Status, "version": 1}
}

func (f *wsFake) registerProfile(w http.ResponseWriter, body map[string]any) {
	id, _ := body["associate_id"].(string)
	home, _ := body["home_site"].(string)
	if id == "" || home == "" || body["employment"] != "EMPLOYEE" {
		f.problem(w, 422, "invalid-profile")
		return
	}
	if _, ok := f.profiles[id]; ok {
		f.problem(w, 409, "profile-exists")
		return
	}
	f.profiles[id] = &wsProfile{ID: id, Home: home, Quals: map[string][2]string{}}
	f.reply(w, 201, f.profiles[id].json())
}

func (p *wsProfile) json() map[string]any {
	quals := []any{}
	names := make([]string, 0, len(p.Quals))
	for n := range p.Quals {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		quals = append(quals, map[string]any{"name": n, "valid_from": p.Quals[n][0]})
	}
	return map[string]any{"associate_id": p.ID, "home_site": p.Home, "employment": "EMPLOYEE", "contracted_weekly_minutes": 2400, "qualifications": quals, "version": 1}
}

func (f *wsFake) getProfile(w http.ResponseWriter, id string) {
	p, ok := f.profiles[id]
	if !ok {
		f.problem(w, 404, "profile-not-found")
		return
	}
	f.reply(w, 200, p.json())
}

func (f *wsFake) grant(w http.ResponseWriter, id string, body map[string]any) {
	p, ok := f.profiles[id]
	if !ok {
		f.problem(w, 404, "profile-not-found")
		return
	}
	name, _ := body["name"].(string)
	from, _ := body["valid_from"].(string)
	if name == "" || from == "" {
		f.problem(w, 422, "invalid-qualification")
		return
	}
	if old, held := p.Quals[name]; held && old[0] == from {
		f.problem(w, 409, "no-change")
		return
	}
	p.Quals[name] = [2]string{from, ""}
	f.reply(w, 201, p.json())
}

func (f *wsFake) openSchedule(w http.ResponseWriter, site string, body map[string]any) {
	from, _ := body["from"].(string)
	to, _ := body["to"].(string)
	if from == "" || to == "" || to < from {
		f.problem(w, 422, "invalid-period")
		return
	}
	key := site + "|" + from + "|" + to
	if _, ok := f.schedules[key]; ok {
		f.problem(w, 409, "schedule-exists")
		return
	}
	f.schedules[key] = &wsSchedule{Site: site, From: from, To: to, Status: "DRAFT"}
	f.reply(w, 201, f.schedules[key].json())
}

func (s *wsSchedule) json() map[string]any {
	a := s.Assign
	if a == nil {
		a = []map[string]any{}
	}
	return map[string]any{"site": s.Site, "from": s.From, "to": s.To, "status": s.Status, "version": 1 + len(s.Assign),
		"assignment_count": len(s.Assign), "assignments": a}
}

func (f *wsFake) getSchedule(w http.ResponseWriter, site, from, to string) {
	s, ok := f.schedules[site+"|"+from+"|"+to]
	if !ok {
		f.problem(w, 404, "not-found")
		return
	}
	f.reply(w, 200, s.json())
}

func (f *wsFake) assign(w http.ResponseWriter, site, from, to string, body map[string]any) {
	s, ok := f.schedules[site+"|"+from+"|"+to]
	if !ok {
		f.problem(w, 404, "not-found")
		return
	}
	who, _ := body["associate_id"].(string)
	shiftID, _ := body["scheduled_shift_id"].(string)
	path, _ := body["intended_path"].(string)
	shift, ok := f.shifts[shiftID]
	switch {
	case !ok:
		f.problem(w, 404, "not-found")
		return
	case shift.Site != site:
		f.problem(w, 422, "shift-outside-site")
		return
	}
	p, ok := f.profiles[who]
	switch {
	case !ok:
		f.problem(w, 422, "no-work-profile")
		return
	case p.Home != site:
		f.problem(w, 422, "home-site-mismatch")
		return
	}
	if q, held := p.Quals[path]; !held || q[0] > shift.Date {
		f.problem(w, 422, "qualification-missing")
		return
	}
	for _, a := range s.Assign {
		if a["associate_id"] == who && a["scheduled_shift_id"] == shiftID {
			f.problem(w, 409, "already-assigned")
			return
		}
	}
	a := map[string]any{"associate_id": who, "scheduled_shift_id": shiftID, "intended_path": path, "schedule_version": 1 + len(s.Assign)}
	s.Assign = append(s.Assign, a)
	f.reply(w, 201, a)
}

func (f *wsFake) publish(w http.ResponseWriter, site, from, to string) {
	s, ok := f.schedules[site+"|"+from+"|"+to]
	if !ok {
		f.problem(w, 404, "not-found")
		return
	}
	if s.Status == "PUBLISHED" {
		f.problem(w, 409, "schedule-already-published")
		return
	}
	s.Status = "PUBLISHED"
	f.reply(w, 200, s.json())
}

// posts counts the writes the fake saw.
func (f *wsFake) writes() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.log {
		if c.Method != http.MethodGet {
			n++
		}
	}
	return n
}

func (f *wsFake) calls(method, route string) []wsCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []wsCall
	for _, c := range f.log {
		if c.Method == method && c.Route == route {
			out = append(out, c)
		}
	}
	return out
}
