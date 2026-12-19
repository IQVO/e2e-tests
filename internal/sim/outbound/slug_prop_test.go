package outbound

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/warehouse-e2e/internal/sim"
)

// FuzzSlug: Slug never panics on any body; a non-empty slug comes from a JSON object: it is its `code`
// when that is set, else the part of its `type` after the last slash (so it holds no slash and ends that
// type).
func FuzzSlug(f *testing.F) {
	f.Add([]byte(`{"type":"https://errors.dock-scheduling.warehouse-systems.dev/unknown-door"}`))
	f.Add([]byte(`{"code":"package-not-found","type":"about:blank"}`))
	f.Add([]byte(`{"type":"plain"}`))
	f.Add([]byte(`{"type":"ends/"}`))
	f.Add([]byte(`[]`))
	f.Add([]byte(``))
	f.Add([]byte(`{"code":1}`))
	f.Fuzz(func(t *testing.T, body []byte) {
		got := Slug(sim.Resp{Status: 422, Body: body})
		if got == "" {
			return
		}
		var p struct {
			Type string `json:"type"`
			Code string `json:"code"`
		}
		if err := json.Unmarshal(body, &p); err != nil {
			t.Fatalf("Slug(%q) = %q from a body that is no problem document (%v)", body, got, err)
		}
		switch {
		case p.Code != "":
			if got != p.Code {
				t.Fatalf("Slug(%q) = %q, want the code %q", body, got, p.Code)
			}
		case strings.Contains(got, "/") || !strings.HasSuffix(p.Type, got):
			t.Fatalf("Slug(%q) = %q, want the last segment of the type %q", body, got, p.Type)
		}
	})
}

// TestSlugProp: for any problem document built from parts, Slug is the code when there is one, else the
// last path segment of the type URI (the whole type when it has no slash); a body that is not JSON has
// no slug.
func TestSlugProp(t *testing.T) {
	seg := rapid.StringMatching(`[a-z0-9-]{0,12}`)
	rapid.Check(t, func(t *rapid.T) {
		slug := seg.Draw(t, "slug")
		code := rapid.SampledFrom([]string{"", "", "package-not-found", "x"}).Draw(t, "code")
		prefix := rapid.SampledFrom([]string{"", "https://errors.outbound-shipping.warehouse-systems.dev/", "/problems/", "a/b/c/"}).Draw(t, "prefix")
		doc := map[string]string{"type": prefix + slug, "title": "Refused"}
		if code != "" {
			doc["code"] = code
		}
		body, _ := json.Marshal(doc)
		want := slug
		if code != "" {
			want = code
		}
		if got := Slug(sim.Resp{Status: 409, Body: body}); got != want {
			t.Fatalf("Slug(%s) = %q, want %q", body, got, want)
		}
		if got := Slug(sim.Resp{Status: 409, Body: append([]byte("<html>"), body...)}); got != "" {
			t.Fatalf("a body that is not JSON has no slug, got %q", got)
		}
	})
}

// TestCallTransientRetriesExactlyTheLagsProp: over scripted answers, callTransient asks again exactly
// while the answer is one of the given consumer-lag refusals (status AND slug), and returns at once on a
// 2xx (no error) or on anything else (an error naming the status and slug), always with the last answer.
// The wait is bounded by an hour of real time that no run reaches (1ns interval), so the outcome depends
// only on the script.
func TestCallTransientRetriesExactlyTheLagsProp(t *testing.T) {
	lags := []Transient{packageNotFound, unknownDoor}
	answers := []sim.Resp{
		slugProblem(404, "package-not-found"), slugProblem(422, "unknown-door"), slugProblem(404, "package-not-found"),
		slugProblem(422, "package-not-found"), slugProblem(404, "unknown-door"), slugProblem(422, "missing-outbound-ref"),
		{Status: 404, Body: []byte("not found")}, {Status: 0, Body: []byte("dial tcp: refused")},
		{Status: 200, Body: []byte(`{}`)}, {Status: 201, Body: []byte(`{}`)}, {Status: 299},
	}
	rapid.Check(t, func(t *rapid.T) {
		script := rapid.SliceOfN(rapid.SampledFrom(answers), 1, 8).Draw(t, "answers")
		script = append(script, sim.Resp{Status: 204}) // a script that only lags ends well
		calls := 0
		got, err := callTransient(context.Background(), Waits{Timeout: time.Hour, Interval: time.Nanosecond}, "confirm load L", lags, func() sim.Resp {
			calls++
			return script[calls-1]
		})
		wantCalls := len(script)
		for i, a := range script {
			isLag := false
			for _, l := range lags {
				isLag = isLag || (a.Status == l.Status && Slug(a) == l.Slug)
			}
			if !isLag {
				wantCalls = i + 1
				break
			}
		}
		last := script[wantCalls-1]
		if calls != wantCalls || got.Status != last.Status || string(got.Body) != string(last.Body) {
			t.Fatalf("%d calls ending on %d %s, want %d calls ending on %d %s", calls, got.Status, got.Body, wantCalls, last.Status, last.Body)
		}
		switch {
		case last.OK() && err != nil:
			t.Fatalf("a 2xx must end the call without error, got %v", err)
		case !last.OK() && err == nil:
			t.Fatalf("answer %d %s must be refused", last.Status, last.Body)
		case !last.OK() && last.Status != 0 && !strings.Contains(err.Error(), fmt.Sprintf("confirm load L -> %d %s", last.Status, Slug(last))):
			t.Fatalf("refusal %q must name the call, status and slug", err)
		case last.Status == 0 && !strings.Contains(err.Error(), "transport error"):
			t.Fatalf("refusal %q must say transport error", err)
		}
	})
}

// slugProblem is the answer of a fleet service refusing with a problem document of that slug.
func slugProblem(status int, slug string) sim.Resp {
	return sim.Resp{Status: status, Body: []byte(`{"type":"https://errors.outbound-shipping.warehouse-systems.dev/` + slug + `","title":"Refused"}`)}
}
