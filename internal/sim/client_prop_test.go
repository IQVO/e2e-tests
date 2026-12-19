package sim

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"pgregory.net/rapid"
)

// TestRespOKProp: a Resp is OK exactly for the 2xx statuses (checked over 0..999 with the 199/200/299/300
// boundaries drawn often).
func TestRespOKProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		status := rapid.OneOf(rapid.SampledFrom([]int{0, 199, 200, 201, 299, 300}), rapid.IntRange(0, 999)).Draw(t, "status")
		if got, want := (Resp{Status: status}).OK(), status/100 == 2; got != want {
			t.Fatalf("Resp{%d}.OK() = %v, want %v", status, got, want)
		}
	})
}

// clientSeen is what the server saw of one request.
type clientSeen struct {
	method, path, contentType, accept, key, body string
}

// TestCallWithSendsTheContractHeadersProp: for any method, body (or none) and extra headers, the request
// that reaches the service carries Accept: application/json always, Content-Type: application/json and
// the JSON body exactly when there is a body, an Idempotency-Key exactly on POST and PATCH (a fresh 32-hex
// one per call unless extra names one, which wins), every extra header, and is recorded once in the
// statistics under "<service> <METHOD> <route without its method>".
func TestCallWithSendsTheContractHeadersProp(t *testing.T) {
	var mu sync.Mutex
	var seen []clientSeen
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		seen = append(seen, clientSeen{r.Method, r.URL.Path, r.Header.Get("Content-Type"), r.Header.Get("Accept"), r.Header.Get("Idempotency-Key") + "|" + r.Header.Get("X-Extra"), string(b)})
		mu.Unlock()
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()
	rapid.Check(t, func(t *rapid.T) {
		stats := NewCallStats()
		c := NewClient(map[string]string{"svc": srv.URL + "/api/svc"}, stats)
		method := rapid.SampledFrom([]string{http.MethodGet, http.MethodPost, http.MethodPatch, http.MethodPut, http.MethodDelete}).Draw(t, "method")
		var body any
		if rapid.Bool().Draw(t, "hasBody") {
			body = map[string]int{"qty": rapid.IntRange(0, 9).Draw(t, "qty")}
		}
		extra := map[string]string{}
		if rapid.Bool().Draw(t, "extraKey") {
			extra["Idempotency-Key"] = "caller-key"
		}
		if rapid.Bool().Draw(t, "extraHeader") {
			extra["X-Extra"] = "yes"
		}
		route := rapid.SampledFrom([]string{"/things/{id}", method + " /things/{id}"}).Draw(t, "route")
		mu.Lock()
		seen = nil
		mu.Unlock()
		r := c.CallWith(context.Background(), "svc", method, route, "/things/7", body, extra)
		if r.Status != http.StatusAccepted || !r.OK() {
			t.Fatalf("status %d", r.Status)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(seen) != 1 {
			t.Fatalf("%d requests reached the service, want 1", len(seen))
		}
		s := seen[0]
		if s.method != method || s.path != "/api/svc/things/7" || s.accept != "application/json" {
			t.Fatalf("request %+v", s)
		}
		if (body != nil) != (s.contentType == "application/json") || (body != nil) != (s.body != "") {
			t.Fatalf("body %v sent with Content-Type %q and body %q", body, s.contentType, s.body)
		}
		clientCheckKey(t, s, method, extra)
		lines := stats.Lines()
		if len(lines) != 1 || lines[0].Route != "svc "+method+" /things/{id}" || lines[0].Calls != 1 || lines[0].Statuses[http.StatusAccepted] != 1 {
			t.Fatalf("statistics %+v, want one call under %q", lines, "svc "+method+" /things/{id}")
		}
	})
}

func clientCheckKey(t *rapid.T, s clientSeen, method string, extra map[string]string) {
	key, x, _ := strings.Cut(s.key, "|")
	want := extra["X-Extra"]
	if x != want {
		t.Fatalf("extra header X-Extra = %q, want %q", x, want)
	}
	switch {
	case extra["Idempotency-Key"] != "":
		if key != "caller-key" {
			t.Fatalf("Idempotency-Key %q: the caller's key must win", key)
		}
	case method == http.MethodPost || method == http.MethodPatch:
		if len(key) != 32 {
			t.Fatalf("%s carried Idempotency-Key %q, want a fresh 32-hex key", method, key)
		}
	default:
		if key != "" {
			t.Fatalf("%s carried Idempotency-Key %q, want none", method, key)
		}
	}
}
