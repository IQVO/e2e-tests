package main

import (
	"encoding/json"
	"regexp"
	"strings"
	"testing"
	"unicode/utf8"
)

var pbtKeyShape = regexp.MustCompile(`^seed-sf:[0-9a-f]{40}$`)

// FuzzIdempotencyKey: the key is always "seed-sf:" + 40 lowercase hex digits, the same for the same command
// (it is what lets a retry after a dropped response replay instead of writing twice), and a different
// operation, path or body gives a different key. op and path are compared without newlines, the separator
// the hash input uses (no operation or route the seeder sends contains one).
func FuzzIdempotencyKey(f *testing.F) {
	f.Add("publish", "/products/1", "a", "publish", "/products/1", "b")
	f.Add("create", "/x", "", "create", "/x", "")
	f.Add("a", "b", "c", "a", "b", "c")
	f.Fuzz(func(t *testing.T, op, path, body, op2, path2, body2 string) {
		type material struct{ Body string }
		k := idempotencyKey(op, path, material{body})
		if !pbtKeyShape.MatchString(k) || k != idempotencyKey(op, path, material{body}) {
			t.Fatalf("key %q is malformed or not deterministic", k)
		}
		if strings.ContainsAny(op+path+op2+path2, "\n") || !utf8.ValidString(body) || !utf8.ValidString(body2) {
			t.Skip() // json.Marshal folds invalid UTF-8 into U+FFFD: two bodies, one key; the fixtures are valid UTF-8
		}
		same := op == op2 && path == path2 && body == body2
		if k2 := idempotencyKey(op2, path2, material{body2}); (k == k2) != same {
			t.Fatalf("keys %q / %q for (%q %q %q) and (%q %q %q): equal = %v, same command = %v", k, k2, op, path, body, op2, path2, body2, k == k2, same)
		}
	})
}

// FuzzDecodeInto: nothing to decode into, or an empty body, is not an error and touches nothing; a JSON
// object decodes; anything else is an error that names the method and the URL.
func FuzzDecodeInto(f *testing.F) {
	for _, s := range []string{"", `{}`, `{"a":1}`, `[`, `null`, `{"a":}`, `{}}`} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		if err := decodeInto("GET", "http://x/y", b, nil); err != nil {
			t.Fatalf("no destination: %v", err)
		}
		var out map[string]any
		err := decodeInto("GET", "http://x/y", b, &out)
		trimmed := strings.TrimSpace(string(b))
		switch {
		case len(b) == 0:
			if err != nil || out != nil {
				t.Fatalf("empty body: err %v out %v", err, out)
			}
		case err != nil && !strings.Contains(err.Error(), "GET http://x/y"):
			t.Fatalf("decode error %q does not name the call", err)
		case err != nil && json.Valid(b) && strings.HasPrefix(trimmed, "{") && json.Unmarshal(b, new(any)) != nil:
			// Valid JSON that encoding/json itself cannot hold (a number beyond float64, e.g. 1e309): the
			// refusal is the standard library's, and it still names the call (checked above). Seed 2857bc891d865c0b.
		case err != nil && json.Valid(b) && strings.HasPrefix(trimmed, "{"):
			t.Fatalf("refused the JSON object %q: %v", b, err)
		case err == nil && !json.Valid(b):
			t.Fatalf("accepted %q, which is not JSON", b)
		}
	})
}

// FuzzAPIErr: any answer body builds an error that keeps the method, URL and status, carries the trimmed
// body, and exposes the problem slug without the "/problems/" prefix when the body is an RFC 9457 object.
func FuzzAPIErr(f *testing.F) {
	f.Add(404, []byte(`{"type":"/problems/resource-not-found"}`))
	f.Add(500, []byte("  oops \n"))
	f.Add(409, []byte(`{"type":7}`))
	f.Add(400, []byte(nil))
	f.Fuzz(func(t *testing.T, status int, body []byte) {
		e := apiErr("POST", "http://x/y", status, body)
		if e.Method != "POST" || e.URL != "http://x/y" || e.Status != status || e.Body != strings.TrimSpace(string(body)) {
			t.Fatalf("apiErr(%d, %q) = %+v", status, body, e)
		}
		if strings.HasPrefix(e.Type, "/problems/") {
			t.Fatalf("slug %q keeps the prefix", e.Type)
		}
		var prob struct {
			Type string `json:"type"`
		}
		if json.Unmarshal(body, &prob) != nil && e.Type != "" {
			t.Fatalf("slug %q from a body that is not an object: %q", e.Type, body)
		}
		_ = e.Error()
	})
}

// FuzzValidText: validText never panics; a text it accepts is non-empty, trimmed, within the rune limit and
// free of control characters; and a text it accepts stays accepted when the limit grows.
func FuzzValidText(f *testing.F) {
	f.Add("Hello", 100)
	f.Add(" padded ", 100)
	f.Add("tab\there", 100)
	f.Add("日本語", 3)
	f.Add("", 0)
	f.Fuzz(func(t *testing.T, s string, limit int) {
		if !validText(s, limit) {
			return
		}
		if s == "" || s != strings.TrimSpace(s) || len([]rune(s)) > limit || !validText(s, limit+1) {
			t.Fatalf("validText(%q, %d) accepted a bad text", s, limit)
		}
		for _, r := range s {
			if r < 0x20 || r == 0x7f {
				t.Fatalf("validText(%q) accepted control %U", s, r)
			}
		}
	})
}

// FuzzClip: the answer has at most n runes, is the text itself when it fits, and otherwise is a trimmed cut
// of the text's first n runes.
func FuzzClip(f *testing.F) {
	f.Add("héllo wörld", 5)
	f.Add("ab cd", 3)
	f.Add("x", 0)
	f.Fuzz(func(t *testing.T, s string, n int) {
		if !utf8.ValidString(s) || n < 0 || n > 1<<12 {
			t.Skip()
		}
		got := clip(s, n)
		if utf8.RuneCountInString(s) <= n {
			if got != s {
				t.Fatalf("clip(%q, %d) = %q: it fits", s, n, got)
			}
			return
		}
		if utf8.RuneCountInString(got) > n || got != strings.TrimSpace(got) || !strings.HasPrefix(strings.TrimSpace(s), got) {
			t.Fatalf("clip(%q, %d) = %q", s, n, got)
		}
	})
}
