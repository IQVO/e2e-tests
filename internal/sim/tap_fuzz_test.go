package sim

import (
	"encoding/json"
	"strings"
	"testing"

	kafkago "github.com/segmentio/kafka-go"
)

// pbtExpectedType is an independent statement of messageType's documented precedence: the structured
// "type", then the legacy "event_type", then the first non-empty ce_type / ce-type header; its last dotted
// segment, or "?" when there is nothing.
func pbtExpectedType(value []byte, headers []kafkago.Header) string {
	var env struct {
		Type      string `json:"type"`
		EventType string `json:"event_type"`
	}
	_ = json.Unmarshal(value, &env)
	typ := env.Type
	if typ == "" {
		typ = env.EventType
	}
	for _, h := range headers {
		if typ == "" && (h.Key == "ce_type" || h.Key == "ce-type") {
			typ = string(h.Value)
		}
	}
	if i := strings.LastIndex(typ, "."); i >= 0 {
		typ = typ[i+1:]
	}
	if typ == "" {
		return "?"
	}
	return typ
}

// FuzzMessageType: whatever bytes a topic holds (a CloudEvents envelope, the legacy flat one, binary mode
// with only headers, or garbage), messageType never panics, always answers a non-empty short type without a
// dot, and follows the documented precedence.
func FuzzMessageType(f *testing.F) {
	f.Add([]byte(`{"specversion":"1.0","type":"com.acme.stock.StockReceived","id":"1","source":"x"}`), "", "")
	f.Add([]byte(`{"event_type":"legacy.Thing"}`), "", "")
	f.Add([]byte(`{"type":7}`), "ce_type", "a.b.C")
	f.Add([]byte(`not json`), "ce-type", "C")
	f.Add([]byte(`{"type":"trailing."}`), "ce_type", "")
	f.Add([]byte(nil), "", "")
	f.Fuzz(func(t *testing.T, value []byte, hk, hv string) {
		hdrs := []kafkago.Header{{Key: hk, Value: []byte(hv)}, {Key: "ce_type", Value: []byte(hv)}}
		got := messageType(kafkago.Message{Value: value, Headers: hdrs})
		if got == "" || strings.Contains(got, ".") {
			t.Fatalf("messageType(%q, %v) = %q: empty or dotted", value, hdrs, got)
		}
		if want := pbtExpectedType(value, hdrs); got != want {
			t.Fatalf("messageType(%q, %v) = %q, want %q", value, hdrs, got, want)
		}
	})
}

// FuzzShortType: the answer has no dot, is a suffix of the input, is the input itself when it has no dot,
// and shortening twice changes nothing.
func FuzzShortType(f *testing.F) {
	for _, s := range []string{"", "A", "a.b.C", "trailing.", ".lead", "..", "com.retailnetwork.logistics.x.Y"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		got := ShortType(s)
		if strings.Contains(got, ".") || !strings.HasSuffix(s, got) || ShortType(got) != got {
			t.Fatalf("ShortType(%q) = %q", s, got)
		}
		if !strings.Contains(s, ".") && got != s {
			t.Fatalf("ShortType(%q) = %q: a dotless type is already short", s, got)
		}
	})
}

// FuzzTruncate: a string within the limit is returned untouched; a longer one keeps exactly its first n
// bytes and the cut marker, so the result is never longer than n plus the marker.
func FuzzTruncate(f *testing.F) {
	f.Add("hello", 3)
	f.Add("héllo wörld", 2)
	f.Add("", 0)
	f.Fuzz(func(t *testing.T, s string, n int) {
		if n < 0 || n > 1<<16 {
			t.Skip() // callers pass constant, positive limits
		}
		got := Truncate(s, n)
		switch {
		case len(s) <= n && got != s:
			t.Fatalf("Truncate(%q, %d) = %q: within the limit, must be unchanged", s, n, got)
		case len(s) > n && got != s[:n]+"…":
			t.Fatalf("Truncate(%q, %d) = %q: want first %d bytes and the marker", s, n, got, n)
		}
	})
}

// FuzzGatewayBase: every service maps to <gateway without trailing slashes>/<service>, whatever the gateway.
func FuzzGatewayBase(f *testing.F) {
	f.Add("http://localhost:8000", "inventory-storage")
	f.Add("http://localhost:8000///", "x")
	f.Add("", "")
	f.Fuzz(func(t *testing.T, gateway, service string) {
		got := GatewayBase(gateway, []string{service})[service]
		if want := strings.TrimRight(gateway, "/") + "/" + service; got != want {
			t.Fatalf("GatewayBase(%q)[%q] = %q, want %q", gateway, service, got, want)
		}
	})
}
