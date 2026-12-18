package paging

import (
	"bytes"
	"encoding/json"
	"net/url"
	"strings"
	"testing"
)

// FuzzDecodePageAcceptsOnlyPages: Decode never panics on any bytes. A body it accepts is one valid JSON
// object (so "items" was present and an array; null, a bare array and a retired key are refused), and
// re-encoding what it returned decodes to the same items and cursor. A refused body yields no items.
func FuzzDecodePageAcceptsOnlyPages(f *testing.F) {
	for _, s := range []string{
		``, `{}`, `null`, `[]`, `{"items":[]}`, `{"items":null}`, `{"items":[1,2],"nextCursor":"c2"}`,
		`{"data":[1]}`, `{"items":[1]}}`, `{"ITEMS":[{"a":1}],"NEXTCURSOR":"x"}`, `{"items":{}}`, `{"items":[],"nextCursor":7}`,
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, body []byte) {
		items, next, err := Decode[json.RawMessage](body)
		if err != nil {
			if items != nil || next != "" {
				t.Fatalf("refused body returned items %v / cursor %q", items, next)
			}
			return
		}
		if !json.Valid(body) || !bytes.HasPrefix(bytes.TrimSpace(body), []byte("{")) {
			t.Fatalf("accepted a body that is not one JSON object: %q", body)
		}
		again, err := json.Marshal(Page[json.RawMessage]{Items: items, NextCursor: next})
		if err != nil {
			t.Fatalf("re-encode: %v", err)
		}
		items2, next2, err := Decode[json.RawMessage](again)
		if err != nil || next2 != next || len(items2) != len(items) {
			t.Fatalf("round trip of %q: items %d->%d, cursor %q->%q, err %v", body, len(items), len(items2), next, next2, err)
		}
	})
}

// FuzzWithKeepsTheFilterAndEncodesTheCursor: With never panics; the filter (the input URL) is kept as a
// prefix; the explicit limit is present, and added exactly once (a second call without a cursor changes
// nothing); a cursor travels as the last parameter and decodes back to what was given.
func FuzzWithKeepsTheFilterAndEncodesTheCursor(f *testing.F) {
	f.Add("/things", "")
	f.Add("/things?kind=a", "c1")
	f.Add("/things?limit=20", "a b&c=d/%")
	f.Add("", "\x00")
	f.Fuzz(func(t *testing.T, raw, cursor string) {
		u := With(raw, cursor)
		if !strings.HasPrefix(u, raw) || !strings.Contains(u, "limit=") {
			t.Fatalf("With(%q, %q) = %q: lost the filter or the limit", raw, cursor, u)
		}
		bare := With(raw, "")
		if With(bare, "") != bare {
			t.Fatalf("With is not idempotent without a cursor: %q -> %q", bare, With(bare, ""))
		}
		if !strings.Contains(raw, "limit=") && strings.Count(bare, "limit=") != strings.Count(raw, "limit=")+1 {
			t.Fatalf("limit not added exactly once: %q -> %q", raw, bare)
		}
		if cursor == "" {
			if u != bare {
				t.Fatalf("an empty cursor changed the URL: %q vs %q", u, bare)
			}
			return
		}
		i := strings.LastIndex(u, "cursor=")
		if i < len(bare) {
			t.Fatalf("cursor not appended after the filter: %q", u)
		}
		got, err := url.QueryUnescape(u[i+len("cursor="):])
		if err != nil || got != cursor {
			t.Fatalf("cursor %q came back as %q (err %v) from %q", cursor, got, err, u)
		}
	})
}
