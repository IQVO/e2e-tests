package paging

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"testing"

	"pgregory.net/rapid"
)

// pbtProvider serves items in pages of the sizes it was given, keyed by an opaque, awkward cursor
// (spaces, ampersands, percent signs: they must survive the query string). It records every request.
type pbtProvider struct {
	items   []int
	sizes   []int
	cursors []string // cursors[k] is the cursor that opens page k+1
	failAt  int      // 0-based request index that fails; -1 never
	reqs    []string
}

func (p *pbtProvider) pageStart(k int) int {
	n := 0
	for i := 0; i < k && i < len(p.sizes); i++ {
		n += p.sizes[i]
	}
	return n
}

func (p *pbtProvider) get(_ context.Context, raw string, out any) error {
	idx := len(p.reqs)
	p.reqs = append(p.reqs, raw)
	if idx == p.failAt {
		return errors.New("provider down")
	}
	u, err := url.Parse(raw)
	if err != nil {
		return err
	}
	page := 0
	if c := u.Query().Get("cursor"); c != "" {
		page = -1
		for k, have := range p.cursors {
			if have == c {
				page = k + 1
			}
		}
		if page < 0 {
			return fmt.Errorf("unknown cursor %q", c)
		}
	}
	start := min(p.pageStart(page), len(p.items))
	end := min(start+p.sizes[page], len(p.items))
	pg := out.(*Page[int])
	pg.Items = p.items[start:end]
	if page < len(p.cursors) {
		pg.NextCursor = p.cursors[page]
	}
	return nil
}

func pbtDrawProvider(t *rapid.T) *pbtProvider {
	n := rapid.IntRange(0, 120).Draw(t, "items")
	p := &pbtProvider{failAt: -1}
	for i := 0; i < n; i++ {
		p.items = append(p.items, i)
	}
	// An empty page may still carry a cursor; the walk ends at the first page without one.
	pages := rapid.IntRange(1, 12).Draw(t, "pages")
	for k := 0; k < pages; k++ {
		p.sizes = append(p.sizes, rapid.IntRange(0, 30).Draw(t, "size"))
		if k < pages-1 {
			c := rapid.StringN(0, 6, -1).Draw(t, "cursor")
			p.cursors = append(p.cursors, fmt.Sprintf("%d %s&=/%%", k+1, c))
		}
	}
	// the last page holds the rest, so that the walk is complete
	if rest := n - p.pageStart(pages-1); rest > p.sizes[pages-1] {
		p.sizes[pages-1] = rest
	}
	return p
}

// TestAllWalkProp: whatever the page sizes (empty pages included) and cursors, All returns every item once,
// in order; each request carries the caller's filter and one limit=PageSize; only the first has no cursor.
func TestAllWalkProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		p := pbtDrawProvider(t)
		filter := rapid.SampledFrom([]string{"/things", "/things?kind=a", "/things?kind=a&zone=b%20c"}).Draw(t, "filter")
		got, err := All[int](context.Background(), p.get, filter)
		if err != nil {
			t.Fatalf("walk failed: %v", err)
		}
		if len(got) != len(p.items) {
			t.Fatalf("got %d items, want %d", len(got), len(p.items))
		}
		for i, v := range got {
			if v != i {
				t.Fatalf("item %d = %d: duplicate, gap or reorder", i, v)
			}
		}
		if len(p.reqs) != len(p.sizes) {
			t.Fatalf("%d requests for %d pages", len(p.reqs), len(p.sizes))
		}
		for i, r := range p.reqs {
			if !strings.HasPrefix(r, filter) || strings.Count(r, fmt.Sprintf("limit=%d", PageSize)) != 1 {
				t.Fatalf("request %d %q lost the filter or the limit", i, r)
			}
			if has := strings.Contains(r, "cursor="); has != (i > 0) {
				t.Fatalf("request %d %q: cursor present = %v", i, r, has)
			}
		}
	})
}

// TestAllFailureProp: a provider error on any page fails the whole walk (no partial list is returned as if
// complete), and a provider that answers the same cursor twice is refused instead of looping.
func TestAllFailureProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		p := pbtDrawProvider(t)
		p.failAt = rapid.IntRange(0, len(p.sizes)-1).Draw(t, "failAt")
		got, err := All[int](context.Background(), p.get, "/things")
		if err == nil || got != nil {
			t.Fatalf("failed page %d: got %d items, err %v", p.failAt, len(got), err)
		}
		if len(p.reqs) != p.failAt+1 {
			t.Fatalf("kept asking after the failure: %d requests, failure at %d", len(p.reqs), p.failAt)
		}

		asked := 0
		same := func(_ context.Context, _ string, out any) error {
			asked++
			out.(*Page[int]).NextCursor = "same"
			return nil
		}
		if _, err := All[int](context.Background(), same, "/things"); err == nil || asked > 2 {
			t.Fatalf("a repeated cursor must end the walk at once with an error: %d requests, err %v", asked, err)
		}
	})
}
