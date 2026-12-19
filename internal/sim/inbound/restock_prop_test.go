package inbound

import (
	"sort"
	"testing"

	"pgregory.net/rapid"
)

var restockSKUs = []string{"", "SKU-A", "SKU-B", "SKU-C", "sku-a", "SKU-D"}

func restockDrawLines(t *rapid.T, label string) []Line {
	return rapid.SliceOfN(rapid.Custom(func(t *rapid.T) Line {
		return Line{SKU: rapid.SampledFrom(restockSKUs).Draw(t, "sku"), Qty: rapid.IntRange(-3, 50).Draw(t, "qty")}
	}), 0, 12).Draw(t, label)
}

// TestNormaliseProp: normalise merges duplicate SKUs, drops non-positive quantities and empty SKUs, and
// sorts by SKU. Postconditions against a brute-force sum per SKU; idempotent; independent of the order of
// the input (a shuffled copy gives the same lines); the input is left untouched.
func TestNormaliseProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		in := restockDrawLines(t, "lines")
		keep := append([]Line(nil), in...)
		got := normalise(in)
		want := map[string]int{}
		for _, l := range in {
			if l.SKU != "" && l.Qty > 0 {
				want[l.SKU] += l.Qty
			}
		}
		if len(got) != len(want) {
			t.Fatalf("normalise(%v) = %v: %d lines, want %d", in, got, len(got), len(want))
		}
		for i, l := range got {
			if l.Qty != want[l.SKU] || l.Qty <= 0 || l.SKU == "" {
				t.Fatalf("normalise(%v) = %v: line %v, want qty %d", in, got, l, want[l.SKU])
			}
			if i > 0 && got[i-1].SKU >= l.SKU {
				t.Fatalf("normalise(%v) = %v: not sorted by SKU without repeats", in, got)
			}
		}
		if again := normalise(got); !restockLinesEqual(again, got) {
			t.Fatalf("normalise is not idempotent: %v then %v", got, again)
		}
		shuffled := rapid.Permutation(in).Draw(t, "shuffled")
		if other := normalise(shuffled); !restockLinesEqual(other, got) {
			t.Fatalf("the order of the input changed the answer: %v vs %v", other, got)
		}
		if !restockLinesEqual(in, keep) {
			t.Fatalf("normalise changed its input: %v, was %v", in, keep)
		}
	})
}

// TestDeficitProp: Deficit lists, sorted by SKU, exactly the SKUs of start whose current stock (0 when
// absent from now) is below their start, each with the difference; SKUs only in now never appear.
// Metamorphic: raising every current stock to its start leaves nothing to restock; lowering one SKU of
// the start's stock by d raises its deficit by d (or makes it appear).
func TestDeficitProp(t *testing.T) {
	stock := func(t *rapid.T, label string) Stock {
		return rapid.MapOfN(rapid.SampledFrom(restockSKUs[1:]), rapid.IntRange(-2, 40), 0, 5).Draw(t, label)
	}
	rapid.Check(t, func(t *rapid.T) {
		start, now := stock(t, "start"), stock(t, "now")
		got := Deficit(start, now)
		var want []Line
		for _, sku := range restockSKUs {
			want0, ok := start[sku]
			if ok && want0-now[sku] > 0 {
				want = append(want, Line{SKU: sku, Qty: want0 - now[sku]})
			}
		}
		sort.Slice(want, func(i, j int) bool { return want[i].SKU < want[j].SKU })
		if !restockLinesEqual(got, want) {
			t.Fatalf("Deficit(%v, %v) = %v, want %v", start, now, got, want)
		}
		full := Stock{}
		for sku, q := range start {
			full[sku] = max(q, now[sku])
		}
		if left := Deficit(start, full); len(left) != 0 {
			t.Fatalf("stock back at its start must leave no deficit, got %v", left)
		}
		if len(start) > 0 {
			sku := rapid.SampledFrom(sortedKeys(start)).Draw(t, "lowered")
			d := rapid.IntRange(1, 5).Draw(t, "d")
			lower := Stock{}
			for k, v := range now {
				lower[k] = v
			}
			lower[sku] = now[sku] - d
			before := restockQtyOf(got, sku)
			after := restockQtyOf(Deficit(start, lower), sku)
			if wantAfter := max(0, start[sku]-now[sku]+d); after != wantAfter || (before > 0 && after != before+d) {
				t.Fatalf("lowering %s by %d moved its deficit %d -> %d, want %d", sku, d, before, after, wantAfter)
			}
		}
	})
}

func restockQtyOf(ls []Line, sku string) int {
	for _, l := range ls {
		if l.SKU == sku {
			return l.Qty
		}
	}
	return 0
}

func restockLinesEqual(a, b []Line) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
