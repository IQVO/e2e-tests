package link

import (
	"crypto/sha256"
	"encoding/hex"
	"regexp"
	"slices"
	"strconv"
	"testing"

	"pgregory.net/rapid"
)

var poNumberShape = regexp.MustCompile(`^PO-[0-9a-f]{16}$`)

// TestPurchaseOrderNumberProp: the poNumber of a release is PO- plus 16 lower-case hex digits, a pure
// function of (assignmentId, releaseNo), and different for every pair of a small universe of assignments
// and release numbers, including ones whose plain concatenation would collide (A1 + 2 vs A + 12) and the
// negative and zero release numbers; Release.PO agrees with it.
func TestPurchaseOrderNumberProp(t *testing.T) {
	ids := []string{"", "A", "A1", "A:1", "ASG-1", "ASG-10", "asg-1"}
	nums := []int{-1, 0, 1, 2, 12, 21}
	all := map[string]string{}
	for _, id := range ids {
		for _, n := range nums {
			po := PurchaseOrderNumber(id, n)
			if !poNumberShape.MatchString(po) {
				t.Fatalf("PurchaseOrderNumber(%q, %d) = %q, want PO- and 16 lower-case hex digits", id, n, po)
			}
			pair := id + "|" + strconv.Itoa(n)
			if other, dup := all[po]; dup {
				t.Fatalf("PurchaseOrderNumber(%s) = PurchaseOrderNumber(%s) = %s", pair, other, po)
			}
			all[po] = pair
		}
	}
	rapid.Check(t, func(t *rapid.T) {
		id := rapid.String().Draw(t, "assignmentId")
		n := rapid.Int().Draw(t, "releaseNo")
		po := PurchaseOrderNumber(id, n)
		if po != PurchaseOrderNumber(id, n) || !poNumberShape.MatchString(po) {
			t.Fatalf("PurchaseOrderNumber(%q, %d) = %q: not deterministic or not PO-<16 hex>", id, n, po)
		}
		// vendor-connectivity ADR 0002 A1 derives the SAME number on its side: the first 16 hex digits of
		// SHA-256("<assignmentId>:<releaseNo>"). A drift here would make every purchase order unfindable.
		sum := sha256.Sum256([]byte(id + ":" + strconv.Itoa(n)))
		if want := "PO-" + hex.EncodeToString(sum[:8]); po != want {
			t.Fatalf("PurchaseOrderNumber(%q, %d) = %q, want the ADR's %q", id, n, po, want)
		}
		if r := (Release{AssignmentID: id, ReleaseNo: n, GroupNo: rapid.Int().Draw(t, "group")}); r.PO() != po {
			t.Fatalf("Release.PO() = %q, want %q (the group does not take part)", r.PO(), po)
		}
	})
}

// TestUniqueProp: unique returns the distinct values of its input, sorted, each once (checked against a
// set), and leaves the input as it was.
func TestUniqueProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		in := rapid.SliceOfN(rapid.SampledFrom([]string{"", "OM-1", "OM-2", "OM-10", "om-1"}), 0, 8).Draw(t, "ids")
		keep := slices.Clone(in)
		got := unique(in)
		set := map[string]bool{}
		for _, s := range in {
			set[s] = true
		}
		if len(got) != len(set) || !slices.IsSorted(got) {
			t.Fatalf("unique(%q) = %q, want the %d distinct values sorted", in, got, len(set))
		}
		for i, s := range got {
			if !set[s] || (i > 0 && got[i-1] == s) {
				t.Fatalf("unique(%q) = %q", in, got)
			}
		}
		if !slices.Equal(in, keep) {
			t.Fatalf("unique changed its input: %q, was %q", in, keep)
		}
	})
}
