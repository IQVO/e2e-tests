package equipjourney

import (
	"sort"
	"strings"
	"testing"

	"pgregory.net/rapid"
)

func TestShortRunKeepsTheTail(t *testing.T) {
	for _, tc := range []struct {
		run  string
		n    int
		want string
	}{
		{"1798341795156710912", 14, "41795156710912"},
		{"0123456789ABCDEF0123456789ABCDEF", 8, "89ABCDEF"},
		{"ABC", 14, "ABC"},
		{"", 14, ""},
		{"ABC", 0, ""},
	} {
		if got := ShortRun(tc.run, tc.n); got != tc.want {
			t.Errorf("ShortRun(%q, %d) = %q, want %q", tc.run, tc.n, got, tc.want)
		}
	}
}

func TestSameSetIsOrderBlindAndExact(t *testing.T) {
	for _, tc := range []struct {
		name      string
		got, want []string
		same      bool
	}{
		{"same order", []string{"a", "b"}, []string{"a", "b"}, true},
		{"other order", []string{"b", "a"}, []string{"a", "b"}, true},
		{"both empty", nil, []string{}, true},
		{"a missing member", []string{"a"}, []string{"a", "b"}, false},
		{"an extra member", []string{"a", "b", "c"}, []string{"a", "b"}, false},
		{"another member", []string{"a", "c"}, []string{"a", "b"}, false},
		{"a repeat is not a member", []string{"a", "a"}, []string{"a", "b"}, false},
		{"a repeat is not hidden", []string{"a", "a", "b"}, []string{"a", "b"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := SameSet(tc.got, tc.want); got != tc.same {
				t.Fatalf("SameSet(%v, %v) = %v, want %v", tc.got, tc.want, got, tc.same)
			}
		})
	}
}

func TestSameSetProperties(t *testing.T) {
	words := rapid.SliceOfNDistinct(rapid.StringMatching(`[a-z:]{1,8}`), 0, 8, func(s string) string { return s })
	rapid.Check(t, func(t *rapid.T) {
		xs := words.Draw(t, "xs")
		// A permutation: a rotation, reversed or not.
		ys := append([]string(nil), xs...)
		if len(ys) > 0 {
			k := rapid.IntRange(0, len(ys)-1).Draw(t, "rotation")
			ys = append(ys[k:], ys[:k]...)
		}
		if rapid.Bool().Draw(t, "reverse") {
			for i, j := 0, len(ys)-1; i < j; i, j = i+1, j-1 {
				ys[i], ys[j] = ys[j], ys[i]
			}
		}
		if !SameSet(xs, ys) {
			t.Fatalf("a permutation is the same set: %v vs %v", xs, ys)
		}
		extra := rapid.StringMatching(`[A-Z]{1,4}`).Draw(t, "extra")
		if SameSet(xs, append(ys, extra)) {
			t.Fatalf("a set plus a member is another set: %v + %q", xs, extra)
		}
		if len(xs) > 0 && SameSet(xs, ys[1:]) {
			t.Fatalf("a set minus a member is another set: %v", xs)
		}
	})
}

func TestCountCountsOnlyTheTypeAndTheSubject(t *testing.T) {
	events := []Event{
		{Type: "t.TaskLeaseReleased", Subject: "task-1", Data: map[string]any{"reason": "EQUIPMENT_SIGNED_OFF"}},
		{Type: "t.TaskLeaseReleased", Subject: "task-2"},
		{Type: "t.TaskWaitingForEquipment", Subject: "task-1"},
		{Type: "t.TaskLeaseReleased", Subject: "task-1"},
		{Type: "t.TaskLeaseReleasedLater", Subject: "task-1"},
	}
	got := Count(events, "t.TaskLeaseReleased", "task-1")
	if len(got) != 2 {
		t.Fatalf("Count = %d events, want 2: %+v", len(got), got)
	}
	if got[0].Data["reason"] != "EQUIPMENT_SIGNED_OFF" {
		t.Fatalf("Count must keep the events in order, got %+v", got)
	}
	if n := len(Count(events, "t.TaskLeaseReleased", "task-3")); n != 0 {
		t.Fatalf("an unknown subject has %d events, want 0", n)
	}
	if n := len(Count(nil, "t.TaskLeaseReleased", "task-1")); n != 0 {
		t.Fatalf("no events counted %d, want 0", n)
	}
}

func TestBarrierWaitsForEveryPartitionItNames(t *testing.T) {
	b := Barrier{}
	b.Note(0, 7)
	b.Note(0, 3) // an older message of the same partition does not lower the bar
	b.Note(2, 0)
	for _, tc := range []struct {
		name      string
		committed map[int]int64
		reached   bool
	}{
		{"nothing committed", map[int]int64{}, false},
		{"group never committed: -1", map[int]int64{0: -1, 2: -1}, false},
		{"one partition behind", map[int]int64{0: 8, 2: 0}, false},
		{"the offset itself is not yet applied", map[int]int64{0: 7, 2: 1}, false},
		{"the next offset is committed", map[int]int64{0: 8, 2: 1}, true},
		{"a partition the barrier ignores", map[int]int64{0: 8, 1: -1, 2: 5}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ok, why := b.Reached(tc.committed)
			if ok != tc.reached {
				t.Fatalf("Reached(%v) = %v (%s), want %v", tc.committed, ok, why, tc.reached)
			}
			if !ok && why == "" {
				t.Fatalf("a barrier that is not reached must say which partition waits")
			}
		})
	}
}

func TestAnEmptyBarrierIsNeverReached(t *testing.T) {
	// A barrier that names no message proves nothing: the facts were not seen on the topic yet.
	if ok, why := (&Barrier{}).Reached(map[int]int64{0: 100}); ok || !strings.Contains(why, "no message") {
		t.Fatalf("empty barrier reached=%v why=%q", ok, why)
	}
}

func TestBarrierProperty(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		offsets := rapid.MapOfN(rapid.IntRange(0, 5), rapid.Int64Range(0, 1000), 1, 6).Draw(t, "offsets")
		b := Barrier{}
		var parts []int
		for p, o := range offsets {
			b.Note(p, o)
			parts = append(parts, p)
		}
		sort.Ints(parts)
		committed := map[int]int64{}
		for _, p := range parts {
			committed[p] = offsets[p] + 1
		}
		if ok, why := b.Reached(committed); !ok {
			t.Fatalf("every partition committed past its offset, yet %s", why)
		}
		victim := parts[rapid.IntRange(0, len(parts)-1).Draw(t, "victim")]
		committed[victim] = offsets[victim]
		if ok, _ := b.Reached(committed); ok {
			t.Fatalf("partition %d is one message behind, yet the barrier is reached", victim)
		}
	})
}
