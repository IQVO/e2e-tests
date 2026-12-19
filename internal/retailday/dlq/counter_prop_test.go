package dlq

import (
	"context"
	"errors"
	"sort"
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"
)

// FuzzCarriesFindsTheRunIDWhereverItIs: Carries never panics; it is false for an empty run id; otherwise it is
// true exactly when the id occurs in the value, the key or any header value (and nowhere else: not in a
// header NAME).
func FuzzCarriesFindsTheRunIDWhereverItIs(f *testing.F) {
	f.Add("RDAB12", []byte("k"), []byte(`{"reference":"RDAB12-IB-1"}`), "h", []byte("v"))
	f.Add("", []byte("k"), []byte("v"), "h", []byte("x"))
	f.Add("RD", []byte("R"), []byte("D"), "RD", []byte("R"))
	f.Add("x", []byte(nil), []byte(nil), "", []byte(nil))
	f.Fuzz(func(t *testing.T, runID string, key, value []byte, hk string, hv []byte) {
		m := Message{Key: key, Value: value, Headers: []Header{{Key: hk, Value: hv}}}
		want := runID != "" && (strings.Contains(string(value), runID) || strings.Contains(string(key), runID) || strings.Contains(string(hv), runID))
		if got := Carries(m, runID); got != want {
			t.Fatalf("Carries(%+v, %q) = %v, want %v", m, runID, got, want)
		}
	})
}

// TestDeadLetterPartitionsProp: of any topic listing, exactly the `.dlq` topics that have no metadata error and
// at least one partition yield partitions (all of them, sorted by topic then id); every other `.dlq` topic is
// reported as a problem; a topic without the suffix is never read.
func TestDeadLetterPartitionsProp(t *testing.T) {
	names := []string{"a.events", "a.events.dlq", "b.events.dlq", "c.dlq", "dlq", "x.dlq.events", "z.events.DLQ"}
	rapid.Check(t, func(t *rapid.T) {
		var topics []Topic
		wantParts, wantBad := 0, 0
		for _, n := range rapid.SliceOfNDistinct(rapid.SampledFrom(names), 0, len(names), func(s string) string { return s }).Draw(t, "names") {
			tp := Topic{Name: n}
			if rapid.IntRange(0, 4).Draw(t, "errOdds") == 0 {
				tp.Err = errors.New("no leader")
			}
			tp.Partitions = rapid.SliceOfNDistinct(rapid.IntRange(0, 5), 0, 4, func(i int) int { return i }).Draw(t, "ids")
			topics = append(topics, tp)
			switch {
			case !strings.HasSuffix(n, Suffix):
			case tp.Err != nil || len(tp.Partitions) == 0:
				wantBad++
			default:
				wantParts += len(tp.Partitions)
			}
		}
		parts, bad := deadLetterPartitions(topics)
		if len(parts) != wantParts || len(bad) != wantBad {
			t.Fatalf("%d partitions and %d problems, want %d and %d", len(parts), len(bad), wantParts, wantBad)
		}
		if !sort.SliceIsSorted(parts, func(i, j int) bool {
			return parts[i].Topic < parts[j].Topic || (parts[i].Topic == parts[j].Topic && parts[i].ID < parts[j].ID)
		}) {
			t.Fatalf("partitions not sorted: %v", parts)
		}
		for _, p := range parts {
			if !strings.HasSuffix(p.Topic, Suffix) {
				t.Fatalf("read a topic that is not a dead-letter topic: %v", p)
			}
		}
	})
}

// counterHarness drives a Counter over the fake broker and keeps its own account of what the counter must
// say: the end offset of every dead-letter partition when the snapshot was taken, and every message appended.
type counterHarness struct {
	f     *fakeKafka
	c     *Counter
	ctx   context.Context
	run   string
	snap  map[Partition]int64 // nil until a snapshot succeeded
	taken bool
	// appended messages per partition: does message i (offset i) carry the run?
	log map[Partition][]bool
	cov *modelCoverage
}

func newCounterHarness(cov *modelCoverage) *counterHarness {
	f := newFake()
	return &counterHarness{f: f, c: New(f, Options{CallTimeout: 2 * time.Second, Timeout: 10 * time.Second}), ctx: context.Background(), run: runID, log: map[Partition][]bool{}, cov: cov}
}

var counterTopics = []string{"warehouse.inventory.events", "warehouse.yard-management.events.dlq", "retailnetwork.node-topology.events.dlq", "x.events.dlq"}

func (h *counterHarness) newTopic(t *rapid.T) {
	name := rapid.SampledFrom(counterTopics).Draw(t, "topic")
	if _, exists := h.f.topics[name]; exists {
		return
	}
	n := rapid.IntRange(1, 3).Draw(t, "partitions")
	h.f.topic(name, n)
	if h.taken && strings.HasSuffix(name, Suffix) {
		h.cov.hit("newTopic:dlq-after-snapshot")
	}
	for i := 0; i < n; i++ {
		h.log[Partition{Topic: name, ID: i}] = nil
	}
}

func (h *counterHarness) partitions() []Partition {
	var ps []Partition
	for p := range h.log {
		ps = append(ps, p)
	}
	sort.Slice(ps, func(i, j int) bool { return ps[i].String() < ps[j].String() })
	return ps
}

func (h *counterHarness) add(t *rapid.T) {
	ps := h.partitions()
	if len(ps) == 0 {
		return // no topic yet
	}
	p := rapid.SampledFrom(ps).Draw(t, "partition")
	kind := rapid.IntRange(0, 4).Draw(t, "kind")
	key, value, carries := "k", theirs(len(h.log[p])), false
	var hdrs []Header
	switch kind {
	case 0:
		value, carries = ours(len(h.log[p])), true
	case 1:
		key, carries = "key-"+h.run, true
	case 2:
		hdrs, carries = []Header{{Key: "x-dlq-source", Value: []byte("src " + h.run)}}, true
	case 3:
		hdrs = []Header{{Key: h.run, Value: []byte("a header NAME is not evidence")}}
	}
	h.f.add(p.Topic, p.ID, key, value, hdrs...)
	h.log[p] = append(h.log[p], carries)
}

func (h *counterHarness) snapshot(t *rapid.T) {
	err := h.c.Snapshot(h.ctx)
	switch {
	case h.taken:
		if err == nil {
			t.Fatal("a second snapshot must be refused: it would hide the dead letters in between")
		}
		h.cov.hit("snapshot:second-refused")
	case len(h.f.topics) == 0:
		if err == nil {
			t.Fatal("a broker listing no topic at all must not be snapshotted")
		}
		h.cov.hit("snapshot:empty-refused")
	default:
		if err != nil {
			t.Fatalf("snapshot: %v", err)
		}
		h.taken, h.snap = true, map[Partition]int64{}
		h.cov.hit("snapshot:ok")
		for p, msgs := range h.log {
			if strings.HasSuffix(p.Topic, Suffix) {
				h.snap[p] = int64(len(msgs))
			}
		}
	}
}

func (h *counterHarness) deadLetters(t *rapid.T) {
	n, known, err := h.c.DeadLetters(h.ctx, h.run)
	if !h.taken {
		if !errors.Is(err, ErrNoSnapshot) || known || n != 0 {
			t.Fatalf("before any snapshot: n=%d known=%v err=%v, want ErrNoSnapshot", n, known, err)
		}
		h.cov.hit("deadLetters:no-snapshot")
		return
	}
	want := 0
	for p, msgs := range h.log {
		if !strings.HasSuffix(p.Topic, Suffix) {
			continue
		}
		for off := int(h.snap[p]); off < len(msgs); off++ { // a partition not on the snapshot counts from 0
			if msgs[off] {
				want++
			}
		}
	}
	if err != nil || !known || n != want {
		t.Fatalf("DeadLetters = %d known=%v err=%v; want %d known", n, known, err, want)
	}
	if want > 0 {
		h.cov.hit("deadLetters:counted")
	} else {
		h.cov.hit("deadLetters:zero")
	}
}

func (h *counterHarness) check(t *rapid.T) {
	if _, known, err := h.c.DeadLetters(h.ctx, ""); err == nil || known {
		t.Fatal("an empty run id would match every dead letter and must be refused")
	}
	if got := strings.Contains(h.c.Summary(), "no snapshot taken"); got == h.taken {
		t.Fatalf("Summary %q with snapshot taken = %v", h.c.Summary(), h.taken)
	}
	for _, call := range h.f.touched() {
		if !strings.HasPrefix(call, "topics") && !strings.HasPrefix(call, "offsets ") && !strings.HasPrefix(call, "read ") {
			t.Fatalf("the counter called %q: it may only read", call)
		}
	}
}

func (h *counterHarness) state() string {
	if !h.taken {
		return "no-snapshot"
	}
	return "snapshot-taken"
}

func runCounterModel(t *testing.T, cov *modelCoverage) {
	rapid.Check(t, func(t *rapid.T) {
		h := newCounterHarness(cov)
		cov.repeat(t, map[string]func(*rapid.T){
			"newTopic":    h.newTopic,
			"add":         h.add,
			"snapshot":    h.snapshot,
			"deadLetters": h.deadLetters,
		}, h.check, h.state)
	})
}

// TestCounterModelProp: a random life of the broker (topics appear, messages arrive for this run and for
// others) with a snapshot taken at a random moment and DeadLetters asked at random moments. The counter must
// agree with the harness's own account: messages that carry the run id and were appended after the snapshot
// (a partition that appeared later counts from its first message), on dead-letter topics only; before the
// snapshot nothing is known; a second snapshot and an empty run id are refused; the counter only reads.
func TestCounterModelProp(t *testing.T) { runCounterModel(t, nil) }

// TestCounterModelPropCoverage: every action and outcome is generated at the default 100 checks: a
// snapshot taken, refused on an empty broker and refused the second time, DeadLetters before a snapshot,
// with zero and with dead letters counted, and a dead-letter topic born after the snapshot.
func TestCounterModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	runCounterModel(t, cov)
	cov.require(t, []string{"no-snapshot", "snapshot-taken"}, "snapshot:ok", "snapshot:empty-refused", "snapshot:second-refused",
		"deadLetters:no-snapshot", "deadLetters:zero", "deadLetters:counted", "newTopic:dlq-after-snapshot")
}
