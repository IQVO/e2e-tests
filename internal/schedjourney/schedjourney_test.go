package schedjourney

import (
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"
)

// recorded is the producers' own examples of the messages the journey asserts on, sliced out of their
// published AsyncAPI (testdata/producer-examples.json, written by scripts/check-journey-examples.py --write
// and held equal to the producers' origin/develop by the same script without the flag).
type recorded struct {
	Messages []struct {
		Repo       string `json:"repo"`
		Message    string `json:"message"`
		KeyBinding string `json:"key_binding"`
		Examples   []struct {
			Name    string         `json:"name"`
			Payload map[string]any `json:"payload"`
		} `json:"examples"`
	} `json:"messages"`
}

func loadRecorded(t *testing.T) recorded {
	t.Helper()
	raw, err := os.ReadFile("testdata/producer-examples.json")
	if err != nil {
		t.Fatal(err)
	}
	var r recorded
	if err := json.Unmarshal(raw, &r); err != nil {
		t.Fatal(err)
	}
	return r
}

// asMessage is what a consumer reads off the wire for one recorded example: the CloudEvent as the value, the
// subject as the key (every message of these topics keys by its subject, which the key binding says in words).
func asMessage(t *testing.T, topic string, payload map[string]any) Event {
	t.Helper()
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	subject, _ := payload["subject"].(string)
	e, err := Parse(topic, 0, 7, []byte(subject), raw)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

// TestEveryRecordedProducerExampleSatisfiesItsContract: the expectation table of the journey accepts the
// producers' own examples, so a typo in a type, a source, a schema urn or a version rule cannot hide behind a
// journey that has never seen a real message.
func TestEveryRecordedProducerExampleSatisfiesItsContract(t *testing.T) {
	r := loadRecorded(t)
	seen := map[string]bool{}
	for _, m := range r.Messages {
		c, ok := ContractByName(m.Message)
		if !ok {
			t.Errorf("%s/%s is recorded but the journey has no contract for it", m.Repo, m.Message)
			continue
		}
		seen[c.Name] = true
		if c.Producer != m.Repo {
			t.Errorf("%s is recorded from %s, the contract says %s", c.Name, m.Repo, c.Producer)
		}
		if !strings.Contains(m.KeyBinding, "subject") {
			t.Errorf("%s: the producer's key binding %q no longer says the key is the subject", c.Name, m.KeyBinding)
		}
		if len(m.Examples) == 0 {
			t.Errorf("%s has no recorded example", c.Name)
		}
		for _, ex := range m.Examples {
			e := asMessage(t, c.Topic, ex.Payload)
			if err := c.Check(e, e.Subject); err != nil {
				t.Errorf("%s example %q: %v", c.Name, ex.Name, err)
			}
		}
	}
	for _, c := range Contracts {
		if !seen[c.Name] {
			t.Errorf("the contract of %s has no recorded producer example", c.Name)
		}
	}
}

func example(t *testing.T, name string) map[string]any {
	t.Helper()
	for _, m := range loadRecorded(t).Messages {
		if m.Message == name {
			out := map[string]any{}
			raw, _ := json.Marshal(m.Examples[0].Payload)
			_ = json.Unmarshal(raw, &out)
			return out
		}
	}
	t.Fatalf("no recorded example of %s", name)
	return nil
}

// TestACheckNamesWhatIsWrong: each deviation of a message from its contract is refused with a message that
// names the field, and the key is judged on its own, never inferred from the subject.
func TestACheckNamesWhatIsWrong(t *testing.T) {
	c, _ := ContractByName("CoverageGapDetected")
	good := example(t, "CoverageGapDetected")
	subject := good["subject"].(string)
	build := func(mut func(map[string]any), key string) Event {
		p := map[string]any{}
		raw, _ := json.Marshal(good)
		_ = json.Unmarshal(raw, &p)
		if mut != nil {
			mut(p)
		}
		raw, _ = json.Marshal(p)
		e, err := Parse(c.Topic, 1, 3, []byte(key), raw)
		if err != nil {
			t.Fatal(err)
		}
		return e
	}
	cases := []struct {
		name string
		ev   Event
		want string
	}{
		{"the good one", build(nil, subject), ""},
		{"no key at all", build(nil, ""), "no Kafka key"},
		{"a key that is not the subject", build(nil, "WH1/other/PICK"), "is not the subject"},
		{"another topic", func() Event { e := build(nil, subject); e.Topic = "warehouse.other.events"; return e }(), "topic"},
		{"a subject that is not the one expected", build(func(p map[string]any) { p["subject"] = "WH1/other/PICK" }, "WH1/other/PICK"), "subject"},
		{"another type", build(func(p map[string]any) {
			p["type"] = "com.warehouse.wms.workforce-scheduling.coverage.CoverageGapClosed"
		}, subject), "type"},
		{"another source", build(func(p map[string]any) { p["source"] = "/warehouse/somebody-else" }, subject), "source"},
		{"another schema", build(func(p map[string]any) {
			p["dataschema"] = "urn:warehouse:workforce-scheduling:events:CoverageGapDetected:v2"
		}, subject), "dataschema"},
		{"not CloudEvents 1.0", build(func(p map[string]any) { p["specversion"] = "0.3" }, subject), "specversion"},
		{"no id", build(func(p map[string]any) { delete(p, "id") }, subject), "id"},
		{"no version", build(func(p map[string]any) { delete(p["data"].(map[string]any), "version") }, subject), "carries no whole-number"},
		{"a version of zero", build(func(p map[string]any) { p["data"].(map[string]any)["version"] = 0 }, subject), "version"},
		{"a fractional version", build(func(p map[string]any) { p["data"].(map[string]any)["version"] = 1.5 }, subject), "version"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := c.Check(tc.ev, subject)
			switch {
			case tc.want == "" && err != nil:
				t.Fatalf("a good message was refused: %v", err)
			case tc.want != "" && err == nil:
				t.Fatalf("a message with %s was accepted", tc.name)
			case tc.want != "" && !strings.Contains(err.Error(), tc.want):
				t.Fatalf("the refusal %q does not name %q", err, tc.want)
			}
		})
	}
}

// TestAnUnversionedContractNeverReadsAVersion: workforce-management's clock-in fact has no version; the
// contract must not demand one (and a version it happens to carry is not read).
func TestAnUnversionedContractNeverReadsAVersion(t *testing.T) {
	c, _ := ContractByName("AssociateShiftStarted")
	if c.Versioned {
		t.Fatal("AssociateShiftStarted carries no version in the producer's contract")
	}
	e := asMessage(t, c.Topic, example(t, "AssociateShiftStarted"))
	if err := c.Check(e, e.Subject); err != nil {
		t.Fatal(err)
	}
	if _, ok := e.Version(); ok {
		t.Fatal("a version was read from a message that has none")
	}
}

func TestParseRefusesWhatIsNotACloudEvent(t *testing.T) {
	for name, value := range map[string]string{"not json": "{", "no type": `{"specversion":"1.0","id":"x"}`, "data is a list": `{"specversion":"1.0","id":"x","type":"t","data":[1]}`} {
		if _, err := Parse("t", 0, 0, []byte("k"), []byte(value)); err == nil {
			t.Errorf("%s was parsed", name)
		}
	}
}

// ---- finding and ordering ----------------------------------------------------------------------------

func ev(typ, subject string, version int) Event {
	return Event{Type: typ, Subject: subject, Key: subject, Data: map[string]any{"version": float64(version)}}
}

func TestFindMatchesTheWholeTypeAndTheWholeSubject(t *testing.T) {
	events := []Event{
		ev("a.CoverageGapDetected", "WH1/S/PICK", 1),
		ev("a.CoverageGapDetected", "WH1/S/PICKX", 2),
		ev("a.CoverageGapDetectedV2", "WH1/S/PICK", 3),
		ev("a.CoverageGapDetected", "WH1/S/PICK", 4),
	}
	got := Find(events, "a.CoverageGapDetected", "WH1/S/PICK")
	if len(got) != 2 {
		t.Fatalf("found %d, want exactly the two events of that type and subject: %+v", len(got), got)
	}
}

func TestLatestIsTheHighestVersionNotTheLastRead(t *testing.T) {
	events := []Event{ev("t", "s", 3), ev("t", "s", 5), ev("t", "s", 4)}
	got, ok := Latest(events)
	if !ok || mustVersion(t, got) != 5 {
		t.Fatalf("latest = %+v, want version 5", got)
	}
	if _, ok := Latest(nil); ok {
		t.Fatal("no event has no latest")
	}
}

func mustVersion(t *testing.T, e Event) int64 {
	t.Helper()
	v, ok := e.Version()
	if !ok {
		t.Fatalf("no version in %+v", e)
	}
	return v
}

func TestAmongEqualVersionsTheLastReadIsTheLatest(t *testing.T) {
	a, b := ev("t", "s", 4), ev("t", "s", 4)
	a.ID, b.ID = "first", "second"
	if got, _ := Latest([]Event{a, b}); got.ID != "second" {
		t.Fatalf("latest = %q, want the last read of two equal versions", got.ID)
	}
	un := Event{Type: "t", Subject: "s", ID: "unversioned"}
	if got, _ := Latest([]Event{ev("t", "s", 1), un}); got.ID == "unversioned" {
		t.Fatal("an event without a version beat one with")
	}
}

func TestVersionsOfOneSubjectAreOrderedPerPartitionOnly(t *testing.T) {
	hi, lo := ev("t", "s", 5), ev("t", "s", 2)
	hi.Partition, lo.Partition = 0, 1
	if err := OrderedPerSubject([]Event{hi, lo}); err != nil {
		t.Fatalf("Kafka orders one partition, not the read order across two: %v", err)
	}
}

func TestVersionsOfOneSubjectNeverGoBackwardsInOnePartition(t *testing.T) {
	ok := []Event{ev("t", "s", 1), ev("t", "s", 2), ev("t", "other", 1), ev("t", "s", 2)}
	if err := OrderedPerSubject(ok); err != nil {
		t.Fatalf("a repeat of a version (a redelivery) is allowed: %v", err)
	}
	bad := []Event{ev("t", "s", 1), ev("t", "s", 3), ev("t", "s", 2)}
	if err := OrderedPerSubject(bad); err == nil || !strings.Contains(err.Error(), "s") {
		t.Fatalf("a version that goes back was accepted: %v", err)
	}
}

func TestKeysAreTheOnesTheProducersDocument(t *testing.T) {
	for got, want := range map[string]string{
		CoverageSubject("WH1", "0194", "PICK"):                        "WH1/0194/PICK",
		FlexSubject("WH1", "0194", "PICK"):                            "WH1/0194/PICK",
		AdherenceSubject("WH1", "0194", "A-1"):                        "WH1/0194/A-1",
		LabourPlanSubject("SIM1", "SHIFT-AM", "PICK"):                 "SIM1/SHIFT-AM/PICK",
		ScheduleSubject("WH1", "2026-12-21", "2027-01-17"):            "WH1/2026-12-21/2027-01-17",
		AssignmentSubject("WH1", "2026-12-21", "2027-01-17", "EMP-1"): "WH1/2026-12-21/2027-01-17/EMP-1",
	} {
		if got != want {
			t.Errorf("subject %q, want %q", got, want)
		}
	}
}

// ---- the poll ----------------------------------------------------------------------------------------

// fakeClock advances only when Sleep is called, so a poll can be driven past its deadline without waiting.
type fakeClock struct {
	now    time.Time
	sleeps int
}

func (c *fakeClock) Now() time.Time        { return c.now }
func (c *fakeClock) Sleep(d time.Duration) { c.now = c.now.Add(d); c.sleeps++ }

func TestEventuallyStopsAtOnceOnSuccess(t *testing.T) {
	c := &fakeClock{now: time.Unix(0, 0)}
	calls := 0
	err := Eventually(c, time.Minute, time.Second, func() error {
		calls++
		if calls < 3 {
			return errors.New("not yet")
		}
		return nil
	})
	if err != nil || calls != 3 || c.sleeps != 2 {
		t.Fatalf("err=%v calls=%d sleeps=%d, want nil, 3 calls and 2 pauses", err, calls, c.sleeps)
	}
}

// TestEventuallyGivesUpAtItsDeadlineAndReportsTheLastObservation: a condition that never holds ends the poll
// after the timeout on the injected clock, with the last thing seen in the error, never loops without bound.
func TestEventuallyGivesUpAtItsDeadlineAndReportsTheLastObservation(t *testing.T) {
	c := &fakeClock{now: time.Unix(0, 0)}
	calls := 0
	done := make(chan error, 1)
	go func() {
		done <- Eventually(c, 10*time.Second, time.Second, func() error {
			calls++
			if calls > 1000 {
				return nil // a poll with no deadline would end here, as a pass: the test must see that as the bug
			}
			return errors.New("gap is 2")
		})
	}()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "gap is 2") || !strings.Contains(err.Error(), "10s") {
			t.Fatalf("err = %v, want a timeout naming 10s and the last observation", err)
		}
		if calls > 12 {
			t.Fatalf("%d calls for a 10 s deadline at a 1 s pace", calls)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the poll did not end: no deadline")
	}
}

func TestEventuallyChecksOnceMoreAtTheDeadline(t *testing.T) {
	c := &fakeClock{now: time.Unix(0, 0)}
	calls := 0
	err := Eventually(c, 3*time.Second, time.Second, func() error {
		calls++
		if c.now.Sub(time.Unix(0, 0)) >= 3*time.Second {
			return nil
		}
		return errors.New("early")
	})
	if err != nil {
		t.Fatalf("a condition that holds exactly at the deadline was reported as a timeout: %v (%d calls)", err, calls)
	}
}

func TestEventuallyRefusesANonPositiveInterval(t *testing.T) {
	c := &fakeClock{now: time.Unix(0, 0)}
	if err := Eventually(c, time.Second, 0, func() error { return errors.New("x") }); err == nil || !strings.Contains(err.Error(), "interval") {
		t.Fatalf("err = %v, want a refusal naming the interval (a zero pause would spin)", err)
	}
}

// ---- what the steps decide -------------------------------------------------------------------------------

func gapEv(subject string, version, gap int) Event {
	return Event{Type: "t.CoverageGapDetected", Subject: subject, Key: subject,
		Data: map[string]any{"version": float64(version), "gap_heads": float64(gap)}}
}

func TestGapsInOrderTakesTheAnnouncementsByAscendingVersionNotArrivalOrder(t *testing.T) {
	const s = "WH1/S/PICK"
	// read out of order across partitions' arrival, plus a redelivery of version 2
	events := []Event{gapEv(s, 3, 0), gapEv(s, 1, 2), gapEv(s, 2, 1), gapEv(s, 2, 1), gapEv("WH1/S/PACK", 9, 7)}
	last, err := GapsInOrder(events, "t.CoverageGapDetected", s, []int64{2, 1, 0})
	if err != nil || last != 3 {
		t.Fatalf("last=%d err=%v, want the gaps 2,1,0 and the last version 3", last, err)
	}
	if _, err := GapsInOrder(events, "t.CoverageGapDetected", s, []int64{2, 0}); err == nil {
		t.Fatal("a missing announcement (gap 1) was accepted")
	}
	if _, err := GapsInOrder(events, "t.CoverageGapDetected", s, []int64{0, 1, 2}); err == nil {
		t.Fatal("the reverse order was accepted")
	}
	if _, err := GapsInOrder(nil, "t.CoverageGapDetected", s, nil); err == nil {
		t.Fatal("no announcement at all was accepted")
	}
	clash := []Event{gapEv(s, 2, 1), gapEv(s, 2, 0)}
	if _, err := GapsInOrder(clash, "t.CoverageGapDetected", s, []int64{1}); err == nil || !strings.Contains(err.Error(), "same version") {
		t.Fatalf("two gaps at one version: %v", err)
	}
}

func TestNamedMatchesTheValueTheProducerWrote(t *testing.T) {
	e := Event{Type: "t", Subject: "s", Data: map[string]any{"gap_heads": float64(2), "outcome": "no_show"}}
	if len(Named([]Event{e}, "t", "s", "gap_heads", 2)) != 1 || len(Named([]Event{e}, "t", "s", "gap_heads", int64(2))) != 1 {
		t.Error("the number 2 was not matched")
	}
	if len(Named([]Event{e}, "t", "s", "gap_heads", "2")) != 0 {
		t.Error("the string \"2\" matched the number 2")
	}
	if len(Named([]Event{e}, "t", "s", "outcome", "no_show")) != 1 || len(Named([]Event{e}, "t", "s", "outcome", "late")) != 0 {
		t.Error("the string member was not compared exactly")
	}
	if len(Named([]Event{e}, "t", "other", "outcome", "no_show")) != 0 {
		t.Error("another subject matched")
	}
}

func TestAShiftStartsOnTheNextWholeMinuteAtLeastNMinutesAhead(t *testing.T) {
	at := func(s string) time.Time {
		v, err := time.Parse(time.RFC3339Nano, s)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	for now, want := range map[string]string{
		"2026-12-27T10:00:00Z":      "2026-12-27T10:03:00Z", // already whole: exactly 3 minutes
		"2026-12-27T10:00:00.5Z":    "2026-12-27T10:04:00Z",
		"2026-12-27T10:00:30Z":      "2026-12-27T10:04:00Z",
		"2026-12-27T23:58:59Z":      "2026-12-28T00:02:00Z", // across midnight
		"2026-12-27T10:00:30-03:00": "2026-12-27T13:04:00Z", // any zone in, UTC out
	} {
		got := ShiftStart(at(now), 3)
		if !got.Equal(at(want)) || got.Location() != time.UTC {
			t.Errorf("ShiftStart(%s, 3) = %s, want %s", now, got.Format(time.RFC3339Nano), want)
		}
		if got.Sub(at(now)) < 3*time.Minute {
			t.Errorf("ShiftStart(%s, 3) is only %s ahead", now, got.Sub(at(now)))
		}
	}
}

func TestTheNoShowWaitCoversTheLimitAndNeverUndercutsTheSlack(t *testing.T) {
	now := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	start := now.Add(3 * time.Minute)
	if got := NoShowWait(now, start, time.Minute, 90*time.Second); got != 5*time.Minute+30*time.Second {
		t.Errorf("wait = %s, want 3m + 1m + 90s", got)
	}
	// 30 s past the limit: the sweeper has had no pass yet, so the wait is the whole slack, not what is left of it
	if got := NoShowWait(now.Add(3*time.Minute+time.Minute+30*time.Second), start, time.Minute, 90*time.Second); got != 90*time.Second {
		t.Errorf("wait 30 s after the limit = %s, want the whole slack", got)
	}
	// the limit has long passed: still the slack, never zero or negative (the sweeper needs a pass to run)
	if got := NoShowWait(now.Add(time.Hour), start, time.Minute, 90*time.Second); got != 90*time.Second {
		t.Errorf("wait after the limit = %s, want the slack", got)
	}
}

func TestTailKeepsTheEndOfARunToken(t *testing.T) {
	for _, tc := range []struct {
		run  string
		n    int
		want string
	}{{"0123456789abcdef", 6, "abcdef"}, {"abc", 6, "abc"}, {"abc", 3, "abc"}, {"abc", 0, ""}, {"abc", -1, ""}} {
		if got := Tail(tc.run, tc.n); got != tc.want {
			t.Errorf("Tail(%q, %d) = %q, want %q", tc.run, tc.n, got, tc.want)
		}
	}
}

// ---- Judge and Audit: the decisions of the steps that read a topic -----------------------------------------

// good builds a real producer example as a message read off the topic.
func good(t *testing.T, name, key string, mut func(map[string]any)) Event {
	t.Helper()
	p := example(t, name)
	if mut != nil {
		mut(p)
	}
	c, _ := ContractByName(name)
	raw, _ := json.Marshal(p)
	e, err := Parse(c.Topic, 2, 11, []byte(key), raw)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func TestJudgeAcceptsTheMessageThatMatchesAndNamesWhatItSawOtherwise(t *testing.T) {
	c, _ := ContractByName("CoverageGapDetected")
	subj := example(t, "CoverageGapDetected")["subject"].(string)
	opened := good(t, "CoverageGapDetected", subj, nil) // gap 3, version 2
	x := Expect{Contract: c, Subject: subj, Version: 2, Members: map[string]any{"gap_heads": 3, "required_heads": 15}}
	if got, err := x.Judge([]Event{opened}); err != nil || got.ID != opened.ID {
		t.Fatalf("judge = %v, %v; want the matching message", got.ID, err)
	}
	for name, mutate := range map[string]func(*Expect){
		"another version": func(x *Expect) { x.Version = 3 },
		"another gap":     func(x *Expect) { x.Members = map[string]any{"gap_heads": 2} },
		"another subject": func(x *Expect) { x.Subject = "WH1/other/PICK" },
	} {
		y := x
		mutate(&y)
		_, err := y.Judge([]Event{opened})
		if err == nil {
			t.Errorf("%s was accepted", name)
		} else if name != "another subject" && !strings.Contains(err.Error(), "seen") {
			t.Errorf("%s: the refusal %q does not list what was seen", name, err)
		}
	}
	if _, err := x.Judge(nil); err == nil || !strings.Contains(err.Error(), "yet") {
		t.Errorf("an empty topic: %v", err)
	}
}

// TestJudgeRefusesABadMessageEvenWhenAnotherOneMatches: one good announcement does not excuse a bad one about the
// same subject, and a message with the wrong key is refused although its payload is exactly what the step wants.
func TestJudgeRefusesABadMessageEvenWhenAnotherOneMatches(t *testing.T) {
	c, _ := ContractByName("CoverageGapDetected")
	subj := example(t, "CoverageGapDetected")["subject"].(string)
	x := Expect{Contract: c, Subject: subj, Version: 2, Members: map[string]any{"gap_heads": 3}}
	fine := good(t, "CoverageGapDetected", subj, nil)
	for name, bad := range map[string]Event{
		"wrong key":  good(t, "CoverageGapDetected", "WH1/other/PICK", func(p map[string]any) { p["id"] = "other-id" }),
		"no key":     good(t, "CoverageGapDetected", "", func(p map[string]any) { p["id"] = "other-id" }),
		"no version": good(t, "CoverageGapDetected", subj, func(p map[string]any) { p["id"] = "other-id"; delete(p["data"].(map[string]any), "version") }),
	} {
		if _, err := x.Judge([]Event{fine, bad}); err == nil {
			t.Errorf("%s: a bad message about the subject was excused by a good one", name)
		}
	}
	// the same message as the only one, with its key right, is fine
	if _, err := x.Judge([]Event{fine}); err != nil {
		t.Fatal(err)
	}
}

func TestAuditJudgesEveryMessageOfTheJourneyAndNothingElse(t *testing.T) {
	subj := example(t, "CoverageGapDetected")["subject"].(string)
	mineAll := func(Event) bool { return true }
	ok := good(t, "CoverageGapDetected", subj, nil)
	if n, err := Audit([]Event{ok}, TopicScheduling, mineAll); err != nil || n != 1 {
		t.Fatalf("n=%d err=%v, want one judged message", n, err)
	}
	// another producer's message type on the topic, and a message of another run, are not judged
	stranger := Event{Topic: TopicScheduling, Type: "com.other.Thing", Subject: "x"}
	if n, err := Audit([]Event{stranger, ok}, TopicScheduling, func(e Event) bool { return e.Type != "com.other.Thing" }); err != nil || n != 1 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	// a bad key among mine is refused, a bad key among others' is not mine to judge
	bad := good(t, "CoverageGapDetected", "WH1/other/PICK", func(p map[string]any) { p["id"] = "b" })
	if _, err := Audit([]Event{ok, bad}, TopicScheduling, mineAll); err == nil {
		t.Fatal("a message with a key that is not its subject passed the audit")
	}
	if n, err := Audit([]Event{ok, bad}, TopicScheduling, func(e Event) bool { return e.Key == subj }); err != nil || n != 1 {
		t.Fatalf("a message that is not mine was judged: n=%d err=%v", n, err)
	}
	// versions that fall inside a partition
	later := good(t, "CoverageGapDetected", subj, func(p map[string]any) { p["id"] = "later"; p["data"].(map[string]any)["version"] = 5 })
	if _, err := Audit([]Event{later, ok}, TopicScheduling, mineAll); err == nil {
		t.Fatal("version 2 read after version 5 passed the audit")
	}
	// the topic a type is not published on
	if n, err := Audit([]Event{ok}, TopicPlanning, mineAll); err != nil || n != 0 {
		t.Fatalf("a message was judged against a contract of another topic: n=%d err=%v", n, err)
	}
	// zero judged is the caller's to refuse
	if n, _ := Audit(nil, TopicScheduling, mineAll); n != 0 {
		t.Fatal("an empty topic judged something")
	}
}

// TestEventuallyNeverSleepsPastItsDeadline: the last pause is cut to what is left, so a timeout that is not a
// multiple of the interval is not overshot by up to an interval.
func TestEventuallyNeverSleepsPastItsDeadline(t *testing.T) {
	c := &fakeClock{now: time.Unix(0, 0)}
	if err := Eventually(c, 2500*time.Millisecond, time.Second, func() error { return errors.New("no") }); err == nil {
		t.Fatal("a condition that never holds returned nil")
	}
	if got := c.now.Sub(time.Unix(0, 0)); got != 2500*time.Millisecond {
		t.Fatalf("the poll ended at %s on the clock, want exactly its 2.5 s deadline", got)
	}
}
