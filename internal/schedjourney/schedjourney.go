// Package schedjourney holds the pure decisions of the scheduling journey (features/scheduling_journey.feature):
// what a CloudEvent read off a Kafka topic must look like for the journey to accept it, which of the events of
// a subject the journey is talking about, whether versions of one subject ever go backwards, and a poll that
// ends at its deadline. The godog steps in the module root do the I/O (REST and Kafka) and call these, so every
// rule has a unit test that needs no running fleet and every expectation is proven against the PRODUCERS' OWN
// recorded examples (testdata/producer-examples.json, held equal to their origin/develop by
// scripts/check-journey-examples.py).
package schedjourney

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"time"
)

// Event is one message of a topic: where it was read, the Kafka key it travelled under and the CloudEvent in
// its value. The key is read from the record and never inferred from the subject: a producer that publishes a
// good subject under another key breaks the ordering the contract promises and must be seen to.
type Event struct {
	Topic       string
	Partition   int
	Offset      int64
	Key         string
	SpecVersion string
	ID          string
	Type        string
	Source      string
	Subject     string
	DataSchema  string
	Data        map[string]any
}

// Parse reads the CloudEvent in value. It refuses a value that is not JSON, names no type, or carries a data
// member that is not an object; the contract checks (Check) are separate, so a malformed message can still be
// described by the step that finds it.
func Parse(topic string, partition int, offset int64, key, value []byte) (Event, error) {
	var m struct {
		SpecVersion string          `json:"specversion"`
		ID          string          `json:"id"`
		Type        string          `json:"type"`
		Source      string          `json:"source"`
		Subject     string          `json:"subject"`
		DataSchema  string          `json:"dataschema"`
		Data        json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(value, &m); err != nil {
		return Event{}, fmt.Errorf("%s/%d@%d is not JSON: %w", topic, partition, offset, err)
	}
	if m.Type == "" {
		return Event{}, fmt.Errorf("%s/%d@%d carries no CloudEvents type", topic, partition, offset)
	}
	var data map[string]any
	if len(m.Data) > 0 && string(m.Data) != "null" {
		if err := json.Unmarshal(m.Data, &data); err != nil {
			return Event{}, fmt.Errorf("%s/%d@%d: data is not an object: %w", topic, partition, offset, err)
		}
	}
	return Event{Topic: topic, Partition: partition, Offset: offset, Key: string(key), SpecVersion: m.SpecVersion,
		ID: m.ID, Type: m.Type, Source: m.Source, Subject: m.Subject, DataSchema: m.DataSchema, Data: data}, nil
}

// Version is data.version when the message carries one that is a whole number.
func (e Event) Version() (int64, bool) {
	f, ok := e.Data["version"].(float64)
	if !ok || f != math.Trunc(f) {
		return 0, false
	}
	return int64(f), true
}

// Str is a string member of data, "" when absent or not a string.
func (e Event) Str(name string) string {
	s, _ := e.Data[name].(string)
	return s
}

// Int is a whole-number member of data.
func (e Event) Int(name string) (int64, bool) {
	f, ok := e.Data[name].(float64)
	if !ok || f != math.Trunc(f) {
		return 0, false
	}
	return int64(f), true
}

// Contract is what one message type promises on the wire, as its producer's AsyncAPI says it: the topic it is
// on, the CloudEvents type, source and data schema, and whether data carries a version. The key of every
// message of the journey is its subject (each key binding says "(the CloudEvents subject)").
type Contract struct {
	Name       string
	Producer   string
	Topic      string
	Type       string
	Source     string
	DataSchema string
	Versioned  bool
}

// The topics the journey reads.
const (
	TopicScheduling = "warehouse.workforce-scheduling.events"
	TopicPlanning   = "warehouse.warehouse-planning.events"
	TopicWorkforce  = "warehouse.workforce.events"
)

const (
	schedulingSource = "/warehouse/workforce-scheduling"
	planningSource   = "/warehouse/warehouse-planning"
	workforceSource  = "/warehouse/workforce-management"
)

func scheduling(name, family string) Contract {
	return Contract{Name: name, Producer: "workforce-scheduling", Topic: TopicScheduling,
		Type:   "com.warehouse.wms.workforce-scheduling." + family + "." + name,
		Source: schedulingSource, DataSchema: "urn:warehouse:workforce-scheduling:events:" + name + ":v1", Versioned: true}
}

// Contracts is every message the journey asserts on.
var Contracts = []Contract{
	{Name: "LabourPlanCommitted", Producer: "warehouse-planning", Topic: TopicPlanning,
		Type: "com.warehouse.wes.warehouse-planning.labourplan.LabourPlanCommitted", Source: planningSource,
		DataSchema: "urn:warehouse:warehouse-planning:events:LabourPlanCommitted:v1", Versioned: true},
	scheduling("ShiftScheduled", "shift"),
	scheduling("SchedulePublished", "schedule"),
	scheduling("AssociateScheduled", "schedule"),
	scheduling("CoverageGapDetected", "coverage"),
	scheduling("FlexOfferOpened", "flexoffer"),
	scheduling("FlexOfferAccepted", "flexoffer"),
	scheduling("FlexOfferClosed", "flexoffer"),
	scheduling("ScheduleAdherenceMissed", "adherence"),
	{Name: "AssociateShiftStarted", Producer: "workforce-management", Topic: TopicWorkforce,
		Type: "com.warehouse.wes.workforce-management.associate.AssociateShiftStarted", Source: workforceSource,
		DataSchema: "urn:warehouse:workforce-management:events:AssociateShiftStarted:v1", Versioned: false},
}

// ContractByName finds a contract by its message name.
func ContractByName(name string) (Contract, bool) {
	for _, c := range Contracts {
		if c.Name == name {
			return c, true
		}
	}
	return Contract{}, false
}

// Check judges one message against the contract and the subject the step expects. Every field it names is a
// separate refusal, in the order a reader of the producer's contract would check them, so a failing step says
// which promise broke: the topic, the CloudEvents envelope, the type, the source, the data schema, the
// subject, the Kafka key (which must be the subject, read from the record), the id and the version.
func (c Contract) Check(e Event, wantSubject string) error {
	switch {
	case e.Topic != "" && e.Topic != c.Topic:
		return fmt.Errorf("%s was read on topic %q, the producer publishes it on %q", c.Name, e.Topic, c.Topic)
	case e.SpecVersion != "1.0":
		return fmt.Errorf("%s: specversion %q, want CloudEvents 1.0", c.Name, e.SpecVersion)
	case e.Type != c.Type:
		return fmt.Errorf("type %q, want %q", e.Type, c.Type)
	case e.Source != c.Source:
		return fmt.Errorf("%s: source %q, want %q", c.Name, e.Source, c.Source)
	case e.DataSchema != c.DataSchema:
		return fmt.Errorf("%s: dataschema %q, want %q", c.Name, e.DataSchema, c.DataSchema)
	case e.Subject != wantSubject:
		return fmt.Errorf("%s: subject %q, want %q", c.Name, e.Subject, wantSubject)
	case e.Key == "":
		return fmt.Errorf("%s about %q travelled with no Kafka key: its events lose their order on one partition", c.Name, e.Subject)
	case e.Key != e.Subject:
		return fmt.Errorf("%s: Kafka key %q is not the subject %q the producer documents as its key", c.Name, e.Key, e.Subject)
	case strings.TrimSpace(e.ID) == "":
		return fmt.Errorf("%s about %q has no id: a consumer cannot dedupe it", c.Name, e.Subject)
	}
	if !c.Versioned {
		return nil
	}
	v, ok := e.Version()
	if !ok {
		return fmt.Errorf("%s about %q carries no whole-number data.version", c.Name, e.Subject)
	}
	if v < 1 {
		return fmt.Errorf("%s about %q has data.version %d, the first version is 1", c.Name, e.Subject, v)
	}
	return nil
}

// Find returns, in the order given, the events of exactly this type about exactly this subject. Both are
// compared whole, never as a substring, so a look-alike type or a longer key cannot be counted.
func Find(events []Event, eventType, subject string) []Event {
	var out []Event
	for _, e := range events {
		if e.Type == eventType && e.Subject == subject {
			out = append(out, e)
		}
	}
	return out
}

// Latest is the event with the highest data.version, the one a consumer that keeps the highest version would
// hold; among equal versions the last read wins. An event without a version never beats one with.
func Latest(events []Event) (Event, bool) {
	var best Event
	var bestV int64 = -1
	found := false
	for _, e := range events {
		v, ok := e.Version()
		if !ok {
			v = 0
		}
		if !found || v >= bestV {
			best, bestV, found = e, v, true
		}
	}
	return best, found
}

// OrderedPerSubject fails when, within one partition, the versions of one subject ever go backwards in the
// order they were read. A repeat of a version is a redelivery and is allowed (the producer's outbox is
// at-least-once); a version that falls is an ordering the key was meant to prevent.
func OrderedPerSubject(events []Event) error {
	type lane struct {
		partition int
		subject   string
		typ       string
	}
	last := map[lane]int64{}
	for _, e := range events {
		v, ok := e.Version()
		if !ok {
			continue
		}
		l := lane{e.Partition, e.Subject, e.Type}
		if prev, seen := last[l]; seen && v < prev {
			return fmt.Errorf("%s about %q: version %d read after version %d on partition %d", e.Type, e.Subject, v, prev, e.Partition)
		}
		last[l] = v
	}
	return nil
}

// ---- the subjects (= Kafka keys) the producers document ----------------------------------------------

// LabourPlanSubject is warehouse-planning's key, site_id/shift_id/path_id.
func LabourPlanSubject(site, shift, path string) string { return site + "/" + shift + "/" + path }

// CoverageSubject is workforce-scheduling's coverage key, site/scheduled_shift_id/path_id.
func CoverageSubject(site, scheduledShift, path string) string {
	return site + "/" + scheduledShift + "/" + path
}

// FlexSubject is the key of the three flex offer events, site/scheduled_shift_id/path.
func FlexSubject(site, scheduledShift, path string) string {
	return site + "/" + scheduledShift + "/" + path
}

// AdherenceSubject is the key of an adherence miss, site/scheduled_shift_id/associate_id.
func AdherenceSubject(site, scheduledShift, associate string) string {
	return site + "/" + scheduledShift + "/" + associate
}

// ScheduleSubject is the key of a roster, site/from/to.
func ScheduleSubject(site, from, to string) string { return site + "/" + from + "/" + to }

// AssignmentSubject is the key of one associate of a roster, site/from/to/associate_id.
func AssignmentSubject(site, from, to, associate string) string {
	return site + "/" + from + "/" + to + "/" + associate
}

// ---- what the journey's steps decide ------------------------------------------------------------------

// Named finds the events of this type about this subject whose data carries member == value (the value
// compared as the JSON number or string the producer wrote, so 2 matches 2 and "no_show" matches "no_show").
func Named(events []Event, eventType, subject, member string, value any) []Event {
	var out []Event
	for _, e := range Find(events, eventType, subject) {
		if sameJSON(e.Data[member], value) {
			out = append(out, e)
		}
	}
	return out
}

func sameJSON(got, want any) bool {
	switch w := want.(type) {
	case int:
		g, ok := got.(float64)
		return ok && g == float64(w)
	case int64:
		g, ok := got.(float64)
		return ok && g == float64(w)
	case string:
		g, ok := got.(string)
		return ok && g == w
	}
	return false
}

// GapsInOrder judges the announcements of one coverage row: the distinct gaps it announced, taken by
// ascending version, are exactly want, and the versions strictly rise from one to the next. A repeat of the
// same version (a redelivery) is one announcement. It returns the version of the last one so a step can compare
// it with the version the REST read shows.
func GapsInOrder(events []Event, eventType, subject string, want []int64) (lastVersion int64, err error) {
	byVersion := map[int64]int64{}
	var versions []int64
	for _, e := range Find(events, eventType, subject) {
		v, ok := e.Version()
		if !ok {
			return 0, fmt.Errorf("%s about %q carries no version", eventType, subject)
		}
		gap, ok := e.Int("gap_heads")
		if !ok {
			return 0, fmt.Errorf("%s about %q at version %d carries no gap_heads", eventType, subject, v)
		}
		if old, seen := byVersion[v]; seen && old != gap {
			return 0, fmt.Errorf("%s about %q announced gaps %d and %d at the same version %d", eventType, subject, old, gap, v)
		} else if !seen {
			versions = append(versions, v)
		}
		byVersion[v] = gap
	}
	sortInt64(versions)
	got := make([]int64, 0, len(versions))
	for _, v := range versions {
		got = append(got, byVersion[v])
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		return 0, fmt.Errorf("%s about %q announced the gaps %v by ascending version, want %v", eventType, subject, got, want)
	}
	if len(versions) == 0 {
		return 0, fmt.Errorf("%s about %q was never announced", eventType, subject)
	}
	return versions[len(versions)-1], nil
}

func sortInt64(s []int64) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j-1] > s[j]; j-- {
			s[j-1], s[j] = s[j], s[j-1]
		}
	}
}

// ShiftStart is the start of a shift that begins `minutes` from now: the first whole minute at or after
// now + minutes, in UTC (workforce-scheduling takes whole-minute instants, and a VET must close by it).
func ShiftStart(now time.Time, minutes int) time.Time {
	t := now.UTC().Add(time.Duration(minutes) * time.Minute)
	if t.Nanosecond() != 0 || t.Second() != 0 {
		t = t.Truncate(time.Minute).Add(time.Minute)
	}
	return t
}

// NoShowWait is how long a step may wait for a no show: from now until the shift has been missed for the
// service's limit, plus the slack the sweeper, the outbox relay and the broker need. Never negative.
func NoShowWait(now, shiftStart time.Time, noShowAfter, slack time.Duration) time.Duration {
	d := shiftStart.Add(noShowAfter).Sub(now) + slack
	if d < slack {
		return slack
	}
	return d
}

// Tail is the last n characters of a run token: a prepared run id is 32 hex characters and a shift code allows
// 32 in all, so an id that carries it is cut to the end of the token, as unique as the whole for the few sites
// one fleet holds. A token shorter than n is returned whole.
func Tail(run string, n int) string {
	if n <= 0 {
		return ""
	}
	if len(run) <= n {
		return run
	}
	return run[len(run)-n:]
}

// Expect is what one step says about the topic: the contract, the subject, the version it wants (0 = any) and
// the members of data that must equal what the step names.
type Expect struct {
	Contract Contract
	Subject  string
	Version  int64
	Members  map[string]any
}

// Judge decides whether the messages read so far satisfy the step, and returns the one that did. It refuses
// while no message of the contract's type about the subject exists, and it refuses a message that breaks the
// contract even when ANOTHER message of that subject matches the version and the members: a producer that
// publishes one good event and one bad one is not good. The error of a mismatch lists what was seen, so a
// failing step reads like a diff.
func (x Expect) Judge(events []Event) (Event, error) {
	c := x.Contract
	about := Find(events, c.Type, x.Subject)
	if len(about) == 0 {
		return Event{}, fmt.Errorf("no %s about %q has been published yet (%d message(s) of the topic read)", c.Name, x.Subject, len(events))
	}
	for _, e := range about {
		if err := c.Check(e, x.Subject); err != nil {
			return Event{}, fmt.Errorf("a %s about %q breaks its contract (partition %d, offset %d): %w", c.Name, x.Subject, e.Partition, e.Offset, err)
		}
	}
	for _, e := range about {
		if v, _ := e.Version(); x.Version != 0 && v != x.Version {
			continue
		}
		if memberDiffers(e, x.Members) == "" {
			return e, nil
		}
	}
	var seen []string
	for _, e := range about {
		v, _ := e.Version()
		picked := map[string]any{}
		for k := range x.Members {
			picked[k] = e.Data[k]
		}
		seen = append(seen, fmt.Sprintf("v%d %v", v, picked))
	}
	return Event{}, fmt.Errorf("%s about %q: none at version %d with %v; seen %s", c.Name, x.Subject, x.Version, x.Members, strings.Join(seen, "; "))
}

func memberDiffers(e Event, members map[string]any) string {
	for k, want := range members {
		if !sameJSON(e.Data[k], want) {
			return k
		}
	}
	return ""
}

// Audit is the catch-all over every message of a topic since the scenario's mark: each message of a journey
// type that mine claims must satisfy its contract (the key is the subject, the source and schema are the
// producer's, a version is a whole number from 1), and the versions of one subject never go backwards inside a
// partition. It returns how many messages it judged and refuses zero, because a catch-all that matched nothing
// would pass on a topic it never read.
func Audit(events []Event, topic string, mine func(Event) bool) (int, error) {
	checked := 0
	var judged []Event
	for _, e := range events {
		if !mine(e) {
			continue
		}
		for _, c := range Contracts {
			if c.Type == e.Type && c.Topic == topic {
				if err := c.Check(e, e.Subject); err != nil {
					return checked, fmt.Errorf("%s partition %d offset %d: %w", topic, e.Partition, e.Offset, err)
				}
				checked++
				judged = append(judged, e)
			}
		}
	}
	if err := OrderedPerSubject(judged); err != nil {
		return checked, fmt.Errorf("%s: %w", topic, err)
	}
	return checked, nil
}
