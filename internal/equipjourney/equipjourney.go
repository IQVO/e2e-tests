// Package equipjourney holds the pure decisions of the equipment journey (features/equipment_journey.feature):
// which facts a Kafka scan proves, whether a consumer group has applied them, and how two capability lists
// compare. The godog steps in the module root do the I/O and call these, so each rule has a unit test that
// needs no running fleet (the root package cannot be tested offline: its TestMain runs the suite).
package equipjourney

import (
	"fmt"
	"sort"
	"strings"
)

// ShortRun returns the last n characters of a run token. A prepared run id is a 32-character hex string and a
// unit code allows 32 characters in all, so a code such as RT-<run> must be shortened; the tail of a random id
// is as unique as the whole of it for the few units one site holds.
func ShortRun(run string, n int) string {
	if n <= 0 {
		return ""
	}
	if len(run) <= n {
		return run
	}
	return run[len(run)-n:]
}

// SameSet reports whether both lists hold exactly the same members, whatever their order. A repeated member
// counts: a service that lists a capability twice is not answering the set the scenario asked for.
func SameSet(got, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	a := append([]string(nil), got...)
	b := append([]string(nil), want...)
	sort.Strings(a)
	sort.Strings(b)
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// Event is one CloudEvent read from a topic: its full type, its subject and its decoded data.
type Event struct {
	Type    string
	Subject string
	Data    map[string]any
}

// Count returns, in topic order, the events of exactly this type about exactly this subject. The type is
// compared whole (never as a substring) so a look-alike event name cannot be counted.
func Count(events []Event, eventType, subject string) []Event {
	var out []Event
	for _, e := range events {
		if e.Type == eventType && e.Subject == subject {
			out = append(out, e)
		}
	}
	return out
}

// Barrier is the highest offset, per partition, of the messages a scenario needs a consumer to have applied.
// A group commits the offset of the NEXT message after it applied one, so a partition is reached when the
// group's committed offset is above the highest offset noted for it.
type Barrier struct {
	highest map[int]int64
}

// Note records that the message at offset of partition is one the consumer must have applied.
func (b *Barrier) Note(partition int, offset int64) {
	if b.highest == nil {
		b.highest = map[int]int64{}
	}
	if cur, ok := b.highest[partition]; !ok || offset > cur {
		b.highest[partition] = offset
	}
}

// Reached reports whether the committed offsets (partition to next offset, -1 for a group that never committed
// there) cover every noted message; when they do not it names the first partition that waits. A barrier that
// notes nothing is never reached: it would pass before the facts were even seen on the topic.
func (b *Barrier) Reached(committed map[int]int64) (bool, string) {
	if len(b.highest) == 0 {
		return false, "no message of the scenario has been seen on the topic yet"
	}
	parts := make([]int, 0, len(b.highest))
	for p := range b.highest {
		parts = append(parts, p)
	}
	sort.Ints(parts)
	var waiting []string
	for _, p := range parts {
		got, ok := committed[p]
		if !ok || got <= b.highest[p] {
			have := "nothing committed"
			if ok {
				have = fmt.Sprintf("committed %d", got)
			}
			waiting = append(waiting, fmt.Sprintf("partition %d needs a commit above offset %d (%s)", p, b.highest[p], have))
		}
	}
	if len(waiting) > 0 {
		return false, strings.Join(waiting, "; ")
	}
	return true, ""
}
