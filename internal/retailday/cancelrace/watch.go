// Package cancelrace judges the vendor cancel race of the retail day: a shopper cancel that reaches a group
// released to a vendor node, answered by the two-phase cancel of order-sourcing (ADR 0023) and
// vendor-connectivity (ADR 0017). It reads the integration topics only, through the read-only dlq.Source
// (Metadata, ListOffsets, Fetch: no consumer group, nothing committed).
//
// Every wait reads from a Mark taken BEFORE its stimulus, so a fact left by an earlier run, or raised before
// the stimulus, can never satisfy it. Exactly-once checks read again from the same mark to the end offsets
// taken AFTER the expected fact was seen, so a duplicate already on the log is counted.
package cancelrace

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/claudioed/warehouse-e2e/internal/retailday/dlq"
)

// Topics and CloudEvents types, read from each producer's origin/develop apis/asyncapi.yaml
// (order-sourcing 70bdd0c, vendor-connectivity 2674252, customer-ordering a2cb3b3).
const (
	TopicOrderSourcing      = "retailnetwork.order-sourcing.events"
	TopicVendorConnectivity = "retailnetwork.vendor-connectivity.events"

	osPrefix = "com.retailnetwork.commerce.order-sourcing.assignment."
	vcPrefix = "com.retailnetwork.partner.vendor-connectivity.purchaseorder."

	TypeFulfillmentReleasedToNode  = osPrefix + "FulfillmentReleasedToNode"
	TypeFulfillmentCancelRequested = osPrefix + "FulfillmentCancelRequested"
	TypeFulfillmentCancelled       = osPrefix + "FulfillmentCancelled"
	TypeFulfillmentCancelRefused   = osPrefix + "FulfillmentCancelRefused"
	TypeFulfillmentLocked          = osPrefix + "FulfillmentLocked"
	TypePurchaseOrderAccepted      = vcPrefix + "PurchaseOrderAccepted"
	TypePurchaseOrderCancelled     = vcPrefix + "PurchaseOrderCancelled"
	TypePurchaseOrderCancelRefused = vcPrefix + "PurchaseOrderCancelRefused"

	// ReasonCancelAfterAcknowledgement is the reason (order-sourcing) and the reasonCode (vendor-connectivity)
	// of a cancel the vendor's acceptance beat.
	ReasonCancelAfterAcknowledgement = "CANCEL_AFTER_ACKNOWLEDGEMENT"
)

// Fact is one CloudEvent of a watched topic. AssignmentID is the order-sourcing subject (its key) or the
// vendor-connectivity data.assignmentId (its key is the poNumber).
type Fact struct {
	Topic        string
	Offset       int64
	Type         string
	Subject      string
	AssignmentID string
	Data         map[string]any
}

// Str returns data[k] as a string ("" when absent).
func (f Fact) Str(k string) string {
	s, _ := f.Data[k].(string)
	return s
}

func (f Fact) String() string {
	return fmt.Sprintf("%s@%d %s subject=%s data=%v", f.Topic, f.Offset, short(f.Type), f.Subject, f.Data)
}

func short(t string) string { return t[strings.LastIndex(t, ".")+1:] }

// Mark is the end offset of every partition of the watched topics at one instant.
type Mark map[dlq.Partition]int64

// Watch reads facts of the watched topics from a Mark.
type Watch struct {
	Src    dlq.Source
	Topics []string
	Poll   time.Duration // between two reads of a wait (default 500ms)
}

// Mark takes the end offsets now. Take it BEFORE the stimulus a wait answers.
func (w Watch) Mark(ctx context.Context) (Mark, error) {
	all, err := w.Src.Topics(ctx)
	if err != nil {
		return nil, fmt.Errorf("cancelrace: list topics: %w", err)
	}
	want := map[string]bool{}
	for _, t := range w.Topics {
		want[t] = true
	}
	m := Mark{}
	for _, t := range all {
		if !want[t.Name] {
			continue
		}
		if t.Err != nil {
			return nil, fmt.Errorf("cancelrace: topic %s: %w", t.Name, t.Err)
		}
		delete(want, t.Name)
		for _, id := range t.Partitions {
			p := dlq.Partition{Topic: t.Name, ID: id}
			o, err := w.Src.Offsets(ctx, p)
			if err != nil {
				return nil, fmt.Errorf("cancelrace: offsets %s: %w", p, err)
			}
			m[p] = o.End
		}
	}
	if len(want) > 0 {
		return nil, fmt.Errorf("cancelrace: topics not on the broker: %v", keys(want))
	}
	return m, nil
}

// Since reads every fact from the mark to the end offsets of now, for one assignment. The second value is
// the end mark the read stopped at.
func (w Watch) Since(ctx context.Context, from Mark, assignmentID string) ([]Fact, Mark, error) {
	end, err := w.Mark(ctx)
	if err != nil {
		return nil, nil, err
	}
	var out []Fact
	for p, start := range from {
		msgs, err := w.Src.Read(ctx, p, start, end[p])
		if err != nil {
			return nil, nil, fmt.Errorf("cancelrace: read %s [%d,%d): %w", p, start, end[p], err)
		}
		for _, m := range msgs {
			f, ok := decode(p.Topic, m)
			if ok && f.AssignmentID == assignmentID {
				out = append(out, f)
			}
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Topic != out[j].Topic {
			return out[i].Topic < out[j].Topic
		}
		return out[i].Offset < out[j].Offset
	})
	return out, end, nil
}

// WaitFor reads from the mark until a fact of the assignment satisfies match, or timeout. On a timeout the
// error lists every fact of the assignment observed since the mark.
func (w Watch) WaitFor(ctx context.Context, from Mark, assignmentID, what string, timeout time.Duration, match func(Fact) bool) (Fact, error) {
	poll := w.Poll
	if poll <= 0 {
		poll = 500 * time.Millisecond
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var seen []Fact
	for {
		facts, _, err := w.Since(ctx, from, assignmentID)
		if err == nil {
			seen = facts
			for _, f := range facts {
				if match(f) {
					return f, nil
				}
			}
		}
		select {
		case <-ctx.Done():
			return Fact{}, fmt.Errorf("cancelrace: %s for %s not seen within %s (last read error: %v); observed since the mark:\n%s",
				what, assignmentID, timeout, err, Dump(seen))
		case <-time.After(poll):
		}
	}
}

// Dump renders observed facts for a failure message.
func Dump(facts []Fact) string {
	if len(facts) == 0 {
		return "  (nothing)"
	}
	var b strings.Builder
	for _, f := range facts {
		b.WriteString("  " + f.String() + "\n")
	}
	return b.String()
}

// decode accepts the CloudEvents structured envelope the fleet publishes.
func decode(topic string, m dlq.Message) (Fact, bool) {
	var ce struct {
		Type    string         `json:"type"`
		Subject string         `json:"subject"`
		Data    map[string]any `json:"data"`
	}
	if json.Unmarshal(m.Value, &ce) != nil || ce.Type == "" {
		return Fact{}, false
	}
	f := Fact{Topic: topic, Offset: m.Offset, Type: ce.Type, Subject: ce.Subject, Data: ce.Data}
	f.AssignmentID, _ = ce.Data["assignmentId"].(string)
	if f.AssignmentID == "" && topic == TopicOrderSourcing {
		f.AssignmentID = ce.Subject
	}
	return f, true
}

func keys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// IsType matches a fact by its CloudEvents type.
func IsType(t string) func(Fact) bool { return func(f Fact) bool { return f.Type == t } }

// Count counts the facts of a type.
func Count(facts []Fact, t string) int {
	n := 0
	for _, f := range facts {
		if f.Type == t {
			n++
		}
	}
	return n
}
