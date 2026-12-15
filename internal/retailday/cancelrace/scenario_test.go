package cancelrace

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/claudioed/warehouse-e2e/internal/retailday/dlq"
)

// fakeFleet is an in-memory broker (one partition per topic) plus the three services' cancel rules as their
// asyncapi documents them: order-sourcing ADR 0023, vendor-connectivity ADR 0017, customer-ordering
// RefuseGroupCancellation. handshake=false plays the released images (Cancel on RELEASED goes straight to
// FulfillmentCancelled); dupCancelled republishes FulfillmentCancelled (an at-least-once relay gone wrong).
type fakeFleet struct {
	mu           sync.Mutex
	log          map[string][][]byte
	handshake    bool
	dupCancelled bool
	settle       time.Duration

	c                     Case
	po, asg, group, order string
	cancelRequested       bool
	held                  bool
}

func newFleet(c Case) *fakeFleet {
	return &fakeFleet{log: map[string][][]byte{TopicOrderSourcing: nil, TopicVendorConnectivity: nil}, handshake: true,
		settle: 20 * time.Millisecond, c: c, po: "ISSUED", asg: "RELEASED", group: "PROMISED", order: "PLACED"}
}

// stale writes facts of the same assignment BEFORE the mark: a wait must never be satisfied by them.
func (f *fakeFleet) stale() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.emit(TopicOrderSourcing, TypeFulfillmentCancelled, map[string]any{"reason": "OLD_RUN"})
	f.emit(TopicOrderSourcing, TypeFulfillmentCancelRefused, map[string]any{"reason": ReasonCancelAfterAcknowledgement})
	f.emit(TopicVendorConnectivity, TypePurchaseOrderCancelled, nil)
	f.emit(TopicOrderSourcing, TypeFulfillmentCancelRequested, nil)
}

func (f *fakeFleet) emit(topic, typ string, data map[string]any) {
	if data == nil {
		data = map[string]any{}
	}
	data["assignmentId"] = f.c.AssignmentID
	subject := f.c.AssignmentID
	if topic == TopicVendorConnectivity {
		data["poNumber"], subject = f.c.PONumber, f.c.PONumber
	}
	b, _ := json.Marshal(map[string]any{"specversion": "1.0", "type": typ, "subject": subject, "data": data})
	f.log[topic] = append(f.log[topic], b)
}

// dlq.Source

func (f *fakeFleet) Topics(context.Context) ([]dlq.Topic, error) {
	return []dlq.Topic{{Name: TopicOrderSourcing, Partitions: []int{0}}, {Name: TopicVendorConnectivity, Partitions: []int{0}}, {Name: "unrelated", Partitions: []int{0}}}, nil
}

func (f *fakeFleet) Offsets(_ context.Context, p dlq.Partition) (dlq.Offsets, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return dlq.Offsets{End: int64(len(f.log[p.Topic]))}, nil
}

func (f *fakeFleet) Read(_ context.Context, p dlq.Partition, from, to int64) ([]dlq.Message, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []dlq.Message
	for i := from; i < to; i++ {
		out = append(out, dlq.Message{Offset: i, Value: f.log[p.Topic][i]})
	}
	return out, nil
}

// Shop

func (f *fakeFleet) Cancel(_ context.Context, _ string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.group != "PROMISED" {
		return true, nil // 409 cancel-after-lock
	}
	f.group = "CANCELLATION_REQUESTED"
	switch {
	case f.asg == "LOCKED":
		f.emit(TopicOrderSourcing, TypeFulfillmentCancelRefused, map[string]any{"reason": "CANCEL_AFTER_LOCK"})
		f.group = "LOCKED"
	case !f.handshake:
		f.cancelAssignment("CUSTOMER_REQUEST")
		if f.po == "ISSUED" {
			f.po = "CANCELLED"
			f.emit(TopicVendorConnectivity, TypePurchaseOrderCancelled, nil)
		}
	default:
		f.cancelRequested = true
		f.emit(TopicOrderSourcing, TypeFulfillmentCancelRequested, map[string]any{"releaseNo": 1, "reason": "CUSTOMER_REQUEST"})
		f.answerCancelRequest()
	}
	return false, nil
}

func (f *fakeFleet) Status(context.Context, string, int) (string, string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.order, f.group, nil
}

// Vendor

func (f *fakeFleet) Accept(context.Context, string) error {
	f.mu.Lock()
	f.po = "ACK_PROCESSING"
	f.mu.Unlock()
	time.AfterFunc(f.settle, f.settleAck)
	return nil
}

// vendor-connectivity AnswerCancelRequest.
func (f *fakeFleet) answerCancelRequest() {
	switch f.po {
	case "ISSUED":
		f.po = "CANCELLED"
		f.emit(TopicVendorConnectivity, TypePurchaseOrderCancelled, nil)
		f.onVendorAnswer(TypePurchaseOrderCancelled)
	case "ACK_PROCESSING":
		f.held = true
	case "ACCEPTED":
		f.emit(TopicVendorConnectivity, TypePurchaseOrderCancelRefused, map[string]any{"state": "ACCEPTED", "reasonCode": ReasonCancelAfterAcknowledgement})
		f.onVendorAnswer(TypePurchaseOrderCancelRefused)
	}
}

func (f *fakeFleet) settleAck() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.po = "ACCEPTED"
	f.emit(TopicVendorConnectivity, TypePurchaseOrderAccepted, nil)
	if f.held {
		f.emit(TopicVendorConnectivity, TypePurchaseOrderCancelRefused, map[string]any{"state": "ACCEPTED", "reasonCode": ReasonCancelAfterAcknowledgement})
	}
	f.onVendorAnswer(TypePurchaseOrderAccepted)
	if f.held {
		f.onVendorAnswer(TypePurchaseOrderCancelRefused)
	}
}

// order-sourcing on a vendor answer.
func (f *fakeFleet) onVendorAnswer(typ string) {
	switch {
	case f.asg != "RELEASED":
		return // already answered: no second fact
	case typ == TypePurchaseOrderCancelled && f.cancelRequested:
		f.cancelAssignment("CUSTOMER_REQUEST")
	case typ == TypePurchaseOrderAccepted || typ == TypePurchaseOrderCancelRefused:
		f.asg = "LOCKED"
		f.emit(TopicOrderSourcing, TypeFulfillmentLocked, nil)
		if f.cancelRequested {
			f.emit(TopicOrderSourcing, TypeFulfillmentCancelRefused, map[string]any{"reason": ReasonCancelAfterAcknowledgement})
		}
		f.group = "LOCKED" // customer-ordering FulfillmentLocked / RefuseGroupCancellation
	}
}

func (f *fakeFleet) cancelAssignment(reason string) {
	f.asg = "CANCELLED"
	f.emit(TopicOrderSourcing, TypeFulfillmentCancelled, map[string]any{"reason": reason})
	if f.dupCancelled {
		f.emit(TopicOrderSourcing, TypeFulfillmentCancelled, map[string]any{"reason": reason})
	}
	f.group, f.order = "CANCELLED", "CANCELLED"
}

var testCase = Case{OrderID: "ord-1", GroupNo: 1, AssignmentID: "asg-1", PONumber: "PO-1"}

var short2 = Timeouts{Fact: 300 * time.Millisecond, Status: 300 * time.Millisecond}

func watchOf(f *fakeFleet) Watch {
	return Watch{Src: f, Topics: []string{TopicOrderSourcing, TopicVendorConnectivity}, Poll: 10 * time.Millisecond}
}

func TestCancelBeforeAcceptanceEndsInOneFulfillmentCancelled(t *testing.T) {
	f := newFleet(testCase)
	f.stale()
	if err := CancelBeforeAcceptance(context.Background(), watchOf(f), f, testCase, short2); err != nil {
		t.Fatal(err)
	}
}

func TestCancelRacingAcceptanceEndsInOneFulfillmentCancelRefused(t *testing.T) {
	f := newFleet(testCase)
	f.stale()
	if err := CancelRacingAcceptance(context.Background(), watchOf(f), f, f, testCase, short2); err != nil {
		t.Fatal(err)
	}
}

func TestScenarioAFailsOnTheReleasedImagesWithoutTheHandshake(t *testing.T) {
	f := newFleet(testCase)
	f.handshake = false
	err := CancelBeforeAcceptance(context.Background(), watchOf(f), f, testCase, short2)
	if err == nil || !strings.Contains(err.Error(), "handshake is off or not deployed") {
		t.Fatalf("err = %v, want the handshake-off failure", err)
	}
}

func TestScenarioACountsADuplicateFulfillmentCancelled(t *testing.T) {
	f := newFleet(testCase)
	f.dupCancelled = true
	err := CancelBeforeAcceptance(context.Background(), watchOf(f), f, testCase, short2)
	if err == nil || !strings.Contains(err.Error(), "FulfillmentCancelled for asg-1: 2, want exactly 1") {
		t.Fatalf("err = %v, want the duplicate counted", err)
	}
}

func TestScenarioBReportsARaceTheLockWon(t *testing.T) {
	f := newFleet(testCase)
	f.asg = "LOCKED" // the acceptance reached order-sourcing first; customer-ordering not yet
	err := CancelRacingAcceptance(context.Background(), watchOf(f), f, f, testCase, short2)
	if err == nil || !strings.Contains(err.Error(), "handshake was not exercised") {
		t.Fatalf("err = %v, want ErrRaceMissed", err)
	}
}

func TestATimedOutWaitDumpsWhatWasObserved(t *testing.T) {
	f := newFleet(testCase)
	w := watchOf(f)
	mark, err := w.Mark(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	f.emit(TopicOrderSourcing, TypeFulfillmentLocked, nil)
	f.mu.Unlock()
	_, err = w.WaitFor(context.Background(), mark, "asg-1", "FulfillmentCancelled", 50*time.Millisecond, IsType(TypeFulfillmentCancelled))
	if err == nil || !strings.Contains(err.Error(), "FulfillmentLocked") {
		t.Fatalf("err = %v, want the observed FulfillmentLocked in the dump", err)
	}
}

func TestMarkRefusesAMissingTopic(t *testing.T) {
	f := newFleet(testCase)
	w := Watch{Src: f, Topics: []string{"retailnetwork.nope.events"}}
	if _, err := w.Mark(context.Background()); err == nil {
		t.Fatal("a topic missing from the broker must refuse the mark")
	}
}
