package cancelrace

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Shop is the shopper side over published REST: the storefront-bff cancel
// (`POST /orders/{id}/cancellations`) and customer-ordering's order read.
type Shop interface {
	// Cancel asks for the cancellation. refused is true on 409 cancel-after-lock (customer-ordering had
	// already locked every group): nothing was sent to order-sourcing.
	Cancel(ctx context.Context, orderID string) (refused bool, err error)
	// Status reads the order status and the status of one group.
	Status(ctx context.Context, orderID string, groupNo int) (order, group string, err error)
}

// Vendor is the vendor side over vendor-connectivity's REST: `POST /vendor/acknowledgements` ACCEPT with every
// line echoed (202; the order is ACK_PROCESSING until the transaction settles).
type Vendor interface {
	Accept(ctx context.Context, poNumber string) error
}

// Case is one released, vendor-sourced group of a placed order: the assignment order-sourcing released and the
// purchase order vendor-connectivity issued for it (state ISSUED, not acknowledged).
type Case struct {
	OrderID      string
	GroupNo      int
	AssignmentID string
	PONumber     string
}

// Timeouts of one scenario. Zero values take the defaults.
type Timeouts struct {
	Fact   time.Duration // one awaited Kafka fact (default 2m: two relays and two consumers)
	Status time.Duration // the customer order reaching its state (default 2m)
}

func (t Timeouts) withDefaults() Timeouts {
	if t.Fact <= 0 {
		t.Fact = 2 * time.Minute
	}
	if t.Status <= 0 {
		t.Status = 2 * time.Minute
	}
	return t
}

// ErrRaceMissed: scenario B did not exercise the handshake (the lock reached customer-ordering or
// order-sourcing before the cancel). It is not a pass: the caller retries with a fresh order or reports it.
var ErrRaceMissed = errors.New("cancelrace: the acceptance settled before the cancel reached order-sourcing; the handshake was not exercised")

// CancelBeforeAcceptance is scenario A: the cancel reaches an ISSUED purchase order. Expected: the handshake
// runs (FulfillmentCancelRequested), vendor-connectivity cancels the order (PurchaseOrderCancelled),
// order-sourcing raises exactly one FulfillmentCancelled and no FulfillmentCancelRefused, and the customer
// order reads CANCELLED.
func CancelBeforeAcceptance(ctx context.Context, w Watch, sh Shop, c Case, to Timeouts) error {
	to = to.withDefaults()
	mark, err := w.Mark(ctx) // before the stimulus
	if err != nil {
		return err
	}
	refused, err := sh.Cancel(ctx, c.OrderID)
	if err != nil {
		return fmt.Errorf("cancel %s: %w", c.OrderID, err)
	}
	if refused {
		return fmt.Errorf("cancel %s: 409 cancel-after-lock on a group whose purchase order is still ISSUED", c.OrderID)
	}
	if _, err := w.WaitFor(ctx, mark, c.AssignmentID, "FulfillmentCancelRequested", to.Fact, IsType(TypeFulfillmentCancelRequested)); err != nil {
		return fmt.Errorf("the vendor cancel handshake is off or not deployed: %w", err)
	}
	if _, err := w.WaitFor(ctx, mark, c.AssignmentID, "PurchaseOrderCancelled", to.Fact, IsType(TypePurchaseOrderCancelled)); err != nil {
		return err
	}
	if _, err := w.WaitFor(ctx, mark, c.AssignmentID, "FulfillmentCancelled", to.Fact, IsType(TypeFulfillmentCancelled)); err != nil {
		return err
	}
	facts, _, err := w.Since(ctx, mark, c.AssignmentID) // re-read to the end offsets after the expected fact
	if err != nil {
		return err
	}
	if n := Count(facts, TypeFulfillmentCancelled); n != 1 {
		return fmt.Errorf("FulfillmentCancelled for %s: %d, want exactly 1; observed:\n%s", c.AssignmentID, n, Dump(facts))
	}
	if n := Count(facts, TypePurchaseOrderCancelled); n != 1 {
		return fmt.Errorf("PurchaseOrderCancelled for %s: %d, want exactly 1; observed:\n%s", c.AssignmentID, n, Dump(facts))
	}
	if n := Count(facts, TypeFulfillmentCancelRefused) + Count(facts, TypePurchaseOrderCancelRefused); n != 0 {
		return fmt.Errorf("a cancel refusal for %s on an ISSUED order: %d; observed:\n%s", c.AssignmentID, n, Dump(facts))
	}
	return waitStatus(ctx, sh, c, "CANCELLED", "", to.Status)
}

// CancelRacingAcceptance is scenario B: the vendor accepts, then the cancel arrives while the acceptance is
// settling. Expected: exactly one FulfillmentCancelRefused (reason CANCEL_AFTER_ACKNOWLEDGEMENT), no
// FulfillmentCancelled, exactly one PurchaseOrderCancelRefused (reasonCode CANCEL_AFTER_ACKNOWLEDGEMENT),
// and the customer group LOCKED. ErrRaceMissed when the lock won before the cancel reached order-sourcing.
func CancelRacingAcceptance(ctx context.Context, w Watch, sh Shop, v Vendor, c Case, to Timeouts) error {
	to = to.withDefaults()
	mark, err := w.Mark(ctx) // before both stimuli
	if err != nil {
		return err
	}
	if err := v.Accept(ctx, c.PONumber); err != nil {
		return fmt.Errorf("accept %s: %w", c.PONumber, err)
	}
	refused, err := sh.Cancel(ctx, c.OrderID)
	if err != nil {
		return fmt.Errorf("cancel %s: %w", c.OrderID, err)
	}
	if refused {
		return ErrRaceMissed
	}
	got, err := w.WaitFor(ctx, mark, c.AssignmentID, "FulfillmentCancelRefused", to.Fact, IsType(TypeFulfillmentCancelRefused))
	if err != nil {
		return err
	}
	facts, _, err := w.Since(ctx, mark, c.AssignmentID)
	if err != nil {
		return err
	}
	if Count(facts, TypeFulfillmentCancelRequested) == 0 {
		return fmt.Errorf("%w (refused with %q); observed:\n%s", ErrRaceMissed, got.Str("reason"), Dump(facts))
	}
	if got.Str("reason") != ReasonCancelAfterAcknowledgement {
		return fmt.Errorf("FulfillmentCancelRefused reason %q, want %s; observed:\n%s", got.Str("reason"), ReasonCancelAfterAcknowledgement, Dump(facts))
	}
	po, err := w.WaitFor(ctx, mark, c.AssignmentID, "PurchaseOrderCancelRefused", to.Fact, IsType(TypePurchaseOrderCancelRefused))
	if err != nil {
		return err
	}
	if po.Str("reasonCode") != ReasonCancelAfterAcknowledgement {
		return fmt.Errorf("PurchaseOrderCancelRefused reasonCode %q, want %s", po.Str("reasonCode"), ReasonCancelAfterAcknowledgement)
	}
	facts, _, err = w.Since(ctx, mark, c.AssignmentID) // re-read to the end offsets after the last expected fact
	if err != nil {
		return err
	}
	for typ, want := range map[string]int{TypeFulfillmentCancelRefused: 1, TypePurchaseOrderCancelRefused: 1, TypeFulfillmentCancelled: 0, TypePurchaseOrderCancelled: 0} {
		if n := Count(facts, typ); n != want {
			return fmt.Errorf("%s for %s: %d, want %d; observed:\n%s", short(typ), c.AssignmentID, n, want, Dump(facts))
		}
	}
	return waitStatus(ctx, sh, c, "", "LOCKED", to.Status)
}

// waitStatus polls the customer order until the order (when wantOrder is set) and the group (when wantGroup
// is set) read the wanted states; the last read is in the error.
func waitStatus(ctx context.Context, sh Shop, c Case, wantOrder, wantGroup string, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var order, group string
	var err error
	for {
		order, group, err = sh.Status(ctx, c.OrderID, c.GroupNo)
		if err == nil && (wantOrder == "" || order == wantOrder) && (wantGroup == "" || group == wantGroup) {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("order %s group %d read order=%q group=%q (err %v) after %s, want order=%q group=%q",
				c.OrderID, c.GroupNo, order, group, err, timeout, wantOrder, wantGroup)
		case <-time.After(500 * time.Millisecond):
		}
	}
}
