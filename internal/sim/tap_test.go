package sim

import (
	"context"
	"net"
	"testing"
	"time"
)

// TestTotalOnCountsTheGivenTopicsOnly: Total keys on the short type across every tapped topic, so
// two producers of the same short name add up; TotalOn counts the producer's own topics.
func TestTotalOnCountsTheGivenTopicsOnly(t *testing.T) {
	tap := &EventTap{Counts: map[string]map[string]int{
		"warehouse.work-planning.events": {"ShiftPlanCommitted": 2},
		"warehouse.workforce.events":     {"ShiftPlanCommitted": 1},
		"warehouse.workforce.analytics":  {"ShiftPlanCommitted": 3, "AssociateShiftStarted": 5},
	}}
	if got := tap.Total("ShiftPlanCommitted"); got != 6 {
		t.Fatalf("Total = %d, want 6 (every topic)", got)
	}
	if got := tap.TotalOn("ShiftPlanCommitted", "warehouse.workforce.events", "warehouse.workforce.analytics"); got != 4 {
		t.Fatalf("TotalOn workforce topics = %d, want 4", got)
	}
	if got := tap.TotalOn("ShiftPlanCommitted", "warehouse.untapped.events"); got != 0 {
		t.Fatalf("TotalOn an untapped topic = %d, want 0", got)
	}
	if got := tap.TotalOn("ShiftPlanCommitted"); got != 0 {
		t.Fatalf("TotalOn no topic = %d, want 0", got)
	}
}

// A reader that followed the broker's metadata dialled kafka-controller-0.kafka-controller-headless...,
// which no host resolves; the pinned dialer must connect to the configured address whatever it is asked for.
func TestPinnedDialerDialsTheConfiguredAddressWhateverTheMetadataNames(t *testing.T) {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	accepted := make(chan struct{}, 1)
	go func() {
		if c, err := ln.Accept(); err == nil {
			accepted <- struct{}{}
			c.Close()
		}
	}()
	d := PinnedDialer(ln.Addr().String())
	for _, asked := range []string{"kafka-controller-0.kafka-controller-headless.warehouse-systems.svc.cluster.local:9092", "localhost:9092"} {
		c, err := d.DialFunc(context.Background(), "tcp", asked)
		if err != nil {
			t.Fatalf("asked for %q: %v", asked, err)
		}
		c.Close()
		select {
		case <-accepted:
		case <-time.After(2 * time.Second):
			t.Fatalf("asked for %q: the listener never saw the connection", asked)
		}
		go func() {
			if c, err := ln.Accept(); err == nil {
				accepted <- struct{}{}
				c.Close()
			}
		}()
	}
}

func TestPinnedDialerIsIPv4Only(t *testing.T) {
	ln, err := net.Listen("tcp6", "[::1]:0")
	if err != nil {
		t.Skip("no IPv6 loopback here")
	}
	defer ln.Close()
	if c, err := PinnedDialer(ln.Addr().String()).DialFunc(context.Background(), "tcp", "x:1"); err == nil {
		c.Close()
		t.Fatal("a tcp4 dialer must not reach an IPv6-only listener")
	}
}
