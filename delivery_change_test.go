// Steps of features/delivery_change.feature (EP-10). The order chain is built in
// retail_chain_test.go, the line haul in network_test.go.
package main

import (
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"time"

	"github.com/cucumber/godog"
)

func registerDeliveryChangeSteps(sc *godog.ScenarioContext, w *world) {
	sc.Step(`^a retail network with delivery stations "([^"]*)" and fulfilment centres "([^"]*)"$`, w.aRetailNetwork)
	sc.Step(`^order "([^"]*)" is checked out for station "([^"]*)" and accepted by the vendor$`, w.checkout)
	sc.Step(`^the shopper moves order "([^"]*)" to the first later day offered$`, w.moveToLaterDay)
	sc.Step(`^the delivery change of order "([^"]*)" is applied$`, w.changeApplied)
	sc.Step(`^the promise of order "([^"]*)" is revised to that day at the shopper's request$`, w.promiseRevisedToDay)
	sc.Step(`^no delay notice is decided for order "([^"]*)"$`, w.noDelayNotice)
	sc.Step(`^the package of order "([^"]*)" is labelled and arrives at its station$`, w.packageArrives)
	sc.Step(`^the package of order "([^"]*)" waits in the wave of that day and in no earlier one$`, w.waitsInWaveOfDay)
	sc.Step(`^the package of order "([^"]*)" waits in the earliest wave$`, w.waitsInEarliestWave)
	sc.Step(`^moving order "([^"]*)" to a later day is refused as not eligible$`, w.moveRefused)
	sc.Step(`^the promise of order "([^"]*)" is not revised$`, w.promiseNotRevised)
}

func (w *world) changeOptions(o *retailOrder) (map[string]any, error) {
	out, err := w.expect(http.MethodGet, customerOrderingURL+"/orders/"+o.id+"/delivery-change-options", nil, 200)
	if err != nil {
		return nil, err
	}
	groups := items(out, "groups")
	if len(groups) != 1 {
		return nil, fmt.Errorf("order %s has %d groups in its options: %v", o.id, len(groups), out)
	}
	return groups[0], nil
}

func (w *world) promisedWindow(o *retailOrder) (time.Time, time.Time, error) {
	p, err := w.promise(o)
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	return promiseWindow(p)
}

func (w *world) moveToLaterDay(label string) error {
	o := w.retail.orders[label]
	if err := eventuallyWithin(retailWait, func() error {
		g, err := w.changeOptions(o)
		if err != nil {
			return err
		}
		days := items(g, "days")
		if g["eligible"] != true || len(days) == 0 {
			return fmt.Errorf("order %s is not eligible: %v", o.id, g)
		}
		o.day = text(days[0], "deliveryDay")
		return nil
	}); err != nil {
		return err
	}
	earliest, _, err := w.promisedWindow(o)
	if err != nil {
		return err
	}
	if want := earliest.UTC().AddDate(0, 0, 1).Format(time.DateOnly); o.day != want {
		return fmt.Errorf("first later day offered is %s, want the next day %s", o.day, want)
	}
	change, err := w.expect(http.MethodPost, customerOrderingURL+"/orders/"+o.id+"/delivery-changes",
		map[string]any{"groupNo": 1, "kind": "LATER_DAY", "deliveryDay": o.day}, 202)
	if err != nil {
		return err
	}
	if change["state"] != "REQUESTED" || change["notBeforeDate"] != o.day {
		return fmt.Errorf("delivery change answered %v, want REQUESTED for %s", change, o.day)
	}
	return nil
}

func (w *world) changeApplied(label string) error {
	o := w.retail.orders[label]
	if err := eventuallyWithin(retailWait, func() error {
		g, err := w.changeOptions(o)
		if err != nil {
			return err
		}
		change, _ := g["change"].(map[string]any)
		if change["state"] != "APPLIED" {
			return fmt.Errorf("delivery change of order %s is %v", o.id, change)
		}
		return nil
	}); err != nil {
		return err
	}
	_, err := exactEvents(customerOrderingTopic, "DeliveryChangeApplied", 1, withData("orderId", o.id))
	return err
}

func (w *world) promiseRevisedToDay(label string) error {
	o := w.retail.orders[label]
	if err := eventuallyWithin(retailWait, func() error {
		p, err := w.promise(o)
		if err != nil {
			return err
		}
		earliest, _, err := promiseWindow(p)
		if err != nil {
			return err
		}
		revisions := items(p, "revisions")
		if p["state"] != "CONFIRMED" || len(revisions) != 1 || revisions[0]["reason"] != "CUSTOMER_REQUESTED" ||
			earliest.UTC().Format(time.DateOnly) != o.day {
			return fmt.Errorf("promise of order %s is %v, want one CUSTOMER_REQUESTED revision to %s", o.id, p, o.day)
		}
		return nil
	}); err != nil {
		return err
	}
	events, err := exactEvents(deliveryPromiseTopic, "PromiseRevised", 1, withData("promiseId", o.promise))
	if err != nil {
		return err
	}
	if got := text(events[0].Data, "reason"); got != "CUSTOMER_REQUESTED" {
		return fmt.Errorf("PromiseRevised reason %q", got)
	}
	// customer-ordering shows the new window once it has read the revision.
	return eventuallyWithin(retailWait, func() error {
		group, err := w.orderGroup(o)
		if err != nil {
			return err
		}
		earliest, err := time.Parse(time.RFC3339, text(group, "deliverByEarliest"))
		if err != nil || earliest.UTC().Format(time.DateOnly) != o.day {
			return fmt.Errorf("order %s still shows %v, want %s", o.id, group, o.day)
		}
		return nil
	})
}

func noticeOf(orderID, family string) func(netEvent) bool {
	return func(e netEvent) bool { return text(e.Data, "orderId") == orderID && text(e.Data, "family") == family }
}

// noDelayNotice is read after customer-ordering has shown the revised window, so
// it has decided everything that revision decides.
func (w *world) noDelayNotice(label string) error {
	_, err := exactEvents(customerOrderingTopic, "ShopperNoticeDecided", 0, noticeOf(w.retail.orders[label].id, "DELAY_EXPECTED"))
	return err
}

// packageArrives labels the order's package at the vendor, hands it over at the
// fulfilment centre and moves it on a real line-haul load to its station.
func (w *world) packageArrives(label string) error {
	o := w.retail.orders[label]
	out, err := w.expectWhenKnown(http.MethodPost, vendorConnectivityURL+"/vendor/shipping-labels", map[string]any{
		"vendorId": w.retail.vendor, "poNumber": o.po, "packages": []map[string]any{{"packageNo": 1}},
	}, 200)
	if err != nil {
		return err
	}
	labels := items(out, "labels")
	if len(labels) != 1 {
		return fmt.Errorf("labels of %s: %v", o.po, out)
	}
	o.tracking = text(labels[0], "trackingNumber")
	if _, err := w.expect(http.MethodPost, shippingTrackingBaseURL+"/journeys/"+o.tracking+"/scans", map[string]any{
		"scanId": "pickup-" + o.tracking, "nodeId": o.node, "scanType": "PICKUP_DEPARTURE", "at": time.Now().UTC().Format(time.RFC3339Nano),
	}, 200); err != nil {
		return err
	}
	// The label must be published before "everything on the topic is read" means
	// anything: an arrival that overtakes it is placed with no assignment id, so
	// no delivery hold would apply to it.
	if _, err := exactEvents(shippingTopic, "LabelIssued", 1, withData("trackingNumber", o.tracking)); err != nil {
		return err
	}
	for _, group := range []string{"LINEHAUL_SHIPPING_CONSUMER_GROUP", "LAST_MILE_SHIPPING_CONSUMER_GROUP"} {
		if err := waitConsumed(group, shippingTopic); err != nil {
			return err
		}
	}
	if err := w.openLoad(o.station); err != nil {
		return err
	}
	if _, err := w.expectWhenKnown(http.MethodPost, w.loadURL(o.station)+"/packages", map[string]any{"trackingNumber": o.tracking}, 200); err != nil {
		return err
	}
	return w.moveLoad(o.station)
}

// waveDays is the service date of every wave of the station that holds the
// package, over every day a wave was scheduled for.
func (w *world) waveDays(o *retailOrder) ([]string, error) {
	var days []string
	for d := 1; d <= waveDaysAhead; d++ {
		date := time.Now().UTC().AddDate(0, 0, d).Format(time.DateOnly)
		out, err := w.expect(http.MethodGet, lastMileBaseURL+"/waves?stationNodeId="+url.QueryEscape(w.net.station[o.station])+"&serviceDate="+date, nil, 200)
		if err != nil {
			return nil, err
		}
		for _, wave := range items(out, "items") {
			stops, err := w.expect(http.MethodGet, lastMileBaseURL+"/waves/"+url.PathEscape(text(wave, "waveId"))+"/stops", nil, 200)
			if err != nil {
				return nil, err
			}
			for _, stop := range items(stops, "items") {
				if slices.Contains(strs(stop["trackingNumbers"]), o.tracking) {
					days = append(days, date)
				}
			}
		}
	}
	return days, nil
}

func (w *world) waitsIn(o *retailOrder, day string) error {
	return eventuallyWithin(retailWait, func() error {
		days, err := w.waveDays(o)
		if err == nil && !slices.Equal(days, []string{day}) {
			err = fmt.Errorf("package %s is in the waves of %v, want %s only", o.tracking, days, day)
		}
		return err
	})
}

func (w *world) waitsInWaveOfDay(label string) error {
	o := w.retail.orders[label]
	return w.waitsIn(o, o.day)
}

// waitsInEarliestWave is the control of the held package: with no hold it takes
// tomorrow's wave, the first one scheduled.
func (w *world) waitsInEarliestWave(label string) error {
	return w.waitsIn(w.retail.orders[label], time.Now().UTC().AddDate(0, 0, 1).Format(time.DateOnly))
}

func (w *world) moveRefused(label string) error {
	o := w.retail.orders[label]
	// customer-ordering learns of the arrival from shipping-and-tracking.
	if err := eventuallyWithin(retailWait, func() error {
		g, err := w.changeOptions(o)
		if err == nil && (g["eligible"] != false || g["reason"] != "PACKAGE_STATE" || len(items(g, "days")) != 0) {
			err = fmt.Errorf("options of order %s are %v, want not eligible PACKAGE_STATE", o.id, g)
		}
		return err
	}); err != nil {
		return err
	}
	earliest, _, err := w.promisedWindow(o)
	if err != nil {
		return err
	}
	status, body, err := w.netCall(http.MethodPost, customerOrderingURL+"/orders/"+o.id+"/delivery-changes", "",
		map[string]any{"groupNo": 1, "kind": "LATER_DAY", "deliveryDay": earliest.UTC().AddDate(0, 0, 1).Format(time.DateOnly)})
	if err != nil {
		return err
	}
	if err := refused(status, body, http.StatusConflict, "delivery-change-not-eligible"); err != nil {
		return err
	}
	_, err = exactEvents(customerOrderingTopic, "DeliveryChangeRequested", 0, withData("orderId", o.id))
	return err
}

func (w *world) promiseNotRevised(label string) error {
	p, err := w.promise(w.retail.orders[label])
	if err != nil {
		return err
	}
	if p["state"] != "CONFIRMED" || len(items(p, "revisions")) != 0 {
		return fmt.Errorf("promise is %v, want CONFIRMED and unrevised", p)
	}
	return nil
}
