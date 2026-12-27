// Steps of features/disruption.feature (EP-11). The order chain is built in
// retail_chain_test.go.
package main

import (
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/cucumber/godog"
)

// strikeDelay is one day.
const strikeDelay = 24 * time.Hour

func registerDisruptionSteps(sc *godog.ScenarioContext, w *world) {
	sc.Step(`^delivery-promise applies disruptions$`, w.applyDisruptions)
	sc.Step(`^the DISRUPTION_DELAY notice goes to the marketplace$`, w.disruptionNoticeToMarketplace)
	sc.Step(`^the soonest quotes for stations "([^"]*)" are noted$`, w.noteQuotes)
	sc.Step(`^a strike of two days is declared on the lane to station "([^"]*)"$`, w.strikeOnStationLane)
	sc.Step(`^a strike of two days is declared on the lane from fulfilment centre "([^"]*)"$`, w.strikeOnCentreLane)
	sc.Step(`^the soonest quote for station "([^"]*)" is a day later and carries no confidence$`, w.quoteADayLater)
	sc.Step(`^the soonest quote for station "([^"]*)" is unchanged$`, w.quoteAsNoted)
	sc.Step(`^the soonest quote for station "([^"]*)" is back to the noted day$`, w.quoteAsNoted)
	sc.Step(`^the promise of order "([^"]*)" is at risk because of the disruption$`, w.promiseAtRisk)
	sc.Step(`^a DISRUPTION_DELAY notice is decided for order "([^"]*)"$`, w.disruptionNotice)
	sc.Step(`^the promise of order "([^"]*)" is still confirmed$`, w.promiseStillConfirmed)
	sc.Step(`^the strike ends$`, w.endStrike)
	sc.Step(`^the risk of order "([^"]*)" is cleared with its window unchanged$`, w.riskCleared)
	sc.Step(`^order-sourcing ignores disruptions$`, func() error { return w.avoidDisrupted(false) })
	sc.Step(`^order-sourcing avoids disrupted paths$`, func() error { return w.avoidDisrupted(true) })
	sc.Step(`^order "([^"]*)" is sourced from fulfilment centre "([^"]*)"$`, w.sourcedFrom)
}

// applyDisruptions publishes the promise policy that reads disruptions. A policy
// is a whole document, so the current one is kept.
func (w *world) applyDisruptions() error {
	policy, err := w.expect(http.MethodGet, deliveryPromiseURL+"/promise-policies/current", nil, 200)
	if err != nil {
		return err
	}
	for _, k := range []string{"policyVersion", "version", "publishedAt"} {
		delete(policy, k)
	}
	policy["disruptions"] = "apply"
	_, err = w.expect(http.MethodPost, deliveryPromiseURL+"/promise-policies", policy, 201)
	return err
}

func (w *world) disruptionNoticeToMarketplace() error {
	policy, err := w.expect(http.MethodGet, customerOrderingURL+"/notification-policy", nil, 200)
	if err != nil {
		return err
	}
	rows := append(items(policy, "rows"), map[string]any{"family": "DISRUPTION_DELAY", "notifier": "MARKETPLACE"})
	_, err = w.expect(http.MethodPut, customerOrderingURL+"/notification-policy", map[string]any{"rows": rows}, 200)
	return err
}

// avoidDisrupted publishes order-sourcing's policy, keeping the other fields.
func (w *world) avoidDisrupted(avoid bool) error {
	policy, err := w.expect(http.MethodGet, orderSourcingURL+"/sourcing-policy", nil, 200)
	if err != nil {
		return err
	}
	for _, k := range []string{"version", "publishedAt"} {
		delete(policy, k)
	}
	policy["avoidDisrupted"] = avoid
	_, err = w.expect(http.MethodPut, orderSourcingURL+"/sourcing-policy", policy, 200)
	return err
}

func (w *world) noteQuotes(stations string) error {
	w.retail.noted = map[string]time.Time{}
	for _, station := range strings.Split(stations, ",") {
		offer, err := w.earliestOffer(station)
		if err != nil {
			return err
		}
		w.retail.noted[station] = offer.latest
	}
	return nil
}

func (w *world) declareStrike(laneID string) error {
	now := time.Now().UTC()
	d, err := w.expect(http.MethodPost, netNodeTopologyURL+"/disruptions", map[string]any{
		"kind": "STRIKE", "scope": map[string]any{"laneIds": []string{laneID}},
		"startsAt": now.Add(-time.Hour).Format(time.RFC3339), "endsAt": now.Add(48 * time.Hour).Format(time.RFC3339),
		"expectedDelayMinutes": int(strikeDelay.Minutes()),
	}, 201)
	if err != nil {
		return err
	}
	w.retail.disruption = text(d, "disruptionId")
	return nil
}

func (w *world) strikeOnStationLane(station string) error {
	return w.declareStrike(w.net.lane[station])
}

// strikeOnCentreLane returns once delivery-promise delays paths over that lane,
// so a later checkout is not quoted before the strike is known.
func (w *world) strikeOnCentreLane(centre string) error {
	if err := w.declareStrike(w.retail.fcLane[centre]); err != nil {
		return err
	}
	return eventuallyWithin(retailWait, func() error {
		for station := range w.net.station {
			offer, err := w.earliestOffer(station)
			if err != nil {
				return err
			}
			if offer.node == w.retail.fc[centre] {
				return fmt.Errorf("the soonest offer still leaves fulfilment centre %s", centre)
			}
		}
		return nil
	})
}

func (w *world) quoteADayLater(station string) error {
	want := w.retail.noted[station].Add(strikeDelay)
	return eventuallyWithin(retailWait, func() error {
		offer, err := w.earliestOffer(station)
		if err != nil {
			return err
		}
		if !offer.latest.Equal(want) || offer.confidence {
			return fmt.Errorf("soonest offer for %s ends %s (confidence %t), want %s without confidence", station, offer.latest, offer.confidence, want)
		}
		return nil
	})
}

func (w *world) quoteAsNoted(station string) error {
	return eventuallyWithin(retailWait, func() error {
		offer, err := w.earliestOffer(station)
		if err != nil {
			return err
		}
		if !offer.latest.Equal(w.retail.noted[station]) {
			return fmt.Errorf("soonest offer for %s ends %s, noted %s", station, offer.latest, w.retail.noted[station])
		}
		return nil
	})
}

func (w *world) trackingGroup(o *retailOrder) (map[string]any, error) {
	out, err := w.expect(http.MethodGet, customerOrderingURL+"/orders/"+o.id+"/tracking", nil, 200)
	if err != nil {
		return nil, err
	}
	groups := items(out, "groups")
	if len(groups) != 1 {
		return nil, fmt.Errorf("tracking of order %s: %v", o.id, out)
	}
	return groups[0], nil
}

func (w *world) promiseAtRisk(label string) error {
	o := w.retail.orders[label]
	events, err := exactEvents(deliveryPromiseTopic, "PromiseAtRisk", 1, withData("promiseId", o.promise))
	if err != nil {
		return err
	}
	if got := text(events[0].Data, "reason"); got != "DISRUPTION" {
		return fmt.Errorf("PromiseAtRisk reason %q, want DISRUPTION", got)
	}
	_, latest, err := w.promisedWindow(o)
	if err != nil {
		return err
	}
	o.latest = latest
	return eventuallyWithin(retailWait, func() error {
		p, err := w.promise(o)
		if err != nil {
			return err
		}
		if p["state"] != "AT_RISK" || p["atRiskReason"] != "DISRUPTION" || len(items(p, "revisions")) != 0 {
			return fmt.Errorf("promise is %v, want AT_RISK DISRUPTION and held", p)
		}
		g, err := w.trackingGroup(o)
		if err == nil && g["atRiskReason"] != "DISRUPTION" {
			err = fmt.Errorf("customer-ordering shows %v", g)
		}
		return err
	})
}

func (w *world) disruptionNotice(label string) error {
	_, err := exactEvents(customerOrderingTopic, "ShopperNoticeDecided", 1, noticeOf(w.retail.orders[label].id, "DISRUPTION_DELAY"))
	return err
}

// promiseStillConfirmed is read after the other order's promise turned at risk,
// so the disruption has been applied to the stored promises.
func (w *world) promiseStillConfirmed(label string) error {
	o := w.retail.orders[label]
	if _, err := exactEvents(deliveryPromiseTopic, "PromiseAtRisk", 0, withData("promiseId", o.promise)); err != nil {
		return err
	}
	return w.promiseNotRevised(label)
}

func (w *world) endStrike() error {
	d, err := w.expect(http.MethodPost, netNodeTopologyURL+"/disruptions/"+w.retail.disruption+"/endings", nil, 200)
	if err != nil {
		return err
	}
	if d["state"] != "ENDED" {
		return fmt.Errorf("disruption is %v", d)
	}
	return nil
}

func (w *world) riskCleared(label string) error {
	o := w.retail.orders[label]
	events, err := exactEvents(deliveryPromiseTopic, "PromiseRiskCleared", 1, withData("promiseId", o.promise))
	if err != nil {
		return err
	}
	if got := text(events[0].Data, "clearedReason"); got != "DISRUPTION" {
		return fmt.Errorf("PromiseRiskCleared clearedReason %q, want DISRUPTION", got)
	}
	if err := w.promiseNotRevised(label); err != nil {
		return err
	}
	_, latest, err := w.promisedWindow(o)
	if err != nil {
		return err
	}
	if !latest.Equal(o.latest) {
		return fmt.Errorf("window moved from %s to %s", o.latest, latest)
	}
	return eventuallyWithin(retailWait, func() error {
		g, err := w.trackingGroup(o)
		if err == nil && g["atRiskReason"] != nil {
			err = fmt.Errorf("customer-ordering still shows %v", g)
		}
		return err
	})
}

func (w *world) sourcedFrom(label, centre string) error {
	o := w.retail.orders[label]
	if o.node != w.retail.fc[centre] {
		return fmt.Errorf("order %s was released to node %s, want fulfilment centre %s; centres are %v", label, o.node, centre, w.retail.fc)
	}
	return nil
}
