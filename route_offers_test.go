// Steps of features/route_offers.feature (last-mile-delivery ADR 0025). The
// packages reach the station over the real line haul of network_test.go.
package main

import (
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/cucumber/godog"
)

// offerTTLSeconds is the shortest TTL the service accepts; the expiry sweep
// then runs every 30 s, so an offer expires within offerExpiryWait.
const (
	offerTTLSeconds = 60
	offerExpiryWait = 120 * time.Second
)

func registerRouteOfferSteps(sc *godog.ScenarioContext, w *world) {
	sc.Step(`^a delivery wave is scheduled at station "([^"]*)"$`, w.scheduleWave)
	sc.Step(`^partners "([^"]*)" work at station "([^"]*)"$`, w.registerPartners)
	sc.Step(`^packages "([^"]*)" travel to station "([^"]*)"$`, w.packagesTravelTo)
	sc.Step(`^the wave holds packages "([^"]*)" and its induction is closed$`, w.closeInductionHolding)
	sc.Step(`^a route with packages "([^"]*)" is planned without a partner$`, w.planUnassignedRoute)
	sc.Step(`^the route is offered to partners "([^"]*)"$`, w.offerRoute)
	sc.Step(`^the offer to partner "([^"]*)" expires and partner "([^"]*)" is offered the route$`, w.offerExpiresAndMovesOn)
	sc.Step(`^partner "([^"]*)" can no longer accept the expired offer$`, w.expiredOfferRefused)
	sc.Step(`^partner "([^"]*)" accepts the offer$`, w.acceptOffer)
	sc.Step(`^partner "([^"]*)" declines the offer$`, w.declineOffer)
	sc.Step(`^the wave is dispatched and the route starts under partner "([^"]*)"$`, w.dispatchAndStart)
	sc.Step(`^the offer events of the route are (\d+) offered, (\d+) expired and (\d+) accepted$`, w.offerEvents)
	sc.Step(`^the route is uncovered and RouteUncovered names packages "([^"]*)"$`, w.routeUncovered)
	sc.Step(`^the same packages can be planned again with partner "([^"]*)"$`, w.planAgain)
}

func (w *world) scheduleWave(station string) error {
	now := time.Now().UTC()
	wave, err := w.expectWhenKnown(http.MethodPost, lastMileBaseURL+"/waves", map[string]any{
		"stationNodeId":  w.net.station[station],
		"serviceDate":    now.Format(time.DateOnly),
		"inductCutoffAt": now.Add(2 * time.Hour).Format(time.RFC3339),
		"windowStart":    now.Add(3 * time.Hour).Format(time.RFC3339),
		"windowEnd":      now.Add(9 * time.Hour).Format(time.RFC3339),
		"stopCapacity":   10,
	}, 201)
	if err != nil {
		return err
	}
	w.net.waveID = text(wave, "waveId")
	return nil
}

func (w *world) registerPartners(partners, station string) error {
	for _, label := range strings.Split(partners, ",") {
		p, err := w.expectWhenKnown(http.MethodPost, lastMileBaseURL+"/partners",
			map[string]any{"stationNodeId": w.net.station[station], "vanCapacity": 10}, 201)
		if err != nil {
			return err
		}
		w.net.partner[label] = text(p, "dspId")
	}
	return nil
}

func (w *world) packagesTravelTo(packages, station string) error {
	if err := w.openLoad(station); err != nil {
		return err
	}
	for _, tn := range w.trackingNumbers(packages) {
		if _, err := w.expect(http.MethodPost, w.loadURL(station)+"/packages", map[string]any{"trackingNumber": tn}, 200); err != nil {
			return err
		}
	}
	if err := w.moveLoad(station); err != nil {
		return err
	}
	return w.loadArrivedLists(station, packages)
}

func (w *world) closeInductionHolding(packages string) error {
	wave := lastMileBaseURL + "/waves/" + url.PathEscape(w.net.waveID)
	if err := eventuallyWithin(networkWait, func() error {
		out, err := w.expect(http.MethodGet, wave+"/stops", nil, 200)
		if err != nil {
			return err
		}
		var held []string
		items, _ := out["items"].([]any)
		for _, i := range items {
			stop, _ := i.(map[string]any)
			held = append(held, strs(stop["trackingNumbers"])...)
		}
		return samePackages(held, w.trackingNumbers(packages))
	}); err != nil {
		return err
	}
	_, err := w.expect(http.MethodPost, wave+"/induction-closures", nil, 200)
	return err
}

func (w *world) routeBody(packages string) map[string]any {
	var stops []map[string]any
	for i, tn := range w.trackingNumbers(packages) {
		stops = append(stops, map[string]any{"stopNo": i + 1, "trackingNumbers": []string{tn}})
	}
	return map[string]any{"waveId": w.net.waveID, "stops": stops}
}

func (w *world) planUnassignedRoute(packages string) error {
	r, err := w.expect(http.MethodPost, lastMileBaseURL+"/routes", w.routeBody(packages), 201)
	if err != nil {
		return err
	}
	if _, named := r["dspId"]; named || r["state"] != "UNASSIGNED" {
		return fmt.Errorf("route planned without a partner is %v", r)
	}
	w.net.routeID = text(r, "routeId")
	w.net.routedStops = w.trackingNumbers(packages)
	return nil
}

func (w *world) routeURL() string {
	return lastMileBaseURL + "/routes/" + url.PathEscape(w.net.routeID)
}

// offerOf returns the offer made to the partner on this route view.
func (w *world) offerOf(route map[string]any, partner string) (map[string]any, error) {
	offers, _ := route["offers"].([]any)
	for _, o := range offers {
		m, _ := o.(map[string]any)
		if m["dspId"] == w.net.partner[partner] {
			w.net.offer[partner] = text(m, "offerId")
			return m, nil
		}
	}
	return nil, fmt.Errorf("no offer to partner %s on %v", partner, route)
}

func (w *world) requireOffer(route map[string]any, partner, state string, rank int) error {
	o, err := w.offerOf(route, partner)
	if err != nil {
		return err
	}
	if o["state"] != state || o["rank"] != float64(rank) {
		return fmt.Errorf("offer to %s is %v rank %v, want %s rank %d", partner, o["state"], o["rank"], state, rank)
	}
	return nil
}

func (w *world) offerRoute(partners string) error {
	var ranked []string
	for _, label := range strings.Split(partners, ",") {
		ranked = append(ranked, w.net.partner[label])
	}
	r, err := w.expect(http.MethodPost, w.routeURL()+"/offers",
		map[string]any{"rankedDspIds": ranked, "offerTtlSeconds": offerTTLSeconds}, 201)
	if err != nil {
		return err
	}
	return w.requireOffer(r, strings.Split(partners, ",")[0], "OPEN", 1)
}

// offerExpiresAndMovesOn waits for the service's own sweep: nothing is faked and
// no clock is moved.
func (w *world) offerExpiresAndMovesOn(first, second string) error {
	return eventuallyWithin(offerExpiryWait, func() error {
		r, err := w.expect(http.MethodGet, w.routeURL(), nil, 200)
		if err != nil {
			return err
		}
		if err := w.requireOffer(r, first, "EXPIRED", 1); err != nil {
			return err
		}
		return w.requireOffer(r, second, "OPEN", 2)
	})
}

func (w *world) answerURL(partner, answer string) string {
	return w.routeURL() + "/offers/" + url.PathEscape(w.net.offer[partner]) + "/" + answer
}

func (w *world) expiredOfferRefused(partner string) error {
	status, body, err := w.netCall(http.MethodPost, w.answerURL(partner, "acceptances"), "", nil)
	if err != nil {
		return err
	}
	return refused(status, body, http.StatusConflict, "offer-expired")
}

func (w *world) acceptOffer(partner string) error {
	r, err := w.expect(http.MethodPost, w.answerURL(partner, "acceptances"), nil, 200)
	if err != nil {
		return err
	}
	if r["state"] != "PLANNED" || r["dspId"] != w.net.partner[partner] {
		return fmt.Errorf("accepted route is %v", r)
	}
	return nil
}

func (w *world) declineOffer(partner string) error {
	_, err := w.expect(http.MethodPost, w.answerURL(partner, "declines"), nil, 200)
	return err
}

func (w *world) dispatchAndStart(partner string) error {
	if _, err := w.expect(http.MethodPost, lastMileBaseURL+"/waves/"+url.PathEscape(w.net.waveID)+"/dispatches", nil, 200); err != nil {
		return err
	}
	r, err := w.expect(http.MethodPost, w.routeURL()+"/starts", nil, 200)
	if err != nil {
		return err
	}
	if r["state"] != "OUT_FOR_DELIVERY" || r["dspId"] != w.net.partner[partner] {
		return fmt.Errorf("started route is %v", r)
	}
	for _, tn := range w.net.routedStops {
		if _, err := exactEvents(lastMileTopic, "PackageOutForDelivery", 1, withData("trackingNumber", tn)); err != nil {
			return err
		}
	}
	return nil
}

func (w *world) offerEvents(offered, expired, accepted int) error {
	for _, c := range []struct {
		name string
		n    int
	}{{"RouteOffered", offered}, {"RouteOfferExpired", expired}, {"RouteOfferAccepted", accepted}} {
		if _, err := exactEvents(lastMileTopic, c.name, c.n, withData("routeId", w.net.routeID)); err != nil {
			return err
		}
	}
	return nil
}

func (w *world) routeUncovered(packages string) error {
	r, err := w.expect(http.MethodGet, w.routeURL(), nil, 200)
	if err != nil {
		return err
	}
	if _, named := r["dspId"]; named || r["state"] != "UNCOVERED" {
		return fmt.Errorf("route nobody took is %v", r)
	}
	events, err := exactEvents(lastMileTopic, "RouteUncovered", 1, withData("routeId", w.net.routeID))
	if err != nil {
		return err
	}
	if got := text(events[0].Data, "reason"); got != "EXHAUSTED" {
		return fmt.Errorf("RouteUncovered reason %q, want EXHAUSTED", got)
	}
	return samePackages(strs(events[0].Data["trackingNumbers"]), w.trackingNumbers(packages))
}

func (w *world) planAgain(partner string) error {
	var packages []string
	for label, tn := range w.net.pkg {
		for _, routed := range w.net.routedStops {
			if tn == routed {
				packages = append(packages, label)
			}
		}
	}
	body := w.routeBody(strings.Join(packages, ","))
	body["dspId"] = w.net.partner[partner]
	r, err := w.expect(http.MethodPost, lastMileBaseURL+"/routes", body, 201)
	if err != nil {
		return err
	}
	if r["state"] != "PLANNED" {
		return fmt.Errorf("re-planned route is %v", r)
	}
	return nil
}
