// The retail order chain on top of the network tier (network_test.go): a vendor
// fulfilment centre with stock, a shopper's checkout, order-sourcing's release,
// the vendor's acceptance and label. features/delivery_change.feature (EP-10)
// and features/disruption.feature (EP-11) run on it.
//
// offer-availability, vendor-connectivity, delivery-promise, order-sourcing and
// customer-ordering are the real services; every fact between them travels as
// its producer publishes it and the suite injects none. Every scenario mints its
// own vendor, item, nodes and postal prefixes, so it re-runs on dirty databases.
package main

import (
	"crypto/rand"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"strings"
	"time"
)

var (
	offerAvailabilityURL  = envOrDefault("OFFER_AVAILABILITY_BASE_URL", "http://localhost:8131")
	vendorConnectivityURL = envOrDefault("VENDOR_CONNECTIVITY_BASE_URL", "http://localhost:8132")
	deliveryPromiseURL    = envOrDefault("DELIVERY_PROMISE_BASE_URL", "http://localhost:8133")
	orderSourcingURL      = envOrDefault("ORDER_SOURCING_BASE_URL", "http://localhost:8134")
	customerOrderingURL   = envOrDefault("CUSTOMER_ORDERING_BASE_URL", "http://localhost:8135")
)

const (
	customerOrderingTopic = "retailnetwork.customer-ordering.events"
	deliveryPromiseTopic  = "retailnetwork.delivery-promise.events"

	// retailWait bounds a wait on a fact that crosses several services. It is
	// long because delivery-promise's outbox relay publishes about one event a
	// second, and every quote adds events to that queue.
	retailWait = 4 * time.Minute
	// quoteEvery spaces the quote requests of a polling wait, for the same
	// reason.
	quoteEvery = 3 * time.Second

	// The fulfilment centre's one daily cutoff is set cutoffLead ahead of the
	// scenario. order-sourcing releases at cutoff - handling - 30 min
	// (acknowledgement budget), so the release is due at once, and checkout
	// still has cutoffLead - handling to make that pickup.
	cutoffLead      = 40 * time.Minute
	handlingMinutes = 15
	waveDaysAhead   = 9

	codeAlphabet = "ABCDEFGHJKLMNPQRSTUVWXYZ0123456789"
)

// retailState is one scenario's order chain.
type retailState struct {
	vendor  string
	item    string
	fc      map[string]string // fc label -> nodeId
	fcLane  map[string]string // fc label -> laneId to the sortation centre
	orders  map[string]*retailOrder
	shopper string

	noted      map[string]time.Time // station -> soonest quoted window end noted
	disruption string
	lastQuote  time.Time
}

type retailOrder struct {
	id, station, assignment, promise, po, node, tracking string

	day    string    // the day a delivery change asked for
	latest time.Time // the window end before a risk
}

// customerOrderingShipTo forwards shipping-and-tracking's ship-to read of a real
// order to customer-ordering. It answers false when there is no such service to
// ask, so the network-tier scenarios are unchanged.
func customerOrderingShipTo(rw http.ResponseWriter, r *http.Request) bool {
	resp, err := http.Get(customerOrderingURL + r.URL.EscapedPath())
	if err != nil {
		return false
	}
	defer func() { _ = resp.Body.Close() }()
	rw.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
	rw.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(rw, resp.Body)
	return true
}

func randomCode(n int) (string, error) {
	var b strings.Builder
	for range n {
		i, err := rand.Int(rand.Reader, big.NewInt(int64(len(codeAlphabet))))
		if err != nil {
			return "", err
		}
		b.WriteByte(codeAlphabet[i.Int64()])
	}
	return b.String(), nil
}

// middayZone is a fixed-offset zone where it is about noon now, so the cutoff
// cutoffLead ahead never wraps past midnight.
func middayZone(now time.Time) (string, *time.Location, error) {
	// The sign of the Etc zones is inverted: Etc/GMT-3 is UTC+3.
	name := "Etc/GMT"
	if offset := 12 - now.UTC().Hour(); offset != 0 {
		name = fmt.Sprintf("Etc/GMT%+d", -offset)
	}
	loc, err := time.LoadLocation(name)
	return name, loc, err
}

func items(out map[string]any, key string) []map[string]any {
	raw, _ := out[key].([]any)
	list := make([]map[string]any, 0, len(raw))
	for _, i := range raw {
		if m, ok := i.(map[string]any); ok {
			list = append(list, m)
		}
	}
	return list
}

// aRetailNetwork builds the network tier with the named delivery stations and,
// for each fulfilment centre, a vendor node with stock of one new item and a
// lane to the sortation centre. Declared lane costs rank the centres in the
// order given: the first is the cheapest.
func (w *world) aRetailNetwork(stations, centres string) error {
	for name, base := range map[string]string{
		"offer-availability": offerAvailabilityURL, "vendor-connectivity": vendorConnectivityURL,
		"delivery-promise": deliveryPromiseURL, "order-sourcing": orderSourcingURL, "customer-ordering": customerOrderingURL,
	} {
		if _, err := w.expect(http.MethodGet, base+"/healthz", nil, 200); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
	}
	if err := w.aNetworkWithStations(stations); err != nil {
		return err
	}
	token, err := randomCode(8)
	if err != nil {
		return err
	}
	w.retail = &retailState{vendor: "E2E-V-" + token, fc: map[string]string{}, fcLane: map[string]string{}, orders: map[string]*retailOrder{}}
	if err := w.shortPrefixes(stations); err != nil {
		return err
	}
	if err := w.deliveryWaves(stations); err != nil {
		return err
	}
	if _, err := w.expect(http.MethodPost, vendorConnectivityURL+"/vendors",
		map[string]any{"vendorId": w.retail.vendor, "name": "e2e " + token, "ackWindowMinutes": 240}, 200, 201); err != nil {
		return err
	}
	item, err := w.expect(http.MethodPost, offerAvailabilityURL+"/catalog-items", map[string]any{
		"title": "e2e item " + token, "lengthMm": 200, "widthMm": 150, "heightMm": 100, "weightG": 500, "hazmat": false, "fragile": false,
	}, 201)
	if err != nil {
		return err
	}
	w.retail.item = text(item, "catalogItemId")
	for i, label := range strings.Split(centres, ",") {
		if err := w.fulfilmentCentre(label, int64(100+800*i)); err != nil {
			return fmt.Errorf("fulfilment centre %s: %w", label, err)
		}
	}
	for label := range w.net.station {
		if err := w.quotable(label); err != nil {
			return err
		}
	}
	return nil
}

// shortPrefixes gives each station a service area of three characters, the
// destination prefix customer-ordering takes from a postal code.
func (w *world) shortPrefixes(stations string) error {
	for _, label := range strings.Split(stations, ",") {
		err := eventuallyWithin(retailWait, func() error {
			prefix, err := randomCode(3)
			if err != nil {
				return err
			}
			// A prefix an earlier run gave to its own station is refused: draw again.
			if _, err := w.expect(http.MethodPut, netNodeTopologyURL+"/service-areas/"+prefix,
				map[string]any{"deliveryStationNodeId": w.net.station[label], "assignmentVersion": 1}, 200); err != nil {
				return err
			}
			w.net.prefix[label] = prefix
			return nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// deliveryWaves schedules one wave a day at each station from tomorrow on.
func (w *world) deliveryWaves(stations string) error {
	today := time.Now().UTC().Truncate(24 * time.Hour)
	for _, label := range strings.Split(stations, ",") {
		for d := 1; d <= waveDaysAhead; d++ {
			day := today.AddDate(0, 0, d)
			if _, err := w.expectWhenKnown(http.MethodPost, lastMileBaseURL+"/waves", map[string]any{
				"stationNodeId": w.net.station[label], "serviceDate": day.Format(time.DateOnly),
				"inductCutoffAt": day.Add(5 * time.Hour).Format(time.RFC3339),
				"windowStart":    day.Add(9 * time.Hour).Format(time.RFC3339),
				"windowEnd":      day.Add(21 * time.Hour).Format(time.RFC3339),
				"stopCapacity":   10,
			}, 201); err != nil {
				return err
			}
		}
	}
	return nil
}

func (w *world) fulfilmentCentre(label string, laneCostCents int64) error {
	postal, err := randomDigits(5)
	if err != nil {
		return err
	}
	zone, loc, err := middayZone(time.Now())
	if err != nil {
		return err
	}
	code := "FC-" + label + "-" + w.retail.vendor
	region, err := w.expect(http.MethodPost, netNodeTopologyURL+"/regions",
		map[string]any{"code": "E2EFC" + postal + label, "name": "e2e fulfilment " + postal + label}, 201)
	if err != nil {
		return err
	}
	if _, err := w.expect(http.MethodPost, vendorConnectivityURL+"/vendor/nodes", map[string]any{
		"vendorId": w.retail.vendor, "vendorNodeCode": code, "nodeType": "FULFILLMENT_CENTER", "subtype": "SORTABLE",
		"regionId": region["regionId"], "timezone": zone, "postalCode": postal, "countryCode": "US",
	}, 202); err != nil {
		return err
	}
	var node string
	if err := eventuallyWithin(retailWait, func() error {
		out, err := w.expect(http.MethodGet, vendorConnectivityURL+"/vendor/nodes?vendorId="+url.QueryEscape(w.retail.vendor), nil, 200)
		if err != nil {
			return err
		}
		for _, n := range items(out, "items") {
			if n["vendorNodeCode"] == code {
				node = text(n, "nodeId")
				return nil
			}
		}
		return fmt.Errorf("vendor node %s is not registered yet: %v", code, out)
	}); err != nil {
		return err
	}
	w.retail.fc[label] = node
	hours := map[string]any{}
	for _, d := range []string{"monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday"} {
		hours[d] = map[string]any{"start": "00:00", "end": "23:59"}
	}
	if _, err := w.expectWhenKnown(http.MethodPut, vendorConnectivityURL+"/vendor/nodes/"+node+"/profile", map[string]any{
		"vendorId": w.retail.vendor, "profileRevision": 1, "timezone": zone, "operatingHoursByDay": hours, "holidays": []string{},
		"handlingTimeMinutes": handlingMinutes,
		"cutoffs":             []map[string]any{{"localTime": time.Now().In(loc).Add(cutoffLead).Format("15:04")}},
		"throughputCap":       map[string]any{"value": 400, "timeUnit": "HOUR", "unit": "ORDER"},
	}, 202); err != nil {
		return err
	}
	if _, err := w.expectWhenKnown(http.MethodPost, netNodeTopologyURL+"/nodes/"+node+"/activations", nil, 200); err != nil {
		return err
	}
	lane, err := w.expect(http.MethodPost, netNodeTopologyURL+"/lanes", map[string]any{
		"originNodeId": node, "destinationNodeId": w.net.sortNode, "mode": "GROUND", "nominalTransitMinutes": 60,
	}, 201)
	if err != nil {
		return err
	}
	w.retail.fcLane[label] = text(lane, "laneId")
	if _, err := w.expect(http.MethodPost, netNodeTopologyURL+"/lanes/"+text(lane, "laneId")+"/cost-declarations",
		map[string]any{"costPerUnitCents": laneCostCents}, 200, 201); err != nil {
		return err
	}
	listing, err := w.expectWhenKnown(http.MethodPost, offerAvailabilityURL+"/listings",
		map[string]any{"catalogItemId": w.retail.item, "nodeId": node}, 201)
	if err != nil {
		return err
	}
	_, err = w.expectWhenKnown(http.MethodPost, vendorConnectivityURL+"/vendor/inventory", map[string]any{
		"vendorId": w.retail.vendor, "nodeId": node, "fullUpdate": true, "asOf": time.Now().UTC().Format(time.RFC3339),
		"lines": []map[string]any{{"listingId": listing["listingId"], "availableQty": 100, "basis": "PHYSICAL"}},
	}, 202)
	return err
}

// retailOffer is a delivery-promise offer for one unit of the scenario's item.
type retailOffer struct {
	id, node   string
	latest     time.Time
	confidence bool
}

// earliestOffer asks for a quote to a station and returns the offer that
// promises delivery soonest.
func (w *world) earliestOffer(station string) (retailOffer, error) {
	var best retailOffer
	time.Sleep(time.Until(w.retail.lastQuote.Add(quoteEvery)))
	w.retail.lastQuote = time.Now()
	out, err := w.expect(http.MethodPost, deliveryPromiseURL+"/delivery-quotes", map[string]any{
		"destinationPostalPrefix": w.net.prefix[station],
		"lines":                   []map[string]any{{"catalogItemId": w.retail.item, "quantity": 1}},
	}, 200)
	if err != nil {
		return best, err
	}
	for _, o := range items(out, "offers") {
		window, _ := o["window"].(map[string]any)
		latest, err := time.Parse(time.RFC3339, text(window, "latest"))
		if err != nil {
			return best, err
		}
		// CONSOLIDATED promises a chosen day, not the soonest one.
		if o["tier"] == "CONSOLIDATED" || best.id != "" && !latest.Before(best.latest) {
			continue
		}
		path, _ := o["witnessPath"].(map[string]any)
		_, confidence := o["confidence"]
		best = retailOffer{id: text(o, "offerId"), node: text(path, "nodeId"), latest: latest, confidence: confidence}
	}
	if best.id == "" {
		return best, fmt.Errorf("no offer for station %s: %v", station, out)
	}
	return best, nil
}

// quotable waits until delivery-promise has read the whole network of a station.
func (w *world) quotable(station string) error {
	return eventuallyWithin(retailWait, func() error {
		_, err := w.earliestOffer(station)
		return err
	})
}

// checkout places a one-unit order for a station and follows it to a locked
// group: order-sourcing releases it and the vendor accepts the purchase order.
func (w *world) checkout(label, station string) error {
	if w.retail.shopper == "" {
		s, err := w.expect(http.MethodPost, customerOrderingURL+"/shoppers",
			map[string]any{"email": strings.ToLower(w.retail.vendor) + "@example.com"}, 201)
		if err != nil {
			return err
		}
		w.retail.shopper = text(s, "shopperId")
	}
	var placed map[string]any
	if err := eventuallyWithin(retailWait, func() error {
		offer, err := w.earliestOffer(station)
		if err != nil {
			return err
		}
		placed, err = w.expect(http.MethodPost, customerOrderingURL+"/checkout", map[string]any{
			"shopperId": w.retail.shopper,
			"shipTo": map[string]any{
				"name": "Jordan Sample", "line1": "100 Market Street", "city": "Springfield", "region": "IL",
				"postalCode": w.net.prefix[station] + "01", "countryCode": "US",
			},
			"lines":  []map[string]any{{"lineNo": 1, "catalogItemId": w.retail.item, "quantity": 1}},
			"groups": []map[string]any{{"groupNo": 1, "offerId": offer.id, "lineNos": []int{1}}},
		}, 201)
		return err
	}); err != nil {
		return err
	}
	groups := items(placed, "groups")
	if len(groups) != 1 {
		return fmt.Errorf("checkout answered %d groups: %v", len(groups), placed)
	}
	o := &retailOrder{id: text(placed, "orderId"), station: station, promise: text(groups[0], "promiseId")}
	w.retail.orders[label] = o
	if err := w.released(o); err != nil {
		return err
	}
	if err := w.accept(o); err != nil {
		return err
	}
	return eventuallyWithin(retailWait, func() error {
		group, err := w.orderGroup(o)
		if err == nil && group["status"] != "LOCKED" {
			err = fmt.Errorf("group of order %s is %v, want LOCKED", o.id, group["status"])
		}
		return err
	})
}

// released waits for order-sourcing's release and keeps the node it chose.
func (w *world) released(o *retailOrder) error {
	return eventuallyWithin(retailWait, func() error {
		out, err := w.expect(http.MethodGet, orderSourcingURL+"/assignments?orderId="+url.QueryEscape(o.id), nil, 200)
		if err != nil {
			return err
		}
		for _, a := range items(out, "items") {
			releases := items(a, "releases")
			if a["state"] == "RELEASED" && len(releases) > 0 {
				o.assignment, o.node = text(a, "assignmentId"), text(releases[len(releases)-1], "nodeId")
				return nil
			}
		}
		return fmt.Errorf("order %s is not released: %v", o.id, out)
	})
}

// accept acknowledges the order's purchase order. A purchase order does not name
// the shopper's order, so it is the node's one that no earlier order of the
// scenario took: orders are placed one at a time.
func (w *world) accept(o *retailOrder) error {
	vendor := "vendorId=" + url.QueryEscape(w.retail.vendor)
	taken := map[string]bool{}
	for _, other := range w.retail.orders {
		taken[other.po] = true
	}
	if err := eventuallyWithin(retailWait, func() error {
		out, err := w.expect(http.MethodGet, vendorConnectivityURL+"/vendor/purchase-orders?"+vendor+"&nodeId="+url.QueryEscape(o.node), nil, 200)
		if err != nil {
			return err
		}
		for _, p := range items(out, "items") {
			if po := text(p, "poNumber"); !taken[po] {
				o.po = po
				return nil
			}
		}
		return fmt.Errorf("no purchase order for order %s at node %s yet: %v", o.id, o.node, out)
	}); err != nil {
		return err
	}
	_, err := w.expect(http.MethodPost, vendorConnectivityURL+"/vendor/acknowledgements", map[string]any{
		"vendorId": w.retail.vendor, "poNumber": o.po, "decision": "ACCEPT", "lines": []map[string]any{{"lineNo": 1, "quantity": 1}},
	}, 202)
	return err
}

// promiseEvent waits for the one delivery-promise event of this name about a
// promise, giving the relay's backlog time to drain.
func promiseEvent(name, promiseID string) (netEvent, error) {
	match := withData("promiseId", promiseID)
	if err := eventuallyWithin(retailWait, func() error {
		found, err := eventsOf(deliveryPromiseTopic, name, match)
		if err == nil && len(found) == 0 {
			err = fmt.Errorf("no %s for promise %s yet", name, promiseID)
		}
		return err
	}); err != nil {
		return netEvent{}, err
	}
	events, err := exactEvents(deliveryPromiseTopic, name, 1, match)
	if err != nil {
		return netEvent{}, err
	}
	return events[0], nil
}

func (w *world) orderGroup(o *retailOrder) (map[string]any, error) {
	out, err := w.expect(http.MethodGet, customerOrderingURL+"/orders/"+o.id, nil, 200)
	if err != nil {
		return nil, err
	}
	groups := items(out, "groups")
	if len(groups) != 1 {
		return nil, fmt.Errorf("order %s has %d groups", o.id, len(groups))
	}
	return groups[0], nil
}

func (w *world) promise(o *retailOrder) (map[string]any, error) {
	return w.expect(http.MethodGet, deliveryPromiseURL+"/promises/"+o.promise, nil, 200)
}

func promiseWindow(p map[string]any) (earliest, latest time.Time, err error) {
	terms, _ := p["terms"].(map[string]any)
	if earliest, err = time.Parse(time.RFC3339, text(terms, "deliverByEarliest")); err != nil {
		return
	}
	latest, err = time.Parse(time.RFC3339, text(terms, "deliverByLatest"))
	return
}
