// The network tier shared by features/sort_centre.feature (linehaul-transportation
// ADR 0021) and features/route_offers.feature (last-mile-delivery ADR 0025):
// node-topology builds the network, shipping-and-tracking labels the packages,
// linehaul-transportation moves them and last-mile-delivery inducts them.
//
// Every fact between the services travels as the CloudEvent its producer
// publishes; the suite injects none. The one synchronous call that leaves this
// tier, shipping-and-tracking's read of an order's ship-to on
// customer-ordering, is answered by a stub in this process. Nothing carries a
// credential.
//
// Each scenario builds its own network (ids are minted by the services, postal
// prefixes are random), so it re-runs against a dirty database.
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"
)

var (
	netNodeTopologyURL      = envOrDefault("NETWORK_NODE_TOPOLOGY_BASE_URL", "http://localhost:8117")
	linehaulBaseURL         = envOrDefault("LINEHAUL_BASE_URL", "http://localhost:8118")
	shippingTrackingBaseURL = envOrDefault("SHIPPING_TRACKING_BASE_URL", "http://localhost:8119")
	lastMileBaseURL         = envOrDefault("LAST_MILE_BASE_URL", "http://localhost:8120")
	shipToStubURL           = envOrDefault("SHIP_TO_STUB_URL", "http://localhost:8121")
)

const (
	nodeTopologyTopic = "retailnetwork.node-topology.events"
	linehaulTopic     = "retailnetwork.linehaul-transportation.events"
	shippingTopic     = "retailnetwork.shipping-and-tracking.events"
	lastMileTopic     = "retailnetwork.last-mile-delivery.events"

	// networkWait bounds a wait on a fact crossing services (outbox relay,
	// consumer, projection).
	networkWait = 60 * time.Second
)

// netState is one scenario's network. Labels in the feature file ("A", "a1",
// "cage-A") key the ids the services minted.
type netState struct {
	sortNode    string
	station     map[string]string // station label -> nodeId
	prefix      map[string]string // station label -> postal prefix
	departure   map[string]map[string]any
	lane        map[string]string // station label -> laneId from the sortation centre
	pkg         map[string]string // package label -> trackingNumber
	container   map[string]string
	load        map[string]string // station label -> loadId
	partner     map[string]string
	offer       map[string]string // partner label -> offerId
	waveID      string
	routeID     string
	routedStops []string // tracking numbers of the offered route

	refusedPath, refusedKey, refusedTracking string // the last refused scan, for its replay
}

// ---- HTTP ------------------------------------------------------------

// netCall sends one request and returns the status and the decoded body. A
// POST or PUT without a key gets a fresh one.
func (w *world) netCall(method, url, key string, body any) (int, map[string]any, error) {
	if key == "" {
		key = newIdempotencyKey()
	}
	raw := []byte{}
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		raw = b
	}
	req, err := http.NewRequest(method, url, bytes.NewReader(raw))
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if method != http.MethodGet {
		req.Header.Set("Idempotency-Key", key)
	}
	resp, err := w.client.Do(req)
	if err != nil {
		return 0, nil, fmt.Errorf("HTTP %s %s: %w", method, url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out, nil
}

// expect sends a request that must answer one of the statuses.
func (w *world) expect(method, url string, body any, statuses ...int) (map[string]any, error) {
	status, out, err := w.netCall(method, url, "", body)
	if err != nil {
		return nil, err
	}
	for _, s := range statuses {
		if status == s {
			return out, nil
		}
	}
	return nil, fmt.Errorf("%s %s answered %d %v, want %v", method, url, status, out, statuses)
}

// expectWhenKnown retries a command while the service has not yet read the
// upstream fact it depends on (an unknown node, lane or station).
func (w *world) expectWhenKnown(method, url string, body any, statuses ...int) (out map[string]any, err error) {
	err = eventuallyWithin(networkWait, func() error {
		out, err = w.expect(method, url, body, statuses...)
		return err
	})
	return out, err
}

// refused requires a problem response with this status and slug.
func refused(status int, body map[string]any, wantStatus int, slug string) error {
	typ, _ := body["type"].(string)
	if status != wantStatus || typ != slug && !strings.HasSuffix(typ, "/"+slug) && body["code"] != slug {
		return fmt.Errorf("answered %d %v, want %d %s", status, body, wantStatus, slug)
	}
	return nil
}

func eventuallyWithin(timeout time.Duration, fn func() error) error {
	deadline := time.Now().Add(timeout)
	for {
		err := fn()
		if err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("condition not met within %s: %w", timeout, err)
		}
		time.Sleep(eventualWaitPoll)
	}
}

func text(m map[string]any, key string) string {
	s, _ := m[key].(string)
	return s
}

func strs(v any) []string {
	items, _ := v.([]any)
	out := make([]string, 0, len(items))
	for _, i := range items {
		s, _ := i.(string)
		out = append(out, s)
	}
	return out
}

// ---- Kafka -----------------------------------------------------------

type netEvent struct {
	SpecVersion string         `json:"specversion"`
	ID          string         `json:"id"`
	Source      string         `json:"source"`
	Type        string         `json:"type"`
	Subject     string         `json:"subject"`
	DataSchema  string         `json:"dataschema"`
	Data        map[string]any `json:"data"`
}

func lastOffset(ctx context.Context, topic string) (int64, error) {
	client := &kafka.Client{Addr: kafka.TCP(kafkaBrokers)}
	res, err := client.ListOffsets(ctx, &kafka.ListOffsetsRequest{
		Topics: map[string][]kafka.OffsetRequest{topic: {kafka.LastOffsetOf(0)}},
	})
	if err != nil {
		return 0, err
	}
	for _, p := range res.Topics[topic] {
		if p.Error != nil {
			return 0, p.Error
		}
		return p.LastOffset, nil
	}
	return 0, fmt.Errorf("no offsets for %s", topic)
}

// waitConsumed returns once the consumer group (its env var name) has committed
// everything that is on the topic now: the service has read the fact.
func waitConsumed(groupEnv, topic string) error {
	group := envOrDefault(groupEnv, "")
	if group == "" {
		return fmt.Errorf("%s is not set: run the suite with scripts/04-run-tests.sh", groupEnv)
	}
	// The calls outlive the wait, so its error names the lag, not the context.
	ctx, cancel := context.WithTimeout(context.Background(), 2*networkWait)
	defer cancel()
	want, err := lastOffset(ctx, topic)
	if err != nil {
		return err
	}
	client := &kafka.Client{Addr: kafka.TCP(kafkaBrokers)}
	return eventuallyWithin(networkWait, func() error {
		res, err := client.OffsetFetch(ctx, &kafka.OffsetFetchRequest{GroupID: group, Topics: map[string][]int{topic: {0}}})
		if err != nil {
			return err
		}
		for _, p := range res.Topics[topic] {
			if p.CommittedOffset >= want {
				return nil
			}
			return fmt.Errorf("%s has committed %d of %d on %s", group, p.CommittedOffset, want, topic)
		}
		return fmt.Errorf("%s has no offset on %s", group, topic)
	})
}

// eventsOf reads the whole topic and returns the CloudEvents of one type (the
// last segment of `type`) that match.
func eventsOf(topic, name string, match func(netEvent) bool) ([]netEvent, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	end, err := lastOffset(ctx, topic)
	if err != nil {
		return nil, err
	}
	r := kafka.NewReader(kafka.ReaderConfig{Brokers: []string{kafkaBrokers}, Topic: topic, Partition: 0, MaxWait: 200 * time.Millisecond})
	defer func() { _ = r.Close() }()
	if err := r.SetOffset(kafka.FirstOffset); err != nil {
		return nil, err
	}
	var out []netEvent
	for offset := int64(-1); offset < end-1; {
		m, err := r.ReadMessage(ctx)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", topic, err)
		}
		offset = m.Offset
		var e netEvent
		if json.Unmarshal(m.Value, &e) != nil || !strings.HasSuffix(e.Type, "."+name) || !match(e) {
			continue
		}
		if e.SpecVersion != "1.0" || e.ID == "" || e.Source == "" || e.Subject == "" || e.DataSchema == "" {
			return nil, fmt.Errorf("%s on %s is not a complete CloudEvent: %s", name, topic, m.Value)
		}
		out = append(out, e)
	}
	return out, nil
}

// exactEvents waits until exactly n events match, then looks again after a
// pause longer than the outbox relay's interval so a late extra one shows.
func exactEvents(topic, name string, n int, match func(netEvent) bool) (found []netEvent, err error) {
	err = eventuallyWithin(networkWait, func() error {
		found, err = eventsOf(topic, name, match)
		if err == nil && len(found) < n {
			err = fmt.Errorf("%d %s on %s, want %d", len(found), name, topic, n)
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	time.Sleep(2 * time.Second)
	if found, err = eventsOf(topic, name, match); err != nil {
		return nil, err
	}
	if len(found) != n {
		return nil, fmt.Errorf("%d %s on %s, want exactly %d", len(found), name, topic, n)
	}
	return found, nil
}

func withData(key, value string) func(netEvent) bool {
	return func(e netEvent) bool { return text(e.Data, key) == value }
}

// ---- ship-to stub ----------------------------------------------------

var (
	shipToOnce sync.Once
	shipToErr  error
	shipTos    sync.Map // orderId -> map[string]string
)

func serveShipTo() error {
	shipToOnce.Do(func() {
		u, err := url.Parse(shipToStubURL)
		if err != nil {
			shipToErr = err
			return
		}
		l, err := net.Listen("tcp", u.Host)
		if err != nil {
			shipToErr = fmt.Errorf("ship-to stub: %w", err)
			return
		}
		mux := http.NewServeMux()
		mux.HandleFunc("GET /orders/{orderId}/ship-to", func(rw http.ResponseWriter, r *http.Request) {
			a, ok := shipTos.Load(r.PathValue("orderId"))
			if !ok {
				// The orders of delivery_change.feature are real ones: customer-ordering
				// owns their ship-to (retail_chain_test.go).
				if customerOrderingShipTo(rw, r) {
					return
				}
				http.NotFound(rw, r)
				return
			}
			rw.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(rw).Encode(a)
		})
		go func() { _ = (&http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}).Serve(l) }()
	})
	return shipToErr
}

// ---- network steps ---------------------------------------------------

func randomDigits(n int) (string, error) {
	limit := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(n)), nil)
	v, err := rand.Int(rand.Reader, limit)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%0*d", n, v), nil
}

// aNetworkWithStations starts a scenario: a region, one sortation center, the
// named delivery stations, a lane and a daily line-haul schedule to each, and a
// postal prefix served by each.
func (w *world) aNetworkWithStations(labels string) error {
	for name, base := range map[string]string{
		"node-topology": netNodeTopologyURL, "linehaul-transportation": linehaulBaseURL,
		"shipping-and-tracking": shippingTrackingBaseURL, "last-mile-delivery": lastMileBaseURL,
	} {
		if _, err := w.expect(http.MethodGet, base+"/healthz", nil, 200); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
	}
	if err := serveShipTo(); err != nil {
		return err
	}
	w.net = &netState{
		station: map[string]string{}, prefix: map[string]string{}, departure: map[string]map[string]any{},
		pkg: map[string]string{}, container: map[string]string{}, load: map[string]string{},
		partner: map[string]string{}, offer: map[string]string{},
	}
	code, err := randomDigits(10)
	if err != nil {
		return err
	}
	region, err := w.expect(http.MethodPost, netNodeTopologyURL+"/regions",
		map[string]any{"code": "E2E" + code, "name": "e2e network " + code}, 201)
	if err != nil {
		return err
	}
	register := func(nodeType string) (string, error) {
		postal, err := randomDigits(5)
		if err != nil {
			return "", err
		}
		node, err := w.expect(http.MethodPost, netNodeTopologyURL+"/nodes", map[string]any{
			"nodeType": nodeType, "operator": "NETWORK", "regionId": region["regionId"], "timezone": "UTC",
			"location": map[string]any{"postalCode": postal, "countryCode": "US"},
		}, 201)
		if err != nil {
			return "", err
		}
		id := text(node, "nodeId")
		_, err = w.expect(http.MethodPost, netNodeTopologyURL+"/nodes/"+id+"/activations", nil, 200)
		return id, err
	}
	if w.net.sortNode, err = register("SORTATION_CENTER"); err != nil {
		return err
	}
	lanes := map[string]string{}
	w.net.lane = lanes
	for _, label := range strings.Split(labels, ",") {
		station, err := register("DELIVERY_STATION")
		if err != nil {
			return err
		}
		w.net.station[label] = station
		if w.net.prefix[label], err = randomDigits(5); err != nil {
			return err
		}
		if _, err := w.expect(http.MethodPut, netNodeTopologyURL+"/service-areas/"+w.net.prefix[label],
			map[string]any{"deliveryStationNodeId": station, "assignmentVersion": 1}, 200); err != nil {
			return err
		}
		lane, err := w.expect(http.MethodPost, netNodeTopologyURL+"/lanes", map[string]any{
			"originNodeId": w.net.sortNode, "destinationNodeId": station, "mode": "GROUND", "nominalTransitMinutes": 60,
		}, 201)
		if err != nil {
			return err
		}
		lanes[label] = text(lane, "laneId")
	}
	for _, group := range []string{"ST_AREAS_GROUP", "LAST_MILE_NODE_TOPOLOGY_CONSUMER_GROUP", "LINEHAUL_NODE_TOPOLOGY_CONSUMER_GROUP"} {
		if err := waitConsumed(group, nodeTopologyTopic); err != nil {
			return err
		}
	}
	var slots []map[string]any
	for _, day := range []string{"MONDAY", "TUESDAY", "WEDNESDAY", "THURSDAY", "FRIDAY", "SATURDAY", "SUNDAY"} {
		slots = append(slots, map[string]any{
			"dayOfWeek": day, "cutoffLocalTime": "23:40", "departsLocalTime": "23:50",
			"arrivesLocalTime": "23:55", "capacityPackages": 50,
		})
	}
	// All lanes use one operating day, so one sort plan covers them.
	after := time.Now().Add(15 * time.Minute)
	for label, lane := range lanes {
		if _, err := w.expectWhenKnown(http.MethodPost, linehaulBaseURL+"/lane-schedules",
			map[string]any{"laneId": lane, "slots": slots}, 200, 201); err != nil {
			return err
		}
		if err := w.firstDeparture(label, after); err != nil {
			return err
		}
	}
	return nil
}

// firstDeparture waits for the horizon roll and keeps the station's earliest
// departure that still takes bookings.
func (w *world) firstDeparture(label string, after time.Time) error {
	q := url.Values{"origin": {w.net.sortNode}, "destination": {w.net.station[label]}}
	return eventuallyWithin(networkWait, func() error {
		out, err := w.expect(http.MethodGet, linehaulBaseURL+"/departures?"+q.Encode(), nil, 200)
		if err != nil {
			return err
		}
		items, _ := out["items"].([]any)
		var best map[string]any
		for _, i := range items {
			d, _ := i.(map[string]any)
			cutoff, err := time.Parse(time.RFC3339, text(d, "cutoffAt"))
			if err != nil || !cutoff.After(after) || text(d, "state") != "SCHEDULED" {
				continue
			}
			if best == nil || text(d, "departsAt") < text(best, "departsAt") {
				best = d
			}
		}
		if best == nil {
			return fmt.Errorf("no open departure to station %s yet", label)
		}
		w.net.departure[label] = best
		return nil
	})
}

// packagesLabelledFor issues one real label per package, records the
// pickup departure that hands it to the network (without it the later
// line-haul scans are stored but not applied to the journey), and returns once
// shipping-and-tracking has named the station on LabelIssued and both readers
// of that event have it.
func (w *world) packagesLabelledFor(labels, station string) error {
	prefix, ok := w.net.prefix[station]
	if !ok {
		return fmt.Errorf("unknown station %q", station)
	}
	for _, label := range strings.Split(labels, ",") {
		order := "E2E-ORD-" + newIdempotencyKey()
		shipTos.Store(order, map[string]string{
			"name": "Jordan Sample", "line1": fmt.Sprintf("%d Market Street", 100+len(w.net.pkg)),
			"city": "Springfield", "region": "IL", "postalCode": prefix, "countryCode": "US",
		})
		issued, err := w.expect(http.MethodPost, shippingTrackingBaseURL+"/labels", map[string]any{
			"poNumber": "PO-" + newIdempotencyKey(), "packageNo": 1, "assignmentId": "asg-" + newIdempotencyKey(),
			"orderId": order, "tier": "NEXT_DAY",
		}, 201)
		if err != nil {
			return err
		}
		tn := text(issued, "trackingNumber")
		w.net.pkg[label] = tn
		events, err := exactEvents(shippingTopic, "LabelIssued", 1, withData("trackingNumber", tn))
		if err != nil {
			return err
		}
		if got := text(events[0].Data, "destinationStationNodeId"); got != w.net.station[station] {
			return fmt.Errorf("LabelIssued of %s names station %q, want %q", label, got, w.net.station[station])
		}
		j, err := w.expect(http.MethodPost, shippingTrackingBaseURL+"/journeys/"+tn+"/scans", map[string]any{
			"scanId": "pickup-" + tn, "nodeId": w.net.sortNode, "scanType": "PICKUP_DEPARTURE", "at": time.Now().UTC().Format(time.RFC3339Nano),
		}, 200)
		if err != nil {
			return err
		}
		if j["state"] != "HANDED_OVER" {
			return fmt.Errorf("journey of %s is %v after its pickup departure", label, j["state"])
		}
	}
	for _, group := range []string{"LINEHAUL_SHIPPING_CONSUMER_GROUP", "LAST_MILE_SHIPPING_CONSUMER_GROUP"} {
		if err := waitConsumed(group, shippingTopic); err != nil {
			return err
		}
	}
	return nil
}

func (w *world) trackingNumbers(labels string) []string {
	var out []string
	for _, l := range strings.Split(labels, ",") {
		out = append(out, w.net.pkg[l])
	}
	return out
}
