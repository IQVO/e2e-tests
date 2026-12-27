// Steps of features/sort_centre.feature (linehaul-transportation ADR 0021). The
// network they run on is built in network_test.go.
package main

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/cucumber/godog"
)

func registerSortCentreSteps(sc *godog.ScenarioContext, w *world) {
	sc.Step(`^a sort network with delivery stations "([^"]*)"$`, w.aNetworkWithStations)
	sc.Step(`^packages "([^"]*)" are labelled and handed over for station "([^"]*)"$`, w.packagesLabelledFor)
	sc.Step(`^the planner publishes a sort plan sending stations "([^"]*)" to their own departures$`, w.publishSortPlan)
	sc.Step(`^a cage "([^"]*)" for station "([^"]*)" is opened at the sortation center$`, w.openCage)
	sc.Step(`^packages "([^"]*)" are scanned into cage "([^"]*)"$`, w.scanIntoCage)
	sc.Step(`^scanning package "([^"]*)" into cage "([^"]*)" is refused as a misroute$`, w.scanMisroutedIntoCage)
	sc.Step(`^repeating that scan with the same key is refused again$`, w.repeatRefusedScan)
	sc.Step(`^(\d+) PackageMisrouted events? (?:is|are) published for package "([^"]*)"$`, w.misroutesPublished)
	sc.Step(`^cage "([^"]*)" is closed listing packages "([^"]*)"$`, w.closeCage)
	sc.Step(`^a load is opened for the departure to station "([^"]*)"$`, w.openLoad)
	sc.Step(`^scanning package "([^"]*)" directly onto the load for station "([^"]*)" is refused as a misroute$`, w.scanMisroutedOntoLoad)
	sc.Step(`^cage "([^"]*)" is loaded onto the load for station "([^"]*)" with one scan$`, w.loadCage)
	sc.Step(`^the load for station "([^"]*)" carries packages "([^"]*)" and books (\d+) places?$`, w.loadCarries)
	sc.Step(`^the load for station "([^"]*)" is closed, dispatched and received$`, w.moveLoad)
	sc.Step(`^LoadArrived for station "([^"]*)" lists packages "([^"]*)"$`, w.loadArrivedLists)
	sc.Step(`^shipping-and-tracking shows packages "([^"]*)" at station "([^"]*)"$`, w.packagesAtStation)
}

func (w *world) publishSortPlan(stations string) error {
	var entries []map[string]any
	date := ""
	for i, label := range strings.Split(stations, ",") {
		d := w.net.departure[label]
		departs, err := time.Parse(time.RFC3339, text(d, "departsAt"))
		if err != nil {
			return err
		}
		day := departs.UTC().Format(time.DateOnly)
		if date != "" && date != day {
			return fmt.Errorf("departures fall on %s and %s, one plan cannot cover both", date, day)
		}
		date = day
		entries = append(entries, map[string]any{
			"destinationStationNodeId": w.net.station[label], "departureId": d["departureId"], "sortPosition": fmt.Sprintf("P%d", i+1),
		})
	}
	plan, err := w.expect(http.MethodPut, linehaulBaseURL+"/sort-plans/"+w.net.sortNode+"/"+date,
		map[string]any{"entries": entries}, 200, 201)
	if err != nil {
		return err
	}
	if plan["revision"] != float64(1) {
		return fmt.Errorf("sort plan revision is %v, want 1", plan["revision"])
	}
	return nil
}

func (w *world) openCage(cage, station string) error {
	c, err := w.expect(http.MethodPost, linehaulBaseURL+"/containers", map[string]any{
		"nodeId": w.net.sortNode, "kind": "CAGE", "destinationStationNodeId": w.net.station[station],
	}, 201)
	if err != nil {
		return err
	}
	w.net.container[cage] = text(c, "containerId")
	return nil
}

func (w *world) cageURL(cage string) string {
	return linehaulBaseURL + "/containers/" + w.net.container[cage]
}

func (w *world) scanIntoCage(packages, cage string) error {
	for _, tn := range w.trackingNumbers(packages) {
		if _, err := w.expect(http.MethodPost, w.cageURL(cage)+"/packages", map[string]any{"trackingNumber": tn}, 200); err != nil {
			return err
		}
	}
	return nil
}

// refusedScan posts a scan that must be refused as a misroute and remembers it.
func (w *world) refusedScan(path, tracking, key string) error {
	status, body, err := w.netCall(http.MethodPost, path, key, map[string]any{"trackingNumber": tracking})
	if err != nil {
		return err
	}
	w.net.refusedPath, w.net.refusedKey, w.net.refusedTracking = path, key, tracking
	return refused(status, body, http.StatusConflict, "package-misrouted")
}

func (w *world) scanMisroutedIntoCage(pkg, cage string) error {
	return w.refusedScan(w.cageURL(cage)+"/packages", w.net.pkg[pkg], newIdempotencyKey())
}

func (w *world) repeatRefusedScan() error {
	return w.refusedScan(w.net.refusedPath, w.net.refusedTracking, w.net.refusedKey)
}

func (w *world) misroutesPublished(n int, pkg string) error {
	events, err := exactEvents(linehaulTopic, "PackageMisrouted", n, withData("trackingNumber", w.net.pkg[pkg]))
	if err != nil {
		return err
	}
	for _, e := range events {
		if got := text(e.Data, "nodeId"); got != w.net.sortNode {
			return fmt.Errorf("PackageMisrouted names node %q, want %q", got, w.net.sortNode)
		}
	}
	return nil
}

func samePackages(got []string, want []string) error {
	g, x := slices.Clone(got), slices.Clone(want)
	slices.Sort(g)
	slices.Sort(x)
	if !slices.Equal(g, x) {
		return fmt.Errorf("packages %v, want %v", g, x)
	}
	return nil
}

func (w *world) closeCage(cage, packages string) error {
	c, err := w.expect(http.MethodPost, w.cageURL(cage)+"/closures", nil, 200)
	if err != nil {
		return err
	}
	if c["state"] != "CLOSED" {
		return fmt.Errorf("cage is %v, want CLOSED", c["state"])
	}
	if err := samePackages(strs(c["trackingNumbers"]), w.trackingNumbers(packages)); err != nil {
		return err
	}
	events, err := exactEvents(linehaulTopic, "ContainerClosed", 1, withData("containerId", w.net.container[cage]))
	if err != nil {
		return err
	}
	return samePackages(strs(events[0].Data["trackingNumbers"]), w.trackingNumbers(packages))
}

func (w *world) openLoad(station string) error {
	l, err := w.expect(http.MethodPost, linehaulBaseURL+"/loads",
		map[string]any{"departureId": w.net.departure[station]["departureId"]}, 201)
	if err != nil {
		return err
	}
	w.net.load[station] = text(l, "loadId")
	return nil
}

func (w *world) loadURL(station string) string {
	return linehaulBaseURL + "/loads/" + w.net.load[station]
}

func (w *world) scanMisroutedOntoLoad(pkg, station string) error {
	return w.refusedScan(w.loadURL(station)+"/packages", w.net.pkg[pkg], newIdempotencyKey())
}

func (w *world) loadCage(cage, station string) error {
	if _, err := w.expect(http.MethodPost, w.loadURL(station)+"/containers",
		map[string]any{"containerId": w.net.container[cage]}, 200); err != nil {
		return err
	}
	c, err := w.expect(http.MethodGet, w.cageURL(cage), nil, 200)
	if err != nil {
		return err
	}
	if c["state"] != "LOADED" {
		return fmt.Errorf("cage is %v after loading, want LOADED", c["state"])
	}
	return nil
}

func (w *world) loadCarries(station, packages string, places int) error {
	// The load has no GET route: closing is a later step, so the departure's
	// booking and the idempotent re-load of the cage are what can be read.
	var load map[string]any
	for _, cage := range w.net.container {
		status, body, err := w.netCall(http.MethodPost, w.loadURL(station)+"/containers", "", map[string]any{"containerId": cage})
		if err != nil {
			return err
		}
		if status == http.StatusOK {
			load = body
		}
	}
	if load == nil {
		return fmt.Errorf("no cage is on the load for station %s", station)
	}
	if err := samePackages(strs(load["trackingNumbers"]), w.trackingNumbers(packages)); err != nil {
		return err
	}
	d, err := w.expect(http.MethodGet, linehaulBaseURL+"/departures/"+text(w.net.departure[station], "departureId"), nil, 200)
	if err != nil {
		return err
	}
	if d["bookedPackages"] != float64(places) {
		return fmt.Errorf("departure books %v packages, want %d", d["bookedPackages"], places)
	}
	return nil
}

func (w *world) moveLoad(station string) error {
	for _, step := range []struct{ path, state string }{{"closures", "CLOSED"}, {"dispatches", "DEPARTED"}, {"receipts", "ARRIVED"}} {
		l, err := w.expect(http.MethodPost, w.loadURL(station)+"/"+step.path, nil, 200)
		if err != nil {
			return err
		}
		if l["state"] != step.state {
			return fmt.Errorf("after %s the load is %v, want %s", step.path, l["state"], step.state)
		}
	}
	return nil
}

// loadArrivedLists checks the flat package list downstream services read: a
// container is internal to linehaul.
func (w *world) loadArrivedLists(station, packages string) error {
	events, err := exactEvents(linehaulTopic, "LoadArrived", 1, withData("loadId", w.net.load[station]))
	if err != nil {
		return err
	}
	if got := text(events[0].Data, "destinationNodeId"); got != w.net.station[station] {
		return fmt.Errorf("LoadArrived destination %q, want %q", got, w.net.station[station])
	}
	return samePackages(strs(events[0].Data["trackingNumbers"]), w.trackingNumbers(packages))
}

func (w *world) packagesAtStation(packages, station string) error {
	for _, tn := range w.trackingNumbers(packages) {
		if err := eventuallyWithin(networkWait, func() error {
			j, err := w.expect(http.MethodGet, shippingTrackingBaseURL+"/journeys/"+tn, nil, 200)
			if err != nil {
				return err
			}
			scans, _ := j["scans"].([]any)
			for _, s := range scans {
				m, _ := s.(map[string]any)
				if m["nodeId"] == w.net.station[station] && m["scanType"] == "STATION_ARRIVAL" && j["state"] == "AT_STATION" {
					return nil
				}
			}
			return fmt.Errorf("journey %s is %v", tn, j)
		}); err != nil {
			return err
		}
	}
	return nil
}
