// Steps for features/despatch_advice.feature, pallet_plan.feature and
// shift_projection.feature. The feature headers say what is real and what is
// injected.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/cucumber/godog"
	"github.com/segmentio/kafka-go"
)

const (
	typeDespatchAdviceIssued  = "com.warehouse.wms.outbound-shipping.despatchadvice.DespatchAdviceIssued"
	typePalletBuildPlanned    = "com.warehouse.wms.outbound-shipping.palletbuildplan.PalletBuildPlanned"
	typeCutoffAtRisk          = "com.warehouse.wes.warehouse-planning.shiftprojection.CutoffAtRisk"
	typeCutoffRiskCleared     = "com.warehouse.wes.warehouse-planning.shiftprojection.CutoffRiskCleared"
	typeLabourMoveRecommended = "com.warehouse.wes.workforce-management.moverecommendation.LabourMoveRecommended"

	topicPlanningEvents  = "warehouse.warehouse-planning.events"
	topicWorkforceEvents = "warehouse.workforce.events"

	// shipperPrefix is env.sh's SHIPPER_GS1_COMPANY_PREFIX.
	shipperPrefix = "0614142"
)

// netwms is one scenario's state.
type netwms struct {
	p5       *p5State
	stations map[string]string         // capability -> station id
	manifest map[string]map[string]any // order -> fulfillment-execution's PackageManifested data
	orders   []string                  // manifest order, for determinism
	sscc     map[string]string         // order -> SSCC
	glns     map[string]string         // receiver label -> GLN
	plan     map[string]any
	workers  map[string][]string // path -> associate ids
	move     map[string]any
}

func (st *netwms) pkg(order string) (string, error) {
	id, _ := st.manifest[order]["package_id"].(string)
	if id == "" {
		return "", fmt.Errorf("order %s has no manifested package", order)
	}
	return id, nil
}

// packTask creates, claims and seals a PACK task of order at a private
// station, then runs SLAM and reads the producer's PackageManifested.
func (st *netwms) packTask(w *world, order string, skus []string, caseQty int) error {
	capability := "netwms-" + w.runDigits()
	station, ok := st.stations[capability]
	if !ok {
		station = w.rs("NW-PACK-<run>")
		if err := w.expectOKOr409(w.doJSON(http.MethodPost, fulfillmentBaseURL+"/stations",
			map[string]any{"stationId": station, "capabilities": []string{capability}})); err != nil {
			return err
		}
		if err := w.checkInAt(station, w.rs("NW-PACKER-<run>")); err != nil {
			return err
		}
		st.stations[capability] = station
	}
	cutoff := time.Now().UTC().Truncate(24 * time.Hour).Add(16 * time.Hour)
	if err := w.expectOK2xx(w.doJSON(http.MethodPost, fulfillmentBaseURL+"/tasks", map[string]any{
		"type": "PACK", "cpt": cutoff.Format(time.RFC3339), "orderRef": order, "requiredCapabilities": []string{capability},
	})); err != nil {
		return fmt.Errorf("create PACK task of %s: %w", order, err)
	}
	if err := w.expectOK2xx(w.doJSON(http.MethodPost, fmt.Sprintf("%s/stations/%s/task-claims", fulfillmentBaseURL, station),
		map[string]any{"taskType": "PACK"})); err != nil {
		return fmt.Errorf("claim PACK task of %s: %w", order, err)
	}
	if got := w.last.json()["orderRef"]; got != order {
		return fmt.Errorf("claimed the task of %v, want %s", got, order)
	}
	task, _ := w.last.json()["id"].(string)
	body := map[string]any{"stationId": station, "contents": skus}
	if caseQty > 0 {
		body["shipInOwnContainer"], body["lineQuantity"] = true, caseQty
	}
	if err := w.expectOK2xx(w.doJSON(http.MethodPost, fmt.Sprintf("%s/tasks/%s/package-seals", fulfillmentBaseURL, task), body)); err != nil {
		return fmt.Errorf("seal package of %s: %w", order, err)
	}
	pkg, _ := w.last.json()["id"].(string)
	if err := w.expectOK2xx(w.doJSON(http.MethodPost, fmt.Sprintf("%s/packages/%s/slam-runs", fulfillmentBaseURL, pkg),
		map[string]any{"actualWeight": 6500, "expectedWeight": 6500})); err != nil {
		return fmt.Errorf("SLAM package %s: %w", pkg, err)
	}
	data, err := expectKafkaEvent(topicFulfillmentEvents, typePackageManifestedFul, func(d map[string]any) bool {
		return d["package_id"] == pkg
	}, "package "+pkg)
	if err != nil {
		return err
	}
	st.manifest[order] = data
	st.orders = append(st.orders, order)
	return nil
}

func skuQuantities(lines any) string {
	var out []string
	for _, l := range asList(lines) {
		out = append(out, fmt.Sprintf("%v=%v", asMap(l)["sku"], asMap(l)["quantity"]))
	}
	sort.Strings(out)
	return strings.Join(out, ",")
}

// manifestsReachOutbound republishes each real manifest with the site added
// until outbound-shipping's load of the site holds every package. A manifest
// that arrives before the CPT schedule is ignored, not retried, so it is
// published again under a new event id.
func (st *netwms) manifestsReachOutbound(w *world, site string) error {
	for _, order := range st.orders {
		data := map[string]any{}
		for k, v := range st.manifest[order] {
			data[k] = v
		}
		if data["source_order_id"] != order {
			return fmt.Errorf("fulfillment-execution's manifest of %s names source order %v", order, data["source_order_id"])
		}
		data["site_id"] = site
		pkg, err := st.pkg(order)
		if err != nil {
			return err
		}
		if err := eventually(func() error {
			if id, err := w.outboundLoadOf(site); err == nil {
				if err := w.doJSON(http.MethodGet, fmt.Sprintf("%s/loads/%s/packages?limit=100", outboundBaseURL, id), nil); err != nil {
					return err
				}
				for _, p := range asList(w.last.json()["items"]) {
					if asMap(p)["id"] == pkg {
						return nil
					}
				}
			}
			if err := publishInjectedCloudEvent(topicFulfillmentEvents, "/warehouse/fulfillment-execution", typePackageManifestedFul,
				"urn:warehouse:fulfillment-execution:events:PackageManifested:v1", pkg, time.Now(), data); err != nil {
				return err
			}
			return fmt.Errorf("outbound-shipping's load of %s does not hold package %s yet", site, pkg)
		}); err != nil {
			return err
		}
	}
	return nil
}

func (st *netwms) advices(w *world, site string) ([]any, error) {
	load, err := w.outboundLoadOf(site)
	if err != nil {
		return nil, err
	}
	if err := w.doJSON(http.MethodGet, fmt.Sprintf("%s/loads/%s/despatch-advices", outboundBaseURL, load), nil); err != nil {
		return nil, err
	}
	if w.last.status != http.StatusOK {
		return nil, fmt.Errorf("despatch advices of %s: %d %s", load, w.last.status, w.last.body)
	}
	return asList(w.last.json()["items"]), nil
}

func (st *netwms) advice(w *world, site, receiver, status string) (map[string]any, error) {
	items, err := st.advices(w, site)
	if err != nil {
		return nil, err
	}
	for _, a := range items {
		if got := asMap(a); got["receiver_gln"] == st.glns[receiver] {
			if got["status"] != status {
				return nil, fmt.Errorf("advice of receiver %s is %v, want %s (%s)", receiver, got["status"], status, w.last.body)
			}
			return got, nil
		}
	}
	return nil, fmt.Errorf("no advice of receiver %s (%s)", receiver, w.last.body)
}

// advicePublished counts the distinct DespatchAdviceIssued of a receiver on the
// whole topic (partition 0 up to its end offset: ensure-topics creates one
// partition), so "none" and "once" are both read, never just timed out.
func (st *netwms) advicePublished(receiver string, want int) error {
	gln := st.glns[receiver]
	return eventually(func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		end, err := lastOffset(ctx, topicOutboundEvents)
		if err != nil {
			return err
		}
		r := kafka.NewReader(kafka.ReaderConfig{Brokers: kafkaBrokerList(), Topic: topicOutboundEvents, MaxBytes: 10 << 20, MaxWait: 250 * time.Millisecond})
		defer func() { _ = r.Close() }()
		seen := map[string]bool{}
		for r.Offset() < end {
			msg, err := r.ReadMessage(ctx)
			if err != nil {
				return err
			}
			var m ceMessage
			if json.Unmarshal(msg.Value, &m) == nil && m.Type == typeDespatchAdviceIssued && m.payload()["receiver_gln"] == gln {
				seen[string(m.Data)] = true
			}
		}
		if len(seen) != want {
			return fmt.Errorf("receiver %s has %d DespatchAdviceIssued, want %d", receiver, len(seen), want)
		}
		return nil
	})
}

// ---- pallet plan ------------------------------------------------------

func (st *netwms) readPlan(w *world, method, site, suffix string) error {
	load, err := w.outboundLoadOf(site)
	if err != nil {
		return err
	}
	if err := w.doJSON(method, fmt.Sprintf("%s/loads/%s/pallet-plans%s", outboundBaseURL, load, suffix), nil); err != nil {
		return err
	}
	if w.last.status != http.StatusOK {
		return fmt.Errorf("pallet plan: %d %s", w.last.status, w.last.body)
	}
	st.plan = w.last.json()
	return nil
}

// palletShape renders the plan's pallets in order as "count@stop".
func (st *netwms) palletShape() string {
	var out []string
	for _, p := range asList(st.plan["pallets"]) {
		out = append(out, fmt.Sprintf("%d@%v", len(asList(asMap(p)["package_ids"])), asMap(p)["stop_sequence"]))
	}
	return strings.Join(out, ",")
}

func (st *netwms) casePackageIDs(prefix string, from, to int) ([]string, error) {
	var out []string
	for i := from; i <= to; i++ {
		id, err := st.pkg(fmt.Sprintf("%s-%02d", prefix, i))
		if err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	sort.Strings(out)
	return out, nil
}

func palletPackages(plan map[string]any, stop int) []string {
	var out []string
	for _, p := range asList(plan["pallets"]) {
		if s, _ := toFloat(asMap(p)["stop_sequence"]); stop == 0 || int(s) == stop {
			for _, id := range asList(asMap(p)["package_ids"]) {
				out = append(out, fmt.Sprint(id))
			}
		}
	}
	sort.Strings(out)
	return out
}

// ---- shift projection -------------------------------------------------

func (st *netwms) projection(w *world, site, path, state string, units, working, required int) error {
	return eventuallyWithin(90*time.Second, func() error {
		if err := w.doJSON(http.MethodGet, fmt.Sprintf("%s/sites/%s/shift-projection", warehousePlanningBaseURL, site), nil); err != nil {
			return err
		}
		for _, p := range asList(w.last.json()["paths"]) {
			got := asMap(p)
			if !strings.EqualFold(fmt.Sprint(got["path_id"]), path) {
				continue
			}
			have := fmt.Sprintf("%v units=%v working=%v required=%v", got["state"], got["backlog_units"], got["working_heads"], got["required_heads"])
			if want := fmt.Sprintf("%s units=%d working=%d required=%d", state, units, working, required); have != want {
				return fmt.Errorf("projection of %s is %q, want %q", path, have, want)
			}
			return nil
		}
		return fmt.Errorf("no projection of %s yet (%d %s)", path, w.last.status, w.last.body)
	})
}

func (st *netwms) planningEvent(site, path, eventType string) error {
	_, err := expectKafkaEvent(topicPlanningEvents, eventType, func(d map[string]any) bool {
		return d["site_id"] == site && strings.EqualFold(fmt.Sprint(d["path_id"]), path)
	}, site+"/"+path)
	return err
}

func (st *netwms) shiftSetup(w *world, site, in, out, shift string) error {
	for i := 1; i <= 3; i++ {
		station := w.rs(fmt.Sprintf("NW-PICK%d-<run>", i))
		if err := w.expectOKOr409(w.doJSON(http.MethodPost, fulfillmentBaseURL+"/stations",
			map[string]any{"stationId": station, "capabilities": []string{"pick"}})); err != nil {
			return err
		}
	}
	line := func(path string) map[string]any {
		return map[string]any{"pathId": path, "plannedHeads": 2, "plannedRate": 5, "plannedHours": 8, "installedStations": 3}
	}
	// The catalogue reaches workforce-management over Kafka, hence the wait.
	if err := eventually(func() error {
		return w.expectOK2xx(w.doJSON(http.MethodPost, workforceBaseURL+"/shift-plans",
			map[string]any{"siteCode": site, "shiftId": shift, "lines": []any{line(in), line(out)}}))
	}); err != nil {
		return fmt.Errorf("commit shift plan: %w", err)
	}
	for _, path := range []string{in, out} {
		if err := w.expectOK2xx(w.doJSON(http.MethodPut, fmt.Sprintf("%s/labour-plans/%s/%s/%s", warehousePlanningBaseURL, site, shift, path),
			map[string]any{"rate_units_per_hour": 5, "installed_stations": 4, "planned_heads": 2, "hours": 8,
				"shift_start": time.Now().UTC().Add(-time.Hour).Truncate(time.Second).Format(time.RFC3339)})); err != nil {
			return fmt.Errorf("labour plan of %s: %w", path, err)
		}
	}
	return nil
}

func (st *netwms) work(w *world, site, path string, n int) error {
	for i := 1; i <= n; i++ {
		id := fmt.Sprintf("SPW-%s-%d-%d", path, len(st.workers[path]), i)
		if err := w.expectOK2xx(w.doJSON(http.MethodPost, workforceBaseURL+"/associates/"+id+"/shift-starts",
			map[string]any{"siteCode": site})); err != nil {
			return err
		}
		if err := w.expectOK2xx(w.doJSON(http.MethodPost, workforceBaseURL+"/associates/"+id+"/certifications",
			map[string]any{"certification": "pick"})); err != nil {
			return err
		}
		if err := w.expectOK2xx(w.doJSON(http.MethodPost, workforceBaseURL+"/associates/"+id+"/assignments",
			map[string]any{"pathId": path})); err != nil {
			return err
		}
		st.workers[path] = append(st.workers[path], id)
	}
	return nil
}

func (st *netwms) backlog(w *world, site, path string, n, minutes int) error {
	// One cutoff for the whole batch: each distinct instant is its own bucket.
	due := time.Now().UTC().Add(time.Duration(minutes) * time.Minute).Truncate(time.Second).Format(time.RFC3339)
	for i := 1; i <= n; i++ {
		order := fmt.Sprintf("SPO-%s-%d", path, i)
		if err := publishInjectedCloudEvent(topicOrderEvents, "/warehouse/order-management", typeOrderAllocatedFull,
			"urn:warehouse:order-management:events:OrderAllocated:v1", order, time.Now(), map[string]any{
				"order_id": order, "site_id": site,
				"promise_date": due,
				"lines":        []any{map[string]any{"line_no": 1, "sku": "SP-SKU", "path_id": path, "gift_wrap": false}},
			}); err != nil {
			return err
		}
	}
	return nil
}

func (st *netwms) recommendations(w *world, site, shift string) ([]any, error) {
	if err := w.doJSON(http.MethodGet, fmt.Sprintf("%s/sites/%s/shifts/%s/move-recommendations", workforceBaseURL, site, shift), nil); err != nil {
		return nil, err
	}
	if w.last.status != http.StatusOK {
		return nil, fmt.Errorf("move recommendations: %d %s", w.last.status, w.last.body)
	}
	return asList(w.last.json()["items"]), nil
}

func registerNetwmsSteps(sc *godog.ScenarioContext, w *world) {
	st := &netwms{}
	reset := func() {
		*st = netwms{
			p5:       &p5State{caseGtin: map[string]string{}, caseUnit: map[string]int{}},
			stations: map[string]string{}, manifest: map[string]map[string]any{}, sscc: map[string]string{},
			glns: map[string]string{}, workers: map[string][]string{},
		}
	}
	reset()
	r := func(s string) string { return w.rs(s) }

	// ---- manifests --------------------------------------------------
	sc.Step(`^fulfillment-execution manifests a carton of order "([^"]*)" holding SKUs "([^"]*)"$`, func(order, skus string) error {
		return st.packTask(w, r(order), strings.Split(r(skus), ","), 0)
	})
	sc.Step(`^fulfillment-execution's manifest of order "([^"]*)" carries lines "([^"]*)"$`, func(order, lines string) error {
		if got := skuQuantities(st.manifest[r(order)]["lines"]); got != r(lines) {
			return fmt.Errorf("manifest lines = %q, want %q", got, r(lines))
		}
		return nil
	})
	sc.Step(`^the manifests of site "([^"]*)" reach outbound-shipping$`, func(site string) error {
		return st.manifestsReachOutbound(w, r(site))
	})

	// ---- despatch advice --------------------------------------------
	sc.Step(`^receivers "([^"]*)" and "([^"]*)" require a despatch advice in outbound-shipping$`, func(a, b string) error {
		digits := w.runDigits() + "000000000000"
		for i, label := range []string{a, b} {
			body := "8" + strconv.Itoa(i) + digits[:10]
			st.glns[label] = body + gs1CheckDigit(body)
			if err := w.expectOK2xx(w.doJSON(http.MethodPut, outboundBaseURL+"/receiver-profiles/"+st.glns[label],
				map[string]any{"despatch_advice_required": true, "label_format": "GS1_128_SSCC"})); err != nil {
				return err
			}
		}
		return nil
	})
	instruct := func(order, gln string, stop int) error {
		body := map[string]any{"receiver_gln": gln}
		if stop > 0 {
			body["stop_sequence"] = stop
		}
		return w.doJSON(http.MethodPut, fmt.Sprintf("%s/orders/%s/shipping-instructions", outboundBaseURL, order), body)
	}
	sc.Step(`^order "([^"]*)" ships to receiver "([^"]*)" in outbound-shipping$`, func(order, receiver string) error {
		return w.expectOK2xx(instruct(r(order), st.glns[receiver], 0))
	})
	sc.Step(`^changing the receiver of order "([^"]*)" is refused with (\d+) "([^"]*)"$`, func(order string, status int, slug string) error {
		if err := instruct(r(order), st.glns["B"], 0); err != nil {
			return err
		}
		return problemIs(w, status, slug)
	})
	assign := func(order string) (string, error) {
		pkg, err := st.pkg(order)
		if err != nil {
			return "", err
		}
		if err := w.expectOK2xx(w.doJSON(http.MethodPost, outboundBaseURL+"/packages/"+pkg+"/sscc-assignments", nil)); err != nil {
			return "", err
		}
		sscc, _ := w.last.json()["sscc"].(string)
		return sscc, nil
	}
	sc.Step(`^outbound-shipping assigns an SSCC to the package of order "([^"]*)"$`, func(order string) error {
		sscc, err := assign(r(order))
		if err != nil {
			return err
		}
		if len(sscc) != 18 || !strings.HasPrefix(sscc, "1"+shipperPrefix) || gs1CheckDigit(sscc[:17]) != sscc[17:] {
			return fmt.Errorf("SSCC %q is not extension 1 + prefix %s + serial + check digit", sscc, shipperPrefix)
		}
		st.sscc[r(order)] = sscc
		return nil
	})
	sc.Step(`^asking again returns the same SSCC for the package of order "([^"]*)"$`, func(order string) error {
		sscc, err := assign(r(order))
		if err != nil {
			return err
		}
		if sscc != st.sscc[r(order)] {
			return fmt.Errorf("second assignment gave %s, first %s", sscc, st.sscc[r(order)])
		}
		return nil
	})
	eachPackage := func(site string, do func(pkg, site string) error) error {
		for _, order := range st.orders {
			pkg, err := st.pkg(order)
			if err != nil {
				return err
			}
			if err := do(pkg, r(site)); err != nil {
				return err
			}
		}
		return nil
	}
	sc.Step(`^every package of site "([^"]*)" stages at its staging lane in outbound-shipping$`, func(site string) error {
		return eachPackage(site, w.packageStagesAtLane)
	})
	sc.Step(`^every package of site "([^"]*)" loads through its door in outbound-shipping$`, func(site string) error {
		return eachPackage(site, w.packageLoadsThroughDoor)
	})
	sc.Step(`^outbound-shipping eventually has the load of site "([^"]*)" SHIP_CONFIRMED$`, func(site string) error {
		return eventually(func() error { return w.loadIs(site, "SHIP_CONFIRMED") })
	})
	sc.Step(`^the load of site "([^"]*)" has (no|\d+) despatch advices?$`, func(site, n string) error {
		items, err := st.advices(w, r(site))
		if err != nil {
			return err
		}
		want, _ := strconv.Atoi(n) // "no" is 0
		if len(items) != want {
			return fmt.Errorf("%d despatch advices, want %d (%s)", len(items), want, w.last.body)
		}
		return nil
	})
	sc.Step(`^the advice of receiver "([^"]*)" for site "([^"]*)" is ISSUED with the SSCC of order "([^"]*)" and lines "([^"]*)"$`, func(receiver, site, order, lines string) error {
		a, err := st.advice(w, r(site), receiver, "ISSUED")
		if err != nil {
			return err
		}
		units := asList(a["shipping_units"])
		if len(units) != 1 || len(asList(a["missing"])) != 0 {
			return fmt.Errorf("want one complete shipping unit (%s)", w.last.body)
		}
		u := asMap(units[0])
		if u["sscc"] != st.sscc[r(order)] || u["source_order_id"] != r(order) || skuQuantities(u["lines"]) != r(lines) {
			return fmt.Errorf("unit %v, want SSCC %s of %s with %s", u, st.sscc[r(order)], r(order), r(lines))
		}
		return nil
	})
	sc.Step(`^the advice of receiver "([^"]*)" for site "([^"]*)" is INCOMPLETE because the package of order "([^"]*)" has ([A-Z_]+)$`, func(receiver, site, order, reason string) error {
		a, err := st.advice(w, r(site), receiver, "INCOMPLETE")
		if err != nil {
			return err
		}
		pkg, err := st.pkg(r(order))
		if err != nil {
			return err
		}
		missing := asList(a["missing"])
		if len(missing) != 1 || asMap(missing[0])["package_id"] != pkg || fmt.Sprint(asMap(missing[0])["reasons"]) != "["+reason+"]" {
			return fmt.Errorf("missing = %v, want %s %s", missing, pkg, reason)
		}
		return nil
	})
	sc.Step(`^the incomplete despatch advices of site "([^"]*)" are completed$`, func(site string) error {
		load, err := w.outboundLoadOf(r(site))
		if err != nil {
			return err
		}
		return w.expectOK2xx(w.doJSON(http.MethodPost, fmt.Sprintf("%s/loads/%s/despatch-advices", outboundBaseURL, load), nil))
	})
	sc.Step(`^DespatchAdviceIssued is published once for receiver "([^"]*)" and not for receiver "([^"]*)"$`, func(a, b string) error {
		if err := st.advicePublished(a, 1); err != nil {
			return err
		}
		return st.advicePublished(b, 0)
	})
	sc.Step(`^DespatchAdviceIssued is published once for receiver "([^"]*)" and once for receiver "([^"]*)"$`, func(a, b string) error {
		if err := st.advicePublished(a, 1); err != nil {
			return err
		}
		return st.advicePublished(b, 1)
	})

	// ---- pallet plan ------------------------------------------------
	sc.Step(`^SKU "([^"]*)" has a CASE of (\d+) at (\d+)x(\d+)x(\d+) mm and (\d+) g that bears (\d+) g$`, func(sku string, per, l, wd, h, g, bears int) error {
		if err := st.p5.declare(w, sku, per, &p5Dims{l: l, w: wd, h: h, g: g}); err != nil {
			return err
		}
		return w.expectOK2xx(w.doJSON(http.MethodPut, fmt.Sprintf("%s/products/%s/pack-levels/CASE/stacking", productMasterBaseURL, r(sku)),
			map[string]any{"orientation": "ANY", "maxLoadOnTopG": bears}))
	})
	sc.Step(`^fulfillment-execution manifests (\d+) case packages of SKU "([^"]*)" for orders "([^"]*)"$`, func(n int, sku, prefix string) error {
		sku = r(sku)
		units := st.p5.caseUnit[sku]
		for i := 1; i <= n; i++ {
			order := fmt.Sprintf("%s-%02d", r(prefix), i)
			// The CASE level reaches fulfillment-execution over Kafka; a seal
			// refused before it arrives seals nothing, so the pack is retried
			// for the first package only by waiting on the seal itself.
			if err := st.packCase(w, order, sku, units); err != nil {
				return err
			}
		}
		return nil
	})
	policy := func(site string, l, wd, h, gross, tare int) error {
		return w.expectOK2xx(w.doJSON(http.MethodPut, outboundBaseURL+"/pallet-policies/"+r(site), map[string]any{
			"base_length_mm": l, "base_width_mm": wd, "max_height_mm": h, "max_gross_weight_g": gross, "pallet_tare_g": tare,
		}))
	}
	sc.Step(`^site "([^"]*)" has a pallet policy for a (\d+)x(\d+) mm base, (\d+) mm high, (\d+) g gross, (\d+) g tare$`, policy)
	sc.Step(`^planning pallets for site "([^"]*)" is refused with (\d+) "([^"]*)"$`, func(site string, status int, slug string) error {
		load, err := w.outboundLoadOf(r(site))
		if err != nil {
			return err
		}
		if err := w.doJSON(http.MethodPost, fmt.Sprintf("%s/loads/%s/pallet-plans", outboundBaseURL, load), nil); err != nil {
			return err
		}
		return problemIs(w, status, slug)
	})
	sc.Step(`^the pallet plan of site "([^"]*)" eventually has pallets "([^"]*)" of (\d+) mm and (\d+) g leaving the carton unplaced as ([A-Z_]+)$`,
		func(site, shape string, height, weight int, reason string) error {
			carton, err := st.pkg(r("PP-CARTON-<run>"))
			if err != nil {
				return err
			}
			cases, err := st.casePackageIDs(r("PP-<run>"), 1, 12)
			if err != nil {
				return err
			}
			// Eventually: the product copy is fed over Kafka.
			return eventually(func() error {
				if err := st.readPlan(w, http.MethodPost, r(site), ""); err != nil {
					return err
				}
				if got := st.palletShape(); got != shape {
					return fmt.Errorf("pallets = %s, want %s (%s)", got, shape, w.last.body)
				}
				for _, p := range asList(st.plan["pallets"]) {
					h, _ := toFloat(asMap(p)["height_mm"])
					g, _ := toFloat(asMap(p)["weight_g"])
					if int(h) != height || int(g) != weight {
						return fmt.Errorf("pallet %v mm %v g, want %d mm %d g", h, g, height, weight)
					}
				}
				if got := palletPackages(st.plan, 0); !slices.Equal(got, cases) {
					return fmt.Errorf("placed %v, want exactly the 12 case packages %v", got, cases)
				}
				un := asList(st.plan["unplaced"])
				if len(un) != 1 || asMap(un[0])["package_id"] != carton || asMap(un[0])["reason"] != reason {
					return fmt.Errorf("unplaced = %v, want %s %s", un, carton, reason)
				}
				return nil
			})
		})
	sc.Step(`^the latest pallet plan of site "([^"]*)" is (current|stale)$`, func(site, state string) error {
		if err := st.readPlan(w, http.MethodGet, r(site), "/latest"); err != nil {
			return err
		}
		if st.plan["stale"] != (state == "stale") {
			return fmt.Errorf("stale = %v, want the plan %s", st.plan["stale"], state)
		}
		return nil
	})
	sc.Step(`^orders "([^"]*)" 1 to 4 are stop 1 and 5 to 12 are stop 2$`, func(prefix string) error {
		body := "88" + (w.runDigits() + "000000000000")[:10]
		for i := 1; i <= 12; i++ {
			stop := 1
			if i > 4 {
				stop = 2
			}
			if err := w.expectOK2xx(instruct(fmt.Sprintf("%s-%02d", r(prefix), i), body+gs1CheckDigit(body), stop)); err != nil {
				return err
			}
		}
		return nil
	})
	sc.Step(`^outbound-shipping plans pallets for site "([^"]*)" again$`, func(site string) error {
		return st.readPlan(w, http.MethodPost, r(site), "")
	})
	sc.Step(`^its pallets are "([^"]*)", none mixing stops$`, func(shape string) error {
		if got := st.palletShape(); got != shape {
			return fmt.Errorf("pallets = %s, want %s", got, shape)
		}
		for stop, span := range map[int][2]int{1: {1, 4}, 2: {5, 12}} {
			want, err := st.casePackageIDs(r("PP-<run>"), span[0], span[1])
			if err != nil {
				return err
			}
			if got := palletPackages(st.plan, stop); !slices.Equal(got, want) {
				return fmt.Errorf("stop %d holds %v, want %v", stop, got, want)
			}
		}
		return nil
	})
	sc.Step(`^PalletBuildPlanned of the latest plan of site "([^"]*)" is published$`, func(site string) error {
		load, err := w.outboundLoadOf(r(site))
		if err != nil {
			return err
		}
		_, err = expectKafkaEvent(topicOutboundEvents, typePalletBuildPlanned, func(d map[string]any) bool {
			return d["load_id"] == load && d["version"] == st.plan["version"] && len(asList(d["pallets"])) == len(asList(st.plan["pallets"]))
		}, "load "+load)
		return err
	})

	// ---- shift projection -------------------------------------------
	sc.Step(`^wes-work-planning, workforce-management and warehouse-planning are healthy$`, func() error {
		for _, base := range []string{wesBaseURL, workforceBaseURL, warehousePlanningBaseURL} {
			if err := w.doJSON(http.MethodGet, base+"/healthz", nil); err != nil {
				return err
			}
			if w.last.status != http.StatusOK {
				return fmt.Errorf("%s/healthz: %d", base, w.last.status)
			}
		}
		return nil
	})
	sc.Step(`^site "([^"]*)" has pick paths "([^"]*)" and "([^"]*)" with a committed shift "([^"]*)" and labour plans at 5 units per hour$`, func(site, in, out, shift string) error {
		return st.shiftSetup(w, r(site), r(in), r(out), r(shift))
	})
	sc.Step(`^(\d+) associate works the path "([^"]*)" and (\d+) associates work the path "([^"]*)" at site "([^"]*)"$`, func(a int, in string, b int, out, site string) error {
		if err := st.work(w, r(site), r(in), a); err != nil {
			return err
		}
		return st.work(w, r(site), r(out), b)
	})
	sc.Step(`^(\d+) work units? of site "([^"]*)" (?:is|are) due on "([^"]*)" in (\d+) minutes$`, func(n int, site, path string, minutes int) error {
		return st.backlog(w, r(site), r(path), n, minutes)
	})
	sc.Step(`^warehouse-planning eventually projects "([^"]*)" at site "([^"]*)" (OK|AT_RISK) with (\d+) units, (\d+) working and (\d+) required heads$`,
		func(path, site, state string, units, working, required int) error {
			return st.projection(w, r(site), r(path), state, units, working, required)
		})
	sc.Step(`^(CutoffAtRisk|CutoffRiskCleared) is published for "([^"]*)" at site "([^"]*)"$`, func(name, path, site string) error {
		t := map[string]string{"CutoffAtRisk": typeCutoffAtRisk, "CutoffRiskCleared": typeCutoffRiskCleared}[name]
		return st.planningEvent(r(site), r(path), t)
	})
	sc.Step(`^workforce-management eventually recommends moving (\d+) head from "([^"]*)" to "([^"]*)" at site "([^"]*)" shift "([^"]*)"$`,
		func(heads int, from, to, site, shift string) error {
			return eventuallyWithin(60*time.Second, func() error {
				items, err := st.recommendations(w, r(site), r(shift))
				if err != nil {
					return err
				}
				for _, i := range items {
					got := asMap(i)
					h, _ := toFloat(got["heads"])
					if got["status"] == "PROPOSED" && int(h) == heads && strings.EqualFold(fmt.Sprint(got["fromPathId"]), r(from)) &&
						strings.EqualFold(fmt.Sprint(got["toPathId"]), r(to)) {
						st.move = got
						return nil
					}
				}
				return fmt.Errorf("no such recommendation yet (%s)", w.last.body)
			})
		})
	sc.Step(`^LabourMoveRecommended is published for that recommendation$`, func() error {
		_, err := expectKafkaEvent(topicWorkforceEvents, typeLabourMoveRecommended, func(d map[string]any) bool {
			return d["recommendation_id"] == st.move["recommendationId"] && d["from_path_id"] == st.move["fromPathId"] && d["to_path_id"] == st.move["toPathId"]
		}, fmt.Sprint(st.move["recommendationId"]))
		return err
	})
	sc.Step(`^the supervisor accepts the recommendation$`, func() error {
		return w.expectOK2xx(w.doJSON(http.MethodPost, fmt.Sprintf("%s/sites/%v/shifts/%v/move-recommendations/%v/acceptances",
			workforceBaseURL, st.move["siteCode"], st.move["shiftId"], st.move["recommendationId"]), nil))
	})
	sc.Step(`^the recommendation is ACCEPTED and nobody has moved$`, func() error {
		if w.last.json()["status"] != "ACCEPTED" {
			return fmt.Errorf("recommendation = %s", w.last.body)
		}
		// The heads are still where they were: the projection of the
		// receiving path keeps 1 working head across a few passes.
		time.Sleep(5 * time.Second)
		return st.projection(w, fmt.Sprint(st.move["siteCode"]), fmt.Sprint(st.move["toPathId"]), "AT_RISK", 10, 1, 2)
	})
	sc.Step(`^the supervisor assigns one associate of "([^"]*)" to "([^"]*)"$`, func(from, to string) error {
		return w.expectOK2xx(w.doJSON(http.MethodPost, workforceBaseURL+"/associates/"+st.workers[r(from)][0]+"/assignments",
			map[string]any{"pathId": r(to)}))
	})

	sc.Before(func(ctx context.Context, _ *godog.Scenario) (context.Context, error) {
		reset()
		return ctx, nil
	})
}

// packCase packs one own-container case, waiting for fulfillment-execution to
// know the CASE level on the first package.
func (st *netwms) packCase(w *world, order, sku string, units int) error {
	if len(st.orders) > 0 {
		return st.packTask(w, order, []string{sku}, units)
	}
	// Probe on a throwaway order with one each short of a case: refused
	// no-case-level until the level has arrived, quantity-mismatch after.
	probe := &p5State{station: w.rs("NW-PROBE-<run>")}
	capability := "netwms-probe-" + w.runDigits()
	if err := w.expectOKOr409(w.doJSON(http.MethodPost, fulfillmentBaseURL+"/stations",
		map[string]any{"stationId": probe.station, "capabilities": []string{capability}})); err != nil {
		return err
	}
	if err := w.checkInAt(probe.station, w.rs("NW-PROBER-<run>")); err != nil {
		return err
	}
	if err := w.expectOK2xx(w.doJSON(http.MethodPost, fulfillmentBaseURL+"/tasks", map[string]any{
		"type": "PACK", "cpt": time.Now().UTC().Add(time.Hour).Format(time.RFC3339), "orderRef": order + "-probe",
		"requiredCapabilities": []string{capability},
	})); err != nil {
		return err
	}
	if err := w.expectOK2xx(w.doJSON(http.MethodPost, fmt.Sprintf("%s/stations/%s/task-claims", fulfillmentBaseURL, probe.station),
		map[string]any{"taskType": "PACK"})); err != nil {
		return err
	}
	probe.taskID, _ = w.last.json()["id"].(string)
	if err := eventually(func() error {
		if err := probe.seal(w, sku, true, units-1); err != nil {
			return err
		}
		return problemIs(w, http.StatusUnprocessableEntity, "ship-in-own-container-quantity-mismatch")
	}); err != nil {
		return fmt.Errorf("fulfillment-execution never learned the CASE level: %w", err)
	}
	return st.packTask(w, order, []string{sku}, units)
}
