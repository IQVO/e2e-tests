package main

// Step definitions for features/equipment_journey.feature: a level-6 pallet replenishment waits for a
// reach truck whose operator signed on, and a cart pick does not.
//
// Contexts (all driven black-box, over REST, never through a sibling's Go packages):
//
//	facility-layout      declares that level 06 of an aisle is reached only with a high lift (access profile)
//	                     and that the two bins hold pallets (handling unit)
//	equipment-management owns the reach truck: its type, its pre-use inspection and who is signed on
//	fulfillment-execution derives a task's equipment needs from the layout copy when the task is created,
//	                     keeps an equipment copy and matches a claim against the occupant's grants
//
// Kafka is READ for the facts the services publish (TaskLeaseReleased, TaskWaitingForEquipment) and for how far
// fulfillment-execution's layout consumer has got; it is WRITTEN in exactly one place: the
// ReplenishmentRequested fact of pick-face-replenishment, which this harness does not run (its consumer,
// wes-work-planning, is real). The licence of the operator is NOT part of this journey: workforce-scheduling does
// not publish qualifications yet, so the site's licence check stays off and only the equipment half is proven.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/claudioed/warehouse-e2e/internal/equipjourney"
	"github.com/cucumber/godog"
	"github.com/segmentio/kafka-go"
)

var (
	equipmentBaseURL = envOrDefault("EQUIPMENT_BASE_URL", "http://localhost:8116")
	// The consumer group of fulfillment-execution's facility-layout consumer, exported by scripts/04-run-tests.sh
	// from env.sh (a per-run group, never a fixed one). Empty when the suite runs without it.
	layoutConsumerGroup = envOrDefault("FULFILLMENT_FACILITY_LAYOUT_CONSUMER_GROUP", "")
)

const (
	topicReplenishment = "warehouse.pick-face-replenishment.events"

	typeTaskLeaseReleased  = "com.warehouse.wes.fulfillment-execution.task.TaskLeaseReleased"
	typeTaskWaitingForNeed = "com.warehouse.wes.fulfillment-execution.task.TaskWaitingForEquipment"
	typeReplenishmentAsked = "com.warehouse.wms.pick-face-replenishment.replenishment.ReplenishmentRequested"

	// The reach truck type and its checklist are shared reference data of the equipment catalogue (not scoped to
	// a run): defining them again answers 409, which the setup tolerates after reading the definition back.
	reachTruckType     = "e2e-reach-truck"
	reachTruckChecklst = "e2e-reach-truck-prestart"
	// A powered truck must name the qualification of its operator; the name is opaque to equipment-management
	// and checked only when a site turns its licence check on, which no site does here.
	reachTruckLicence = "reach-truck-operator"
)

// reachTruckGrants is what the type grants: the access class its mast reaches, the unit it handles and its own
// equip: capability (every type grants exactly its own).
var reachTruckGrants = []string{"access:LIFT_HIGH", "equip:" + reachTruckType, "hu:pallet"}

// equipmentJourneyState is what one scenario remembers: the run-scoped ids it minted and the ids the services
// minted for them.
type equipmentJourneyState struct {
	requestOf map[string]string // label -> pick-face replenishment request id
	taskOf    map[string]string // label -> fulfillment-execution task id
	sessionOf map[string]string // unit label -> equipment-management session id
}

func (w *world) eq() *equipmentJourneyState {
	if w.eqj == nil {
		w.eqj = &equipmentJourneyState{requestOf: map[string]string{}, taskOf: map[string]string{}, sessionOf: map[string]string{}}
	}
	return w.eqj
}

func registerEquipmentJourneySteps(sc *godog.ScenarioContext, w *world) {
	sc.Step(`^equipment-management is healthy$`, w.equipmentManagementIsHealthy)

	// facility-layout
	sc.Step(`^pallet slot "([^"]*)" of type "([^"]*)" exists in facility-layout$`, w.ensurePalletSlot)
	sc.Step(`^aisle "([^"]*)" of zone "([^"]*)" is declared reached at level "([^"]*)" only with access class "([^"]*)" in facility-layout$`, w.declareLevelAccess)
	sc.Step(`^facility-layout resolves location "([^"]*)" to access class "([^"]*)"$`, w.locationResolvesToAccessClass)
	sc.Step(`^facility-layout resolves location "([^"]*)" to no access class$`, w.locationResolvesToNoAccessClass)
	sc.Step(`^fulfillment-execution has applied the layout facts of site "([^"]*)"$`, w.layoutFactsApplied)

	// equipment-management
	sc.Step(`^site "([^"]*)" requires a pre-use inspection before a sign-on in equipment-management$`, w.requirePreUseInspection)
	sc.Step(`^the reach truck type and its pre-use checklist exist in equipment-management$`, w.ensureReachTruckType)
	sc.Step(`^reach truck unit "([^"]*)" is registered at site "([^"]*)" in equipment-management$`, w.registerReachTruck)
	sc.Step(`^associate "([^"]*)" is refused a sign-on to unit "([^"]*)" at site "([^"]*)" with "([^"]*)" in equipment-management$`, w.signOnRefusedWith)
	sc.Step(`^associate "([^"]*)" records a passing pre-use inspection of unit "([^"]*)" at site "([^"]*)" in equipment-management$`, w.recordPassingInspection)
	sc.Step(`^associate "([^"]*)" signs on to unit "([^"]*)" at site "([^"]*)" from station "([^"]*)" in equipment-management$`, w.signOn)
	sc.Step(`^associate "([^"]*)" reports a defect on unit "([^"]*)" at site "([^"]*)" in equipment-management$`, w.reportDefect)
	sc.Step(`^site "([^"]*)" has no open equipment session in equipment-management$`, w.noOpenSession)

	// fulfillment-execution
	sc.Step(`^fulfillment-execution runs the equipment rule for station "([^"]*)"$`, w.equipmentRuleIsOn)
	sc.Step(`^a cart pick for order "([^"]*)" is pending in fulfillment-execution$`, w.cartPickPending)
	sc.Step(`^a pallet replenishment "([^"]*)" of (\d+) units from bin "([^"]*)" to bin "([^"]*)" of site "([^"]*)" is requested$`, w.requestReplenishment)
	sc.Step(`^work is released from process path "([^"]*)" until the unit of replenishment "([^"]*)" is released in wes-work-planning$`, w.releaseUntilReplenishment)
	sc.Step(`^fulfillment-execution eventually has a pending task for replenishment "([^"]*)" needing exactly "([^"]*)"$`, w.taskNeedsExactly)
	sc.Step(`^station "([^"]*)" is refused a "([^"]*)" claim with "([^"]*)" naming "([^"]*)" in fulfillment-execution$`, w.claimRefusedNaming)
	sc.Step(`^station "([^"]*)" holds exactly the equipment capabilities "([^"]*)" in fulfillment-execution$`, w.stationHoldsExactly)
	sc.Step(`^fulfillment-execution eventually shows station "([^"]*)" holding exactly the equipment capabilities "([^"]*)"$`, w.eventuallyStationHolds)
	sc.Step(`^station "([^"]*)" claims the "REPLENISH" task of replenishment "([^"]*)" in fulfillment-execution$`, w.claimReplenishment)
	sc.Step(`^fulfillment-execution eventually returns the task of replenishment "([^"]*)" to the pool$`, w.taskBackInThePool)
	sc.Step(`^fulfillment-execution published "TaskLeaseReleased" exactly once for the task of replenishment "([^"]*)" from station "([^"]*)"$`, w.leaseReleasedOnce)
	sc.Step(`^the equipment wait sweep of fulfillment-execution eventually reports the tasks of replenishments "([^"]*)" and "([^"]*)" as waiting for equipment$`, w.sweepEventuallyReports)
	sc.Step(`^another equipment wait sweep reports "TaskWaitingForEquipment" for the tasks of replenishments "([^"]*)" and "([^"]*)" exactly once each at site "([^"]*)"$`, w.sweepReportsOnce)
}

func (w *world) equipmentManagementIsHealthy() error {
	if err := w.doJSON(http.MethodGet, equipmentBaseURL+"/healthz", nil); err != nil {
		return fmt.Errorf("equipment-management not reachable: %w", err)
	}
	if w.last.status != http.StatusOK {
		return fmt.Errorf("equipment-management /healthz returned %d, body=%s", w.last.status, w.last.body)
	}
	return nil
}

// ---------------------------------------------------------------------
// facility-layout
// ---------------------------------------------------------------------

// ensurePalletSlot registers a slot that handles pallets, tolerating a duplicate like ensureLocationSlot.
func (w *world) ensurePalletSlot(code, locationType string) error {
	return w.expectOKOr409(w.doJSON(http.MethodPost, facilityBaseURL+"/locations", map[string]any{
		"locationCode": w.rs(code), "locationType": locationType, "handlingUnit": "PALLET",
	}))
}

// declareLevelAccess declares which access class reaches one level of an aisle. The call is a whole-profile
// replacement, so declaring the same profile again changes nothing and publishes nothing.
func (w *world) declareLevelAccess(aisleCode, zoneID, level, class string) error {
	err := w.doJSON(http.MethodPut,
		fmt.Sprintf("%s/zones/%s/aisles/%s/access-profile", facilityBaseURL, w.rs(zoneID), aisleCode),
		map[string]any{"levelAccess": map[string]string{level: class}})
	if err := w.expectOK2xx(err); err != nil {
		return err
	}
	levels, _ := w.last.json()["levelAccess"].(map[string]any)
	if levels[level] != class {
		return fmt.Errorf("aisle %s answered levelAccess %v, want %s at level %s (body: %s)", aisleCode, levels, class, level, w.last.body)
	}
	return nil
}

func (w *world) locationAccessClass(code string) (string, error) {
	if err := w.expectOK2xx(w.doJSON(http.MethodGet, fmt.Sprintf("%s/locations/%s/classification", facilityBaseURL, w.rs(code)), nil)); err != nil {
		return "", err
	}
	class, _ := w.last.json()["accessClass"].(string)
	return class, nil
}

func (w *world) locationResolvesToAccessClass(code, want string) error {
	got, err := w.locationAccessClass(code)
	if err != nil {
		return err
	}
	if got != want {
		return fmt.Errorf("location %s resolves to access class %q, want %q (body: %s)", w.rs(code), got, want, w.last.body)
	}
	return nil
}

func (w *world) locationResolvesToNoAccessClass(code string) error {
	got, err := w.locationAccessClass(code)
	if err != nil {
		return err
	}
	if got != "" {
		return fmt.Errorf("location %s resolves to access class %q, want none (body: %s)", w.rs(code), got, w.last.body)
	}
	return nil
}

// layoutFactsApplied waits until fulfillment-execution's facility-layout consumer has applied every message the
// site's layout produced: it reads the facts of the site off facility-layout's topic (the aisle profile and both
// slots must be there), then waits for the consumer group's committed offsets to pass them. A task created before
// the copy holds the profile is frozen without its need (a need is derived once, at creation), so the scenario
// must not release work earlier; there is no read of the copy, and the group's commit is the same lag check the
// service's own runbook asks for before the rule is turned on.
func (w *world) layoutFactsApplied(site string) error {
	site = w.rs(site)
	if layoutConsumerGroup == "" {
		return errors.New("FULFILLMENT_FACILITY_LAYOUT_CONSUMER_GROUP is not set: run the suite through scripts/04-run-tests.sh, which exports the per-run group of fulfillment-execution's facility-layout consumer")
	}
	return eventually(func() error {
		msgs, err := readWholeTopic(topicFacilityEvents)
		if err != nil {
			return err
		}
		var barrier equipjourney.Barrier
		var profiles, slots int
		for _, m := range msgs {
			if !strings.Contains(string(m.raw), site) {
				continue
			}
			barrier.Note(m.partition, m.offset)
			switch {
			case strings.HasSuffix(m.ev.Type, ".AisleAccessProfileDeclared"):
				profiles++
			case strings.HasSuffix(m.ev.Type, ".LocationSlotRegistered"):
				slots++
			}
		}
		if profiles < 1 || slots < 2 {
			return fmt.Errorf("%s carries %d access profile(s) and %d slot registration(s) of site %s so far, want at least 1 and 2", topicFacilityEvents, profiles, slots, site)
		}
		committed, err := committedOffsets(layoutConsumerGroup, topicFacilityEvents)
		if err != nil {
			return err
		}
		if ok, why := barrier.Reached(committed); !ok {
			return fmt.Errorf("fulfillment-execution's layout consumer (group %s) has not applied the layout of %s: %s", layoutConsumerGroup, site, why)
		}
		return nil
	})
}

// ---------------------------------------------------------------------
// equipment-management
// ---------------------------------------------------------------------

func (w *world) equipmentUnitURL(site, label string) (string, string) {
	code := label + "-" + equipjourney.ShortRun(w.rs("<run>"), 14)
	return code, fmt.Sprintf("%s/sites/%s/equipment-units/%s", equipmentBaseURL, w.rs(site), code)
}

// requirePreUseInspection turns the site's pre-use gate on (the licence check stays off: the licence feed
// is not built yet). It reads the policy first because a write names the version it read.
func (w *world) requirePreUseInspection(site string) error {
	url := fmt.Sprintf("%s/sites/%s/equipment-policy", equipmentBaseURL, w.rs(site))
	if err := w.expectOK2xx(w.doJSON(http.MethodGet, url, nil)); err != nil {
		return err
	}
	cur := w.last.json()
	version, _ := cur["version"].(float64)
	err := w.doJSON(http.MethodPut, url, map[string]any{
		"licence_check": false, "pre_use_gate": true,
		"inspection_validity_hours": 8, "session_max_hours": 12, "version": int64(version),
	})
	if err := w.expectOK2xx(err); err != nil {
		return err
	}
	if got := w.last.json(); got["pre_use_gate"] != true || got["licence_check"] != false {
		return fmt.Errorf("policy answered %s, want the pre-use gate on and the licence check off", w.last.body)
	}
	return nil
}

func (w *world) ensureReachTruckType() error {
	err := w.doJSON(http.MethodPut,
		fmt.Sprintf("%s/equipment-checklist-templates/%s/versions/1", equipmentBaseURL, reachTruckChecklst),
		map[string]any{"title": "Reach truck pre-use", "items": []map[string]any{
			{"item_code": "horn", "text": "The horn sounds", "required": true},
			{"item_code": "forks", "text": "The forks are straight", "required": true},
		}})
	if err != nil {
		return err
	}
	if w.last.status == http.StatusConflict && strings.HasSuffix(problemType(w), "/template-version-immutable") {
		// A published version never changes: a run that finds it published with other wording (a site edits
		// the text of its own checklist) still has the two items the answers below name.
		if err := w.expectOK2xx(w.doJSON(http.MethodGet,
			fmt.Sprintf("%s/equipment-checklist-templates/%s/versions/1", equipmentBaseURL, reachTruckChecklst), nil)); err != nil {
			return fmt.Errorf("read the published checklist: %w", err)
		}
		have := map[string]bool{}
		items, _ := w.last.json()["items"].([]any)
		for _, it := range items {
			if m, ok := it.(map[string]any); ok {
				code, _ := m["item_code"].(string)
				have[code] = true
			}
		}
		if !have["horn"] || !have["forks"] {
			return fmt.Errorf("checklist %s version 1 is published without the horn and forks items: %s", reachTruckChecklst, w.last.body)
		}
	} else if err := w.expectOK2xx(nil); err != nil {
		return fmt.Errorf("publish the checklist: %w", err)
	}
	err = w.doJSON(http.MethodPost, equipmentBaseURL+"/equipment-types", map[string]any{
		"code": reachTruckType, "name": "Reach truck", "class": "POWERED_TRUCK",
		"capabilities":           reachTruckGrants,
		"licence_qualification":  reachTruckLicence,
		"requires_pre_use_check": true, "checklist_template_id": reachTruckChecklst, "checklist_template_version": 1,
	})
	if err != nil {
		return err
	}
	if w.last.status == http.StatusConflict {
		// Defined by an earlier run: it must still be the type this journey needs.
		if err := w.expectOK2xx(w.doJSON(http.MethodGet, equipmentBaseURL+"/equipment-types/"+reachTruckType, nil)); err != nil {
			return err
		}
	} else if err := w.expectOK2xx(nil); err != nil {
		return fmt.Errorf("define the type: %w", err)
	}
	got := w.last.json()
	if !equipjourney.SameSet(stringList(got["capabilities"]), reachTruckGrants) || got["requires_pre_use_check"] != true {
		return fmt.Errorf("type %s exists with another definition than this journey needs: %s", reachTruckType, w.last.body)
	}
	return nil
}

func (w *world) registerReachTruck(label, site string) error {
	code, _ := w.equipmentUnitURL(site, label)
	if err := w.expectOKOr409(w.doJSON(http.MethodPost, fmt.Sprintf("%s/sites/%s/equipment-units", equipmentBaseURL, w.rs(site)),
		map[string]any{"unit_code": code, "type_code": reachTruckType})); err != nil {
		return err
	}
	_, url := w.equipmentUnitURL(site, label)
	if err := w.expectOK2xx(w.doJSON(http.MethodGet, url, nil)); err != nil {
		return err
	}
	if got := w.last.json(); got["type_code"] != reachTruckType {
		return fmt.Errorf("unit %s is a %v, want a %s (body: %s)", code, got["type_code"], reachTruckType, w.last.body)
	}
	return nil
}

func (w *world) signOnRefusedWith(associate, label, site, slug string) error {
	_, url := w.equipmentUnitURL(site, label)
	if err := w.doJSON(http.MethodPost, url+"/sessions", map[string]any{"associate_id": w.rs(associate)}); err != nil {
		return err
	}
	return problemIs(w, http.StatusConflict, slug)
}

func (w *world) recordPassingInspection(associate, label, site string) error {
	_, url := w.equipmentUnitURL(site, label)
	err := w.doJSON(http.MethodPost, url+"/inspections", map[string]any{
		"associate_id": w.rs(associate), "template_version": 1,
		"answers": map[string]string{"horn": "OK", "forks": "OK"},
	})
	if err := w.expectOK2xx(err); err != nil {
		return err
	}
	got := w.last.json()
	if got["result"] != "PASS" || got["unit_status"] != "AVAILABLE" {
		return fmt.Errorf("inspection answered result=%v unit_status=%v, want PASS and AVAILABLE (body: %s)", got["result"], got["unit_status"], w.last.body)
	}
	return nil
}

func (w *world) signOn(associate, label, site, station string) error {
	_, url := w.equipmentUnitURL(site, label)
	err := w.doJSON(http.MethodPost, url+"/sessions", map[string]any{
		"associate_id": w.rs(associate), "station_id": w.rs(station),
	})
	if err := w.expectOK2xx(err); err != nil {
		return err
	}
	got := w.last.json()
	if !equipjourney.SameSet(stringList(got["capabilities"]), reachTruckGrants) || got["status"] != "ACTIVE" {
		return fmt.Errorf("sign-on answered capabilities=%v status=%v, want %v and ACTIVE (body: %s)", got["capabilities"], got["status"], reachTruckGrants, w.last.body)
	}
	id, _ := got["session_id"].(string)
	w.eq().sessionOf[label] = id
	return nil
}

func (w *world) reportDefect(associate, label, site string) error {
	_, url := w.equipmentUnitURL(site, label)
	if err := w.expectOK2xx(w.doJSON(http.MethodPost, url+"/defect-reports", nil)); err != nil {
		return err
	}
	got := w.last.json()
	if got["status"] != "OUT_OF_SERVICE" {
		return fmt.Errorf("defect report left unit %s %v, want OUT_OF_SERVICE (body: %s)", label, got["status"], w.last.body)
	}
	return nil
}

// noOpenSession reads the site's sessions and requires that none is active: the sweep reports a task as waiting
// only when no usable session at the task's site could serve it, so this is the precondition of that step.
func (w *world) noOpenSession(site string) error {
	items, err := w.getItems(fmt.Sprintf("%s/sites/%s/equipment-sessions?status=ACTIVE", equipmentBaseURL, w.rs(site)))
	if err != nil {
		return err
	}
	if len(items) != 0 {
		return fmt.Errorf("site %s still has %d active equipment session(s): %v", w.rs(site), len(items), items)
	}
	return nil
}

// ---------------------------------------------------------------------
// fulfillment-execution
// ---------------------------------------------------------------------

// equipmentRuleIsOn proves the rule under test is the one running: with the policy off the station read answers
// empty lists and nothing below would mean anything.
func (w *world) equipmentRuleIsOn(station string) error {
	if err := w.expectOK2xx(w.doJSON(http.MethodGet, fmt.Sprintf("%s/stations/%s/equipment", fulfillmentBaseURL, w.rs(station)), nil)); err != nil {
		return err
	}
	if got := w.last.json(); got["policy"] != "on" {
		return fmt.Errorf("fulfillment-execution runs EQUIPMENT_REQUIREMENTS=%v, want on: start the fleet with FULFILLMENT_EQUIPMENT_REQUIREMENTS=on (the default of env.sh)", got["policy"])
	}
	return nil
}

func (w *world) cartPickPending(orderRef string) error {
	err := w.doJSON(http.MethodPost, fulfillmentBaseURL+"/tasks", map[string]any{
		"type": "PICK", "cpt": time.Now().UTC().Add(2 * time.Hour).Format(time.RFC3339),
		"orderRef": w.rs(orderRef), "requiredCapabilities": []string{"pick"},
	})
	if err := w.expectOK2xx(err); err != nil {
		return err
	}
	if got := stringList(w.last.json()["requiredCapabilities"]); !equipjourney.SameSet(got, []string{"pick"}) {
		return fmt.Errorf("the cart pick needs %v, want only pick (body: %s)", got, w.last.body)
	}
	return nil
}

func (w *world) requestReplenishment(label string, qty int, fromBin, toBin, site string) error {
	st := w.eq()
	request := "repl-" + strings.ToLower(label) + "-" + w.rs("<run>")
	st.requestOf[label] = request
	now := time.Now().UTC()
	return publishInjectedCloudEvent(topicReplenishment, "/warehouse/pick-face-replenishment", typeReplenishmentAsked,
		"urn:warehouse:pick-face-replenishment:events:ReplenishmentRequested:v1", request, now, map[string]any{
			"request_id": request, "site_id": w.rs(site), "sku": w.rs("SKU-EQ-<run>"),
			"forward_bin": w.rs(toBin), "source_bin": w.rs(fromBin), "quantity": qty,
			"priority": "NORMAL", "requested_at": now.Format(time.RFC3339),
		})
}

func (w *world) requestOfLabel(label string) (string, error) {
	request, ok := w.eq().requestOf[label]
	if !ok {
		return "", fmt.Errorf("replenishment %q was not requested in this scenario", label)
	}
	return request, nil
}

// releaseUntilReplenishment releases work from the path until THIS scenario's unit is released: the release is
// pull-dispatched (earliest CPT first), so an older leftover of the same path may come out first.
func (w *world) releaseUntilReplenishment(pathID, label string) error {
	request, err := w.requestOfLabel(label)
	if err != nil {
		return err
	}
	want := "replenish-" + request
	return eventually(func() error {
		if err := w.releaseWorkFor(pathID); err != nil {
			return err
		}
		if got, _ := w.last.json()["id"].(string); got != want {
			return fmt.Errorf("released work unit %q, still waiting for %q", got, want)
		}
		return nil
	})
}

// taskOfReplenishment reads the task fulfillment-execution created for a replenishment. Its orderRef is the
// work unit id, replenish-<request id>.
func (w *world) taskOfReplenishment(label string) (map[string]any, error) {
	request, err := w.requestOfLabel(label)
	if err != nil {
		return nil, err
	}
	items, err := w.getItems(fmt.Sprintf("%s/tasks?orderRef=replenish-%s", fulfillmentBaseURL, request))
	if err != nil {
		return nil, err
	}
	if len(items) != 1 {
		return nil, fmt.Errorf("replenishment %s has %d task(s), want 1", request, len(items))
	}
	return items[0], nil
}

func (w *world) taskNeedsExactly(label, want string) error {
	return eventually(func() error {
		task, err := w.taskOfReplenishment(label)
		if err != nil {
			return err
		}
		if task["status"] != "PENDING" {
			return fmt.Errorf("task of replenishment %s is %v, want PENDING", label, task["status"])
		}
		if got := stringList(task["requiredCapabilities"]); !equipjourney.SameSet(got, strings.Split(want, ",")) {
			return fmt.Errorf("task of replenishment %s needs %v, want exactly %s", label, got, want)
		}
		id, _ := task["id"].(string)
		w.eq().taskOf[label] = id
		return nil
	})
}

// claimRefusedNaming makes ONE claim and requires the equipment refusal, naming what the station lacks.
func (w *world) claimRefusedNaming(station, taskType, slug, names string) error {
	err := w.doJSON(http.MethodPost, fmt.Sprintf("%s/stations/%s/task-claims", fulfillmentBaseURL, w.rs(station)),
		map[string]any{"taskType": taskType})
	if err != nil {
		return err
	}
	if err := problemIs(w, http.StatusConflict, slug); err != nil {
		return err
	}
	detail, _ := w.last.json()["detail"].(string)
	for _, name := range strings.Split(names, ",") {
		if !strings.Contains(detail, name) {
			return fmt.Errorf("the refusal detail %q does not name %s", detail, name)
		}
	}
	return nil
}

func (w *world) stationEffective(station string) ([]string, error) {
	if err := w.expectOK2xx(w.doJSON(http.MethodGet, fmt.Sprintf("%s/stations/%s/equipment", fulfillmentBaseURL, w.rs(station)), nil)); err != nil {
		return nil, err
	}
	return stringList(w.last.json()["effective"]), nil
}

func wantedCapabilities(list string) []string {
	if strings.TrimSpace(list) == "" || list == "none" {
		return nil
	}
	return strings.Split(list, ",")
}

func (w *world) stationHoldsExactly(station, want string) error {
	got, err := w.stationEffective(station)
	if err != nil {
		return err
	}
	if !equipjourney.SameSet(got, wantedCapabilities(want)) {
		return fmt.Errorf("station %s holds %v, want exactly %s (body: %s)", w.rs(station), got, want, w.last.body)
	}
	return nil
}

// eventuallyStationHolds waits by READING the station's equipment, never by retrying a claim: the sign-on and the
// unit's leaving service reach fulfillment-execution as Kafka events, and its read model changes when they apply.
func (w *world) eventuallyStationHolds(station, want string) error {
	return eventually(func() error { return w.stationHoldsExactly(station, want) })
}

// claimReplenishment claims until it gets this scenario's own replenishment: the claim is pull-dispatched, so an
// older leftover pallet task comes out first and is left leased (its lease expires on its own).
func (w *world) claimReplenishment(station, label string) error {
	request, err := w.requestOfLabel(label)
	if err != nil {
		return err
	}
	want := "replenish-" + request
	return eventually(func() error {
		err := w.doJSON(http.MethodPost, fmt.Sprintf("%s/stations/%s/task-claims", fulfillmentBaseURL, w.rs(station)),
			map[string]any{"taskType": "REPLENISH"})
		if err := w.expectOK2xx(err); err != nil {
			return err
		}
		got := w.last.json()
		if got["orderRef"] != want {
			return fmt.Errorf("claimed another run's task %v, still waiting for %q", got["orderRef"], want)
		}
		if got["leaseStationId"] != w.rs(station) {
			return fmt.Errorf("claimed task is leased to %v, want station %s", got["leaseStationId"], w.rs(station))
		}
		return nil
	})
}

// taskBackInThePool waits for the release the unit's leaving service triggers: the task is Pending again and no
// station holds a lease on it.
func (w *world) taskBackInThePool(label string) error {
	return eventually(func() error {
		task, err := w.taskOfReplenishment(label)
		if err != nil {
			return err
		}
		if task["status"] != "PENDING" || task["leaseStationId"] != nil {
			return fmt.Errorf("task of replenishment %s is %v leased to %v, want PENDING and unleased", label, task["status"], task["leaseStationId"])
		}
		return nil
	})
}

// onceOnTopic waits for a CloudEvent of this type about this task to appear, then holds it to exactly one over
// the suite's absence window: a duplicate leaves the outbox right behind the first.
func (w *world) onceOnTopic(topic, eventType, taskID string) (equipjourney.Event, error) {
	var first equipjourney.Event
	err := eventually(func() error {
		events, err := tapEvents(topic)
		if err != nil {
			return err
		}
		got := equipjourney.Count(events, eventType, taskID)
		if len(got) == 0 {
			return fmt.Errorf("no %s for task %s on %s yet", eventType, taskID, topic)
		}
		first = got[0]
		return nil
	})
	if err != nil {
		return first, err
	}
	deadline := time.Now().Add(kafkaAbsenceWindow)
	for {
		events, err := tapEvents(topic)
		if err != nil {
			return first, err
		}
		if n := len(equipjourney.Count(events, eventType, taskID)); n != 1 {
			return first, fmt.Errorf("%s was published %d times for task %s on %s, want exactly once", eventType, n, taskID, topic)
		}
		if time.Now().After(deadline) {
			return first, nil
		}
		time.Sleep(time.Second)
	}
}

func (w *world) leaseReleasedOnce(label, station string) error {
	taskID, ok := w.eq().taskOf[label]
	if !ok {
		return fmt.Errorf("no task of replenishment %q was read in this scenario", label)
	}
	ev, err := w.onceOnTopic(topicFulfillmentEvents, typeTaskLeaseReleased, taskID)
	if err != nil {
		return err
	}
	if ev.Data["station_id"] != w.rs(station) || ev.Data["task_type"] != "REPLENISH" {
		return fmt.Errorf("TaskLeaseReleased says station %v task type %v, want %s and REPLENISH", ev.Data["station_id"], ev.Data["task_type"], w.rs(station))
	}
	// Ending the session and taking the unit out of service are one command of equipment-management; the
	// release follows whichever of its two facts fulfillment-execution applies first.
	if r := ev.Data["reason"]; r != "EQUIPMENT_SIGNED_OFF" && r != "EQUIPMENT_UNAVAILABLE" {
		return fmt.Errorf("TaskLeaseReleased reason = %v, want EQUIPMENT_SIGNED_OFF or EQUIPMENT_UNAVAILABLE", r)
	}
	return nil
}

// sweep runs one equipment wait sweep and returns how many tasks it reported. The count is the whole fleet's, so
// scenarios judge their own tasks on the topic and use this only as proof the route answered its contract.
func (w *world) sweep() (int, error) {
	if err := w.expectOK2xx(w.doJSON(http.MethodPost, fulfillmentBaseURL+"/equipment-wait-sweeps", nil)); err != nil {
		return 0, err
	}
	n, ok := w.last.json()["reported"].(float64)
	if !ok {
		return 0, fmt.Errorf("sweep answered %s, want {\"reported\": <count>}", w.last.body)
	}
	return int(n), nil
}

func (w *world) taskIDs(labels ...string) ([]string, error) {
	var ids []string
	for _, label := range labels {
		id, ok := w.eq().taskOf[label]
		if !ok {
			return nil, fmt.Errorf("no task of replenishment %q was read in this scenario", label)
		}
		ids = append(ids, id)
	}
	return ids, nil
}

// sweepEventuallyReports sweeps until every named task was reported. A task is reported once the sweep has seen
// it uncovered for EQUIPMENT_WAIT_GRACE (1s here), so the first passes may report nothing.
func (w *world) sweepEventuallyReports(first, second string) error {
	ids, err := w.taskIDs(first, second)
	if err != nil {
		return err
	}
	return eventually(func() error {
		if _, err := w.sweep(); err != nil {
			return err
		}
		events, err := tapEvents(topicFulfillmentEvents)
		if err != nil {
			return err
		}
		for _, id := range ids {
			if len(equipjourney.Count(events, typeTaskWaitingForNeed, id)) == 0 {
				return fmt.Errorf("no TaskWaitingForEquipment for task %s yet", id)
			}
		}
		return nil
	})
}

// sweepReportsOnce sweeps once more and holds each task to exactly one report: a task that stays Pending is
// reported once per wait episode, however often the sweep runs.
func (w *world) sweepReportsOnce(first, second, site string) error {
	ids, err := w.taskIDs(first, second)
	if err != nil {
		return err
	}
	if _, err := w.sweep(); err != nil {
		return err
	}
	for _, id := range ids {
		ev, err := w.onceOnTopic(topicFulfillmentEvents, typeTaskWaitingForNeed, id)
		if err != nil {
			return err
		}
		if ev.Data["site_id"] != w.rs(site) || ev.Data["task_type"] != "REPLENISH" {
			return fmt.Errorf("TaskWaitingForEquipment says site %v task type %v, want %s and REPLENISH", ev.Data["site_id"], ev.Data["task_type"], w.rs(site))
		}
		if got := stringList(ev.Data["missing_capabilities"]); !equipjourney.SameSet(got, []string{"access:LIFT_HIGH", "hu:pallet"}) {
			return fmt.Errorf("TaskWaitingForEquipment names %v as missing, want access:LIFT_HIGH and hu:pallet", got)
		}
	}
	return nil
}

// ---------------------------------------------------------------------
// Kafka reads
// ---------------------------------------------------------------------

type tappedMessage struct {
	partition int
	offset    int64
	raw       []byte
	ev        equipjourney.Event
}

// tapEvents reads a whole topic and returns its CloudEvents in order per partition.
func tapEvents(topic string) ([]equipjourney.Event, error) {
	msgs, err := readWholeTopic(topic)
	if err != nil {
		return nil, err
	}
	out := make([]equipjourney.Event, 0, len(msgs))
	for _, m := range msgs {
		out = append(out, m.ev)
	}
	return out, nil
}

// readWholeTopic reads every partition of topic from its first offset up to the offset it ends at when the call
// starts. It uses one plain reader per partition, no consumer group: nothing is committed and nobody's
// offsets are touched, and there is no rebalance to wait for.
func readWholeTopic(topic string) ([]tappedMessage, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	broker := kafkaBrokerList()[0]
	conn, err := kafka.DialContext(ctx, "tcp", broker)
	if err != nil {
		return nil, fmt.Errorf("dial kafka %s: %w", broker, err)
	}
	parts, err := conn.ReadPartitions(topic)
	_ = conn.Close()
	if err != nil {
		return nil, fmt.Errorf("read partitions of %s: %w", topic, err)
	}
	var out []tappedMessage
	for _, p := range parts {
		lc, err := kafka.DialLeader(ctx, "tcp", broker, topic, p.ID)
		if err != nil {
			return nil, fmt.Errorf("dial leader of %s/%d: %w", topic, p.ID, err)
		}
		first, last, err := lc.ReadOffsets()
		_ = lc.Close()
		if err != nil {
			return nil, fmt.Errorf("read offsets of %s/%d: %w", topic, p.ID, err)
		}
		if last <= first {
			continue
		}
		r := kafka.NewReader(kafka.ReaderConfig{
			Brokers: kafkaBrokerList(), Topic: topic, Partition: p.ID,
			MinBytes: 1, MaxBytes: 10 << 20, MaxWait: 250 * time.Millisecond,
		})
		if err := r.SetOffset(first); err != nil {
			_ = r.Close()
			return nil, err
		}
		for {
			msg, err := r.ReadMessage(ctx)
			if err != nil {
				_ = r.Close()
				return nil, fmt.Errorf("read %s/%d: %w", topic, p.ID, err)
			}
			var m struct {
				Type    string          `json:"type"`
				Subject string          `json:"subject"`
				Data    json.RawMessage `json:"data"`
			}
			if json.Unmarshal(msg.Value, &m) == nil && m.Type != "" {
				var data map[string]any
				_ = json.Unmarshal(m.Data, &data)
				out = append(out, tappedMessage{partition: p.ID, offset: msg.Offset, raw: msg.Value,
					ev: equipjourney.Event{Type: m.Type, Subject: m.Subject, Data: data}})
			}
			if msg.Offset >= last-1 {
				break
			}
		}
		_ = r.Close()
	}
	return out, nil
}

// committedOffsets returns the next offset a consumer group will read, per partition of topic (-1: it never
// committed there).
func committedOffsets(group, topic string) (map[int]int64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	conn, err := kafka.DialContext(ctx, "tcp", kafkaBrokerList()[0])
	if err != nil {
		return nil, err
	}
	parts, err := conn.ReadPartitions(topic)
	_ = conn.Close()
	if err != nil {
		return nil, fmt.Errorf("read partitions of %s: %w", topic, err)
	}
	ids := make([]int, 0, len(parts))
	for _, p := range parts {
		ids = append(ids, p.ID)
	}
	client := &kafka.Client{Addr: kafka.TCP(kafkaBrokerList()...), Timeout: 10 * time.Second}
	resp, err := client.OffsetFetch(ctx, &kafka.OffsetFetchRequest{GroupID: group, Topics: map[string][]int{topic: ids}})
	if err != nil {
		return nil, fmt.Errorf("fetch offsets of group %s: %w", group, err)
	}
	out := map[int]int64{}
	for _, p := range resp.Topics[topic] {
		if p.Error != nil {
			return nil, fmt.Errorf("offset of group %s on %s/%d: %w", group, topic, p.Partition, p.Error)
		}
		out[p.Partition] = p.CommittedOffset
	}
	return out, nil
}

// stringList reads a JSON array of strings out of a decoded body.
func stringList(v any) []string {
	items, _ := v.([]any)
	out := make([]string, 0, len(items))
	for _, it := range items {
		if s, ok := it.(string); ok {
			out = append(out, s)
		}
	}
	return out
}
