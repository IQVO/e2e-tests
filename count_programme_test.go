// Steps of features/count_programme.feature (EP-15): short pick, count task,
// COUNT work, counted on the fulfillment-execution task, booked in
// inventory-storage.
package main

import (
	"fmt"
	"net/http"
	"net/url"

	"github.com/cucumber/godog"
)

const (
	countInventoryTopic   = "warehouse.inventory.events"
	countFulfillmentTopic = "warehouse.fulfillment.events"
	countEventPrefix      = "com.warehouse.wms.inventory-storage."
	countTaskEventPrefix  = "com.warehouse.wes.fulfillment-execution.task."
)

// countState correlates one count scenario.
type countState struct {
	pickTaskID  string
	countTaskID string
}

func registerCountSteps(sc *godog.ScenarioContext, w *world) {
	sc.Step(`^the count programme's services are healthy$`, w.countServicesAreHealthy)
	sc.Step(`^site "([^"]*)" raises a recount when an observation differs$`, w.declareObservationRecount)
	sc.Step(`^station "([^"]*)" claims the pick task of the order's line (\d+)$`, w.claimPickTaskOfOrderLine)
	sc.Step(`^station "([^"]*)" reports it picked (\d+) of SKU "([^"]*)" from bin "([^"]*)"$`, w.reportPickShortage)
	sc.Step(`^the pick task is SHORTED and PickShortReported names bin "([^"]*)" and SKU "([^"]*)"$`, w.pickTaskIsShorted)
	sc.Step(`^wes-work-planning eventually reports the work unit of the order's line (\d+) as Shorted$`, w.orderLineWorkUnitShorted)
	sc.Step(`^observing (\d+) eaches in bin "([^"]*)" reports no exception$`, w.observationMatches)
	sc.Step(`^observing (\d+) eaches in bin "([^"]*)" raises a count task$`, w.observationRaisesCountTask)
	sc.Step(`^CountTaskRaised names the count task, its bin and reason OBSERVATION and no expected quantity$`, w.countTaskRaisedPublished)
	sc.Step(`^wes-work-planning eventually releases the count task on the COUNT path$`, w.releaseCountWork)
	sc.Step(`^station "([^"]*)" eventually claims the COUNT task for that count task, blind$`, w.claimCountTask)
	sc.Step(`^station "([^"]*)" counts (\d+) eaches in bin "([^"]*)"$`, w.completeCountTask)
	sc.Step(`^TaskCompleted carries the count task and a counted quantity of (\d+)$`, w.countTaskCompletionPublished)
	sc.Step(`^the count task is eventually COMPLETED with outcome ([A-Z_]+)$`, w.countTaskCompletedWith)
	sc.Step(`^exactly (\d+) each of SKU "([^"]*)" is unlocated$`, w.unlocatedExactly)
	sc.Step(`^wes-work-planning eventually reports the count work unit as completed$`, w.countWorkUnitCompleted)
}

func (w *world) countServicesAreHealthy() error {
	for name, base := range map[string]string{
		"process-path-management": processPathBaseURL,
		"inventory-storage":       inventoryBaseURL,
		"wes-work-planning":       wesBaseURL,
		"fulfillment-execution":   fulfillmentBaseURL,
		"order-management":        orderBaseURL,
	} {
		if err := w.expectOK2xx(w.doJSON(http.MethodGet, base+"/healthz", nil)); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
	}
	return nil
}

// declareObservationRecount sets the run-scoped site's policy. inventory-storage
// answers 409 count-shortfall-mode-unit unless COUNT_SHORTFALL_MODE=exact.
func (w *world) declareObservationRecount(site string) error {
	return w.expectOK2xx(w.doJSON(http.MethodPut, inventoryBaseURL+"/count-policies/"+url.PathEscape(w.rs(site)),
		map[string]any{"observationRecount": true}))
}

// claimPickTaskOfOrderLine claims until the shared PICK queue hands out this
// order line's task (PULL dispatch, see claimNextTask).
func (w *world) claimPickTaskOfOrderLine(station string, lineNo int) error {
	unit, err := w.deriveOrderLineWorkUnitID(lineNo)
	if err != nil {
		return err
	}
	if err := w.claimNextTaskForOrder(station, "PICK", unit); err != nil {
		return err
	}
	w.count.pickTaskID, _ = w.last.json()["id"].(string)
	if w.count.pickTaskID == "" {
		return fmt.Errorf("claimed task has no id: %s", w.last.body)
	}
	return nil
}

func (w *world) reportPickShortage(station string, picked int, sku, bin string) error {
	if err := w.doJSON(http.MethodPost, fulfillmentBaseURL+"/tasks/"+w.count.pickTaskID+"/pick-shortages", map[string]any{
		"stationId": w.rs(station), "reason": "INSUFFICIENT", "pickedQuantity": picked,
		"binId": w.rs(bin), "sku": w.rs(sku),
	}); err != nil {
		return err
	}
	if w.last.status != http.StatusNoContent {
		return fmt.Errorf("pick shortage: status %d, want 204 (body: %s)", w.last.status, w.last.body)
	}
	return nil
}

func (w *world) pickTaskIsShorted(bin, sku string) error {
	unit, err := w.deriveOrderLineWorkUnitID(1)
	if err != nil {
		return err
	}
	tasks, err := w.getItems(fulfillmentBaseURL + "/tasks?orderRef=" + unit)
	if err != nil {
		return err
	}
	if len(tasks) != 1 || tasks[0]["id"] != w.count.pickTaskID || tasks[0]["status"] != "SHORTED" {
		return fmt.Errorf("tasks of %s = %v, want only %s in SHORTED", unit, tasks, w.count.pickTaskID)
	}
	data, err := expectKafkaEvent(countFulfillmentTopic, countTaskEventPrefix+"PickShortReported",
		func(d map[string]any) bool { return d["task_id"] == w.count.pickTaskID }, "task "+w.count.pickTaskID)
	if err != nil {
		return err
	}
	picked, _ := intOf(data["picked_quantity"])
	if data["bin"] != w.rs(bin) || data["sku"] != w.rs(sku) || picked != 2 {
		return fmt.Errorf("PickShortReported data = %v, want bin %s, sku %s, picked 2", data, w.rs(bin), w.rs(sku))
	}
	return nil
}

func (w *world) workUnitReaches(id, state string) error {
	return eventually(func() error {
		if err := w.expectOK2xx(w.doJSON(http.MethodGet, wesBaseURL+"/work-units/"+url.PathEscape(id), nil)); err != nil {
			return err
		}
		if got := w.last.json()["state"]; got != state {
			return fmt.Errorf("work unit %s state = %v, want %s", id, got, state)
		}
		return nil
	})
}

func (w *world) orderLineWorkUnitShorted(lineNo int) error {
	unit, err := w.deriveOrderLineWorkUnitID(lineNo)
	if err != nil {
		return err
	}
	return w.workUnitReaches(unit, "Shorted")
}

func (w *world) observe(bin string, quantity int) ([]any, error) {
	if err := w.expectOK2xx(w.doJSON(http.MethodPost, inventoryBaseURL+"/count-observations", map[string]any{
		"observations": []map[string]any{{"binId": w.rs(bin), "observedQuantity": quantity}},
	})); err != nil {
		return nil, err
	}
	exceptions, ok := w.last.json()["exceptions"].([]any)
	if !ok {
		return nil, fmt.Errorf("observation reply has no exceptions list: %s", w.last.body)
	}
	return exceptions, nil
}

func (w *world) observationMatches(quantity int, bin string) error {
	exceptions, err := w.observe(bin, quantity)
	if err != nil {
		return err
	}
	if len(exceptions) != 0 {
		return fmt.Errorf("a matching observation reported %s", w.last.body)
	}
	return nil
}

func (w *world) observationRaisesCountTask(quantity int, bin string) error {
	exceptions, err := w.observe(bin, quantity)
	if err != nil {
		return err
	}
	if len(exceptions) != 1 {
		return fmt.Errorf("exceptions = %s, want exactly one", w.last.body)
	}
	e, _ := exceptions[0].(map[string]any)
	w.count.countTaskID, _ = e["countTaskId"].(string)
	if e["binId"] != w.rs(bin) || w.count.countTaskID == "" {
		return fmt.Errorf("exception = %s, want bin %s with a countTaskId", w.last.body, w.rs(bin))
	}
	return nil
}

func (w *world) countTaskRaisedPublished() error {
	data, err := expectKafkaEvent(countInventoryTopic, countEventPrefix+"count.CountTaskRaised",
		func(d map[string]any) bool { return d["count_task_id"] == w.count.countTaskID }, "count task "+w.count.countTaskID)
	if err != nil {
		return err
	}
	if data["reason"] != "OBSERVATION" || data["bin"] == "" {
		return fmt.Errorf("CountTaskRaised data = %v, want a bin and reason OBSERVATION", data)
	}
	// The contract's whole key set: anything else could carry the expected
	// quantity and the count would not be blind.
	allowed := map[string]bool{"count_task_id": true, "site_code": true, "bin": true, "sku": true, "reason": true, "due_at": true, "blind": true}
	for k := range data {
		if !allowed[k] {
			return fmt.Errorf("CountTaskRaised carries unexpected field %q: %v", k, data)
		}
	}
	return nil
}

// releaseCountWork releases from the shared COUNT pool until it hands out this
// scenario's own unit; leftovers of earlier runs released on the way are harmless.
func (w *world) releaseCountWork() error {
	want := "count-" + w.count.countTaskID
	return eventually(func() error {
		if err := w.expectOK2xx(w.doJSON(http.MethodPost, wesBaseURL+"/paths/COUNT/work-releases", nil)); err != nil {
			return err
		}
		if got := w.last.json()["id"]; got != want {
			return fmt.Errorf("released %v, still waiting for %s", got, want)
		}
		return nil
	})
}

func (w *world) claimCountTask(station string) error {
	return eventually(func() error {
		if err := w.expectOK2xx(w.doJSON(http.MethodPost, fulfillmentBaseURL+"/stations/"+w.rs(station)+"/task-claims",
			map[string]any{"taskType": "COUNT"})); err != nil {
			return err
		}
		task := w.last.json()
		count, _ := task["count"].(map[string]any)
		if count["countTaskId"] != w.count.countTaskID {
			return fmt.Errorf("claimed another count task %s, still waiting for %s", w.last.body, w.count.countTaskID)
		}
		for k := range count {
			if k != "countTaskId" && k != "bin" && k != "sku" && k != "reason" {
				return fmt.Errorf("the COUNT task is not blind, it carries %q: %s", k, w.last.body)
			}
		}
		w.claimedTaskID, _ = task["id"].(string)
		return nil
	})
}

func (w *world) completeCountTask(station string, counted int, bin string) error {
	if err := w.doJSON(http.MethodPost, fulfillmentBaseURL+"/tasks/"+w.claimedTaskID+"/completions", map[string]any{
		"stationId": w.rs(station), "countedQuantity": counted, "fromBin": w.rs(bin),
	}); err != nil {
		return err
	}
	if w.last.status != http.StatusNoContent {
		return fmt.Errorf("count completion: status %d, want 204 (body: %s)", w.last.status, w.last.body)
	}
	return nil
}

func (w *world) countTaskCompletionPublished(counted int) error {
	data, err := expectKafkaEvent(countFulfillmentTopic, countTaskEventPrefix+"TaskCompleted",
		func(d map[string]any) bool { return d["count_ref"] == w.count.countTaskID }, "count_ref "+w.count.countTaskID)
	if err != nil {
		return err
	}
	if got, ok := intOf(data["counted_quantity"]); !ok || got != counted {
		return fmt.Errorf("TaskCompleted data = %v, want counted_quantity %d", data, counted)
	}
	return nil
}

func (w *world) countTaskCompletedWith(outcome string) error {
	if err := eventually(func() error {
		if err := w.expectOK2xx(w.doJSON(http.MethodGet, inventoryBaseURL+"/count-tasks/"+w.count.countTaskID, nil)); err != nil {
			return err
		}
		if got := w.last.json(); got["state"] != "COMPLETED" || got["outcome"] != outcome {
			return fmt.Errorf("count task = %s, want COMPLETED %s", w.last.body, outcome)
		}
		return nil
	}); err != nil {
		return err
	}
	_, err := expectKafkaEvent(countInventoryTopic, countEventPrefix+"count.CountTaskCompleted",
		func(d map[string]any) bool {
			return d["count_task_id"] == w.count.countTaskID && d["outcome"] == outcome
		},
		"count task "+w.count.countTaskID+" "+outcome)
	return err
}

func (w *world) unlocatedExactly(quantity int, sku string) error {
	sku = w.rs(sku)
	data, err := expectKafkaEvent(countInventoryTopic, countEventPrefix+"stock.ItemUnlocated",
		func(d map[string]any) bool { return d["sku"] == sku }, "sku "+sku)
	if err != nil {
		return err
	}
	if got, _ := intOf(data["quantity"]); got != quantity {
		return fmt.Errorf("ItemUnlocated data = %v, want quantity %d", data, quantity)
	}
	return nil
}

func (w *world) countWorkUnitCompleted() error {
	return w.workUnitReaches("count-"+w.count.countTaskID, "Completed")
}
