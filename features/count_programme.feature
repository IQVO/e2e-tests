Feature: Count programme, from a short pick to a booked floor count (EP-15)
  A picker reports that a bin held less than the order line needs. The bin's
  content is then reported as an observation, which raises a count task in
  inventory-storage. wes-work-planning releases it on the COUNT process path,
  fulfillment-execution turns the release into a blind COUNT task, and the
  TaskCompleted it publishes is booked by inventory-storage as the bin's count.

  The short pick itself raises no count task: inventory-storage does not consume
  PickShortReported (its ADR 0063 leaves that trigger unbuilt), so the task is
  raised here by the observation (POST /count-observations).

  Switched on by the harness (env.sh), all off or `unit` by default:
  COUNT_SHORTFALL_MODE=exact, COUNT_BOOKING_MODE=on, COUNT_TASKS_MODE=on,
  COUNT_MODE=kafka, and the COUNT path in the process-path catalogue.

  Services: process-path-management, inventory-storage, wes-work-planning,
  fulfillment-execution, order-management. The site and its count policy are
  run-scoped, so no other scenario is subject to a trigger.

  What discriminates: the short pick leaves the ledger alone (usable stays 7 of
  10 with 3 reserved) while WES frees the slot as Shorted, not Completed; a
  matching observation raises nothing; and a count of 9 takes exactly one each
  (usable 6, ItemUnlocated quantity 1). In `unit` mode the whole 10-each unit
  would be lost and usable would read 0.

  Background:
    Given the count programme's services are healthy

  @e2e @count
  Scenario: A short pick is followed by a floor count that is booked in the ledger
    Given site "CNT<run>" raises a recount when an observation differs
    And a Bin "CNT<run>-STOR-AMB-A01-01-01-A" with capacity 100 exists in inventory-storage
    When I receive 10 units of SKU "SKU-CNT-<run>" in inventory-storage
    And I stow 10 units of SKU "SKU-CNT-<run>" into bin "CNT<run>-STOR-AMB-A01-01-01-A" in inventory-storage
    Given a station "station-cnt-pick-<run>" is registered with capabilities "pick" in fulfillment-execution
    And associate "assoc-cnt-pick-<run>" checks into station "station-cnt-pick-<run>" in fulfillment-execution
    And a station "station-cnt-count-<run>" is registered with capabilities "count" in fulfillment-execution
    And associate "assoc-cnt-count-<run>" checks into station "station-cnt-count-<run>" in fulfillment-execution

    # --- the order, its release and the short pick ----------------------
    When I place an order for 3 units of SKU "SKU-CNT-<run>" allowing ship-complete only in order-management
    Then the order is allocated in order-management
    And wes-work-planning eventually enqueues a work unit for the order's line 1 on process path "pick"
    When work is eventually released from process path "pick" for the order's line 1 in wes-work-planning
    Then fulfillment-execution eventually creates a task for the order's line 1
    When station "station-cnt-pick-<run>" claims the pick task of the order's line 1
    And station "station-cnt-pick-<run>" reports it picked 2 of SKU "SKU-CNT-<run>" from bin "CNT<run>-STOR-AMB-A01-01-01-A"
    Then the pick task is SHORTED and PickShortReported names bin "CNT<run>-STOR-AMB-A01-01-01-A" and SKU "SKU-CNT-<run>"
    And wes-work-planning eventually reports the work unit of the order's line 1 as Shorted
    And the usable inventory for SKU "SKU-CNT-<run>" in inventory-storage is 7

    # --- the count task is raised --------------------------------------
    When observing 10 eaches in bin "CNT<run>-STOR-AMB-A01-01-01-A" reports no exception
    And observing 9 eaches in bin "CNT<run>-STOR-AMB-A01-01-01-A" raises a count task
    Then CountTaskRaised names the count task, its bin and reason OBSERVATION and no expected quantity

    # --- released, counted blind on the floor, booked -------------------
    When wes-work-planning eventually releases the count task on the COUNT path
    And station "station-cnt-count-<run>" eventually claims the COUNT task for that count task, blind
    And station "station-cnt-count-<run>" counts 9 eaches in bin "CNT<run>-STOR-AMB-A01-01-01-A"
    Then TaskCompleted carries the count task and a counted quantity of 9
    And the count task is eventually COMPLETED with outcome SHORT
    And exactly 1 each of SKU "SKU-CNT-<run>" is unlocated
    And the usable inventory for SKU "SKU-CNT-<run>" in inventory-storage is 6
    And wes-work-planning eventually reports the count work unit as completed
