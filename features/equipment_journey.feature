Feature: Equipment journey: a pallet replenishment at level 6 waits for a reach truck, a cart pick does not
  Some work cannot be done with whatever a station has registered. A pallet that lives on level 6 of a rack can
  only be reached by a high-lift truck, so the task that moves it needs that truck, while a pick from a cart
  needs nothing. This journey follows the need from the warehouse map to the claim, over four contexts and Kafka
  alone, and never lets one context reach into another:

    facility-layout       declares that level 06 of an aisle is reached only with a high lift, and that the
                          bins hold pallets
    wes-work-planning     plans and releases the pallet replenishment (ReplenishmentRequested is the one fact
                          this harness injects: pick-face-replenishment is not run here)
    fulfillment-execution derives the task's needs from the layout when the task is created, refuses a claim by
                          a station that does not hold them (409 equipment-required), and lets the same station
                          claim once its operator signed on to a truck that does
    equipment-management  owns the reach truck: its pre-use inspection, who is signed on, and taking it out of
                          service, which sends the task back to the pool

  The licence of the operator is NOT part of this journey. workforce-scheduling does not publish qualifications
  yet, so the site's licence check stays off and the journey proves the equipment half only.

  The site, the unit, the station, the associate and every id below carry the run token, so a second run against
  a dirty database registers its own and meets nothing of the first. The reach truck type and its checklist are
  shared reference data, defined once and read back on every later run. fulfillment-execution runs the equipment
  rule for every site (env.sh, FULFILLMENT_EQUIPMENT_REQUIREMENTS=on); a need exists only where an aisle declared
  an access profile, which only this journey does, so the other journeys are unchanged.

  Background:
    Given all warehouse-systems services are healthy
    And equipment-management is healthy

  @e2e @equipment-journey
  Scenario: A level-6 pallet replenishment waits for a reach truck its operator signed on to, a cart pick is unaffected
    # --- facility-layout: a rack whose level 06 needs a high lift, with pallet bins ---
    Given site "EQP<run>" named "Equipment Journey FC" exists in facility-layout
    And location type "E2E-EquipmentPalletRack" with capacity 1200 kg and 2.4 m3 exists in facility-layout
    And zone "RSV"/"HRK" in site "EQP<run>" with temperature class "Ambient" exists in facility-layout
    And aisle "A01" in zone "EQP<run>-RSV-HRK" with sequence hint 1 and direction "TwoWay" exists in facility-layout
    And pallet slot "EQP<run>-RSV-HRK-A01-01-06-A" of type "E2E-EquipmentPalletRack" exists in facility-layout
    And pallet slot "EQP<run>-RSV-HRK-A01-01-01-A" of type "E2E-EquipmentPalletRack" exists in facility-layout
    When aisle "A01" of zone "EQP<run>-RSV-HRK" is declared reached at level "06" only with access class "LIFT_HIGH" in facility-layout
    Then facility-layout resolves location "EQP<run>-RSV-HRK-A01-01-06-A" to access class "LIFT_HIGH"
    And facility-layout resolves location "EQP<run>-RSV-HRK-A01-01-01-A" to no access class
    # A need is derived once, when the task is created: wait until fulfillment-execution has applied the layout.
    And fulfillment-execution has applied the layout facts of site "EQP<run>"

    # --- equipment-management: a reach truck that must pass its pre-use inspection before anyone drives it ---
    Given site "EQP<run>" requires a pre-use inspection before a sign-on in equipment-management
    And the reach truck type and its pre-use checklist exist in equipment-management
    And reach truck unit "RT1" is registered at site "EQP<run>" in equipment-management
    Then associate "assoc-eq-<run>" is refused a sign-on to unit "RT1" at site "EQP<run>" with "inspection-required" in equipment-management
    When associate "assoc-eq-<run>" records a passing pre-use inspection of unit "RT1" at site "EQP<run>" in equipment-management

    # --- fulfillment-execution: a station with no equipment, one cart pick and one level-6 pallet task ---
    Given a station "station-eq-<run>" is registered with capabilities "pick,replenish" in fulfillment-execution
    And associate "assoc-eq-<run>" checks into station "station-eq-<run>" in fulfillment-execution
    And fulfillment-execution runs the equipment rule for station "station-eq-<run>"
    And a cart pick for order "eq-pick-<run>" is pending in fulfillment-execution
    And a pallet replenishment "P1" of 24 units from bin "EQP<run>-RSV-HRK-A01-01-06-A" to bin "EQP<run>-RSV-HRK-A01-01-01-A" of site "EQP<run>" is requested
    When work is released from process path "REPLENISH" until the unit of replenishment "P1" is released in wes-work-planning
    Then fulfillment-execution eventually has a pending task for replenishment "P1" needing exactly "access:LIFT_HIGH,hu:pallet,replenish"

    # --- no equipment: the cart pick is claimed, the pallet task is not ---
    And station "station-eq-<run>" holds exactly the equipment capabilities "none" in fulfillment-execution
    And station "station-eq-<run>" is refused a "REPLENISH" claim with "equipment-required" naming "access:LIFT_HIGH,hu:pallet" in fulfillment-execution
    When station "station-eq-<run>" claims the next "PICK" task for order "eq-pick-<run>" in fulfillment-execution
    Then the claimed task is for order "eq-pick-<run>"
    And station "station-eq-<run>" is refused a "REPLENISH" claim with "equipment-required" naming "access:LIFT_HIGH,hu:pallet" in fulfillment-execution

    # --- the operator signs on to the truck: the equipment event reaches fulfillment-execution over Kafka ---
    When associate "assoc-eq-<run>" signs on to unit "RT1" at site "EQP<run>" from station "station-eq-<run>" in equipment-management
    Then fulfillment-execution eventually shows station "station-eq-<run>" holding exactly the equipment capabilities "access:LIFT_HIGH,equip:e2e-reach-truck,hu:pallet"
    And station "station-eq-<run>" claims the "REPLENISH" task of replenishment "P1" in fulfillment-execution

    # --- the truck is taken out of service: the lease goes back to the pool and the claim is refused again ---
    When associate "assoc-eq-<run>" reports a defect on unit "RT1" at site "EQP<run>" in equipment-management
    Then fulfillment-execution eventually shows station "station-eq-<run>" holding exactly the equipment capabilities "none"
    And fulfillment-execution eventually returns the task of replenishment "P1" to the pool
    And fulfillment-execution published "TaskLeaseReleased" exactly once for the task of replenishment "P1" from station "station-eq-<run>"
    And station "station-eq-<run>" is refused a "REPLENISH" claim with "equipment-required" naming "access:LIFT_HIGH,hu:pallet" in fulfillment-execution

    # --- nobody at the site holds a truck: a second pallet task is reported as waiting, once ---
    Given a pallet replenishment "P2" of 24 units from bin "EQP<run>-RSV-HRK-A01-01-06-A" to bin "EQP<run>-RSV-HRK-A01-01-01-A" of site "EQP<run>" is requested
    When work is released from process path "REPLENISH" until the unit of replenishment "P2" is released in wes-work-planning
    Then fulfillment-execution eventually has a pending task for replenishment "P2" needing exactly "access:LIFT_HIGH,hu:pallet,replenish"
    And site "EQP<run>" has no open equipment session in equipment-management
    And the equipment wait sweep of fulfillment-execution eventually reports the tasks of replenishments "P1" and "P2" as waiting for equipment
    And another equipment wait sweep reports "TaskWaitingForEquipment" for the tasks of replenishments "P1" and "P2" exactly once each at site "EQP<run>"
