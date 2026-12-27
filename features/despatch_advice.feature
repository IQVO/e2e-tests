Feature: Shipping units, receiver profiles and the despatch advice (outbound-shipping ADR 0019)
  A receiver that requires a despatch advice gets one per load after the trailer
  departs, listing each shipping unit's SSCC and lines. Missing data marks the
  advice INCOMPLETE and never blocks ship-confirm.

  Services: facility-layout, product-master, process-path-management,
  fulfillment-execution, inbound-receiving, dock-scheduling, yard-management
  (with its relay) and outbound-shipping (SHIPPER_GS1_COMPANY_PREFIX set).

  What is real and what is injected:
  - Each package is sealed and SLAM-manifested by fulfillment-execution over
    REST, so the lines of PackageManifested are the producer's own.
  - INJECTED: a PACK task created over REST has no fulfillment site, so the
    suite republishes fulfillment-execution's own PackageManifested with
    site_id added (every other member byte for byte).
  - INJECTED: process-path-management's CPTScheduleChanged (as in
    yard_journey.feature).
  - The appointment, the trailer and its departure are real.

  Background:
    Given facility-layout, product-master, inbound-receiving, dock-scheduling and yard-management are healthy
    And outbound-shipping is healthy

  @e2e @netwms @despatch-advice
  Scenario: A profiled receiver is advised after departure, an unprofiled one is not
    Given site "DA<run>" with one Outbound dock door, parking bays "01,02" and holding bay "09" and a staging lane is registered in facility-layout
    And yard-management eventually knows the layout of site "DA<run>" from facility-layout
    And dock-scheduling's calendar of site "DA<run>" allows arrival 30 minutes early on a 5-minute slot grid
    And the CPT schedule of site "DA<run>" with cutoff "CPT-DA-<run>" at 16:00 UTC is published to warehouse.process-path-management.events
    And receivers "A" and "B" require a despatch advice in outbound-shipping
    And order "DA-A-<run>" ships to receiver "A" in outbound-shipping
    And order "DA-B-<run>" ships to receiver "B" in outbound-shipping

    When fulfillment-execution manifests a carton of order "DA-A-<run>" holding SKUs "DA-X-<run>,DA-X-<run>,DA-Y-<run>"
    And fulfillment-execution manifests a carton of order "DA-B-<run>" holding SKUs "DA-X-<run>"
    And fulfillment-execution manifests a carton of order "DA-N-<run>" holding SKUs "DA-Y-<run>"
    Then fulfillment-execution's manifest of order "DA-A-<run>" carries lines "DA-X-<run>=2,DA-Y-<run>=1"
    When the manifests of site "DA<run>" reach outbound-shipping
    # Receiver A's unit is labelled before departure; receiver B's is not.
    And outbound-shipping assigns an SSCC to the package of order "DA-A-<run>"
    Then asking again returns the same SSCC for the package of order "DA-A-<run>"

    When an OUTBOUND appointment "APPT-DA-<run>" on the door of site "DA<run>" for cutoff "CPT-DA-<run>" is eventually booked in dock-scheduling to start in 2 minutes for 60 minutes
    Then outbound-shipping eventually takes the door of appointment "APPT-DA-<run>" for the load of site "DA<run>"
    When every package of site "DA<run>" stages at its staging lane in outbound-shipping
    And the carrier checks in at the gate of site "DA<run>" with plate "PLATE-DA-<run>" for purpose LIVE_LOAD and trailer "TRL-DA-<run>" (DRY_VAN, EMPTY) on appointment "APPT-DA-<run>"
    And the move of trailer "TRL-DA-<run>" is completed in yard-management
    Then outbound-shipping eventually has the load of site "DA<run>" LOADING on trailer "TRL-DA-<run>"
    When every package of site "DA<run>" loads through its door in outbound-shipping
    And the load of site "DA<run>" is closed in outbound-shipping
    And the dock operator starts door work on trailer "TRL-DA-<run>" in yard-management
    And the dock operator completes door work on trailer "TRL-DA-<run>" as LOADED in yard-management
    And the dock operator records an INTACT seal "SEAL-DA-<run>" on trailer "TRL-DA-<run>" in yard-management
    Then the load of site "DA<run>" has no despatch advice
    When the visit of plate "PLATE-DA-<run>" checks out taking trailer "TRL-DA-<run>" in yard-management
    Then outbound-shipping eventually has the load of site "DA<run>" SHIP_CONFIRMED

    And the advice of receiver "A" for site "DA<run>" is ISSUED with the SSCC of order "DA-A-<run>" and lines "DA-X-<run>=2,DA-Y-<run>=1"
    And the advice of receiver "B" for site "DA<run>" is INCOMPLETE because the package of order "DA-B-<run>" has NO_SSCC
    And the load of site "DA<run>" has 2 despatch advices
    And DespatchAdviceIssued is published once for receiver "A" and not for receiver "B"

    When outbound-shipping assigns an SSCC to the package of order "DA-B-<run>"
    And the incomplete despatch advices of site "DA<run>" are completed
    Then the advice of receiver "B" for site "DA<run>" is ISSUED with the SSCC of order "DA-B-<run>" and lines "DA-X-<run>=1"
    When the incomplete despatch advices of site "DA<run>" are completed
    Then DespatchAdviceIssued is published once for receiver "A" and once for receiver "B"
    And changing the receiver of order "DA-A-<run>" is refused with 409 "shipping-instructions-frozen"
