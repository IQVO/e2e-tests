Feature: Pallet build plans and load sequence (outbound-shipping ADR 0020)
  Case packages of a load are planned onto pallets from product-master's pack
  levels and stacking declarations. Off until the site has a pallet policy.

  Services: product-master, process-path-management, fulfillment-execution and
  outbound-shipping (PRODUCT_CONSUMER_GROUP set).

  What is real and what is injected: the CASE level and its stacking are
  declared in product-master; every package is sealed (case packages in their
  own container) and SLAM-manifested by fulfillment-execution. INJECTED, as in
  despatch_advice.feature: site_id on the republished PackageManifested, and
  process-path-management's CPTScheduleChanged.

  Background:
    Given outbound-shipping is healthy

  @e2e @netwms @pallet-plan
  Scenario: Twelve case packages build two pallets, and typed-in stops keep them apart, last stop first
    Given the CPT schedule of site "PP<run>" with cutoff "CPT-PP-<run>" at 16:00 UTC is published to warehouse.process-path-management.events
    And SKU "PP-CASE-<run>" has a CASE of 12 at 400x300x200 mm and 6500 g that bears 40000 g
    When fulfillment-execution manifests 12 case packages of SKU "PP-CASE-<run>" for orders "PP-<run>"
    And fulfillment-execution manifests a carton of order "PP-CARTON-<run>" holding SKUs "PP-CASE-<run>"
    And the manifests of site "PP<run>" reach outbound-shipping
    Then planning pallets for site "PP<run>" is refused with 409 "pallet-policy-not-configured"

    When site "PP<run>" has a pallet policy for a 400x300 mm base, 1200 mm high, 100000 g gross, 20000 g tare
    Then the pallet plan of site "PP<run>" eventually has pallets "6@1,6@1" of 1200 mm and 59000 g leaving the carton unplaced as NO_DIMENSIONS
    And the latest pallet plan of site "PP<run>" is current

    # Orders 1-4 are dropped first (stop 1), orders 5-12 second (stop 2).
    When orders "PP-<run>" 1 to 4 are stop 1 and 5 to 12 are stop 2
    Then the latest pallet plan of site "PP<run>" is stale
    When outbound-shipping plans pallets for site "PP<run>" again
    Then its pallets are "6@2,2@2,4@1", none mixing stops
    And PalletBuildPlanned of the latest plan of site "PP<run>" is published
