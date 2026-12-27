@retail @ep10
Feature: A shopper moves a delivery to a later day
  A shipment group that has not reached its delivery station can be moved to a later day (customer-ordering
  ADR 0023). last-mile-delivery holds the package until that day (ADR 0026), delivery-promise reschedules the
  last leg and publishes PromiseRevised CUSTOMER_REQUESTED (ADR 0037).

  Scenario: A group moved to the next day before arrival rides the later wave
    Given a retail network with delivery stations "A" and fulfilment centres "1"
    And order "moved" is checked out for station "A" and accepted by the vendor
    When the shopper moves order "moved" to the first later day offered
    Then the delivery change of order "moved" is applied
    And the promise of order "moved" is revised to that day at the shopper's request
    And no delay notice is decided for order "moved"
    When the package of order "moved" is labelled and arrives at its station
    Then the package of order "moved" waits in the wave of that day and in no earlier one

  Scenario: A group whose package has reached the station cannot be moved
    Given a retail network with delivery stations "A" and fulfilment centres "1"
    And order "late" is checked out for station "A" and accepted by the vendor
    When the package of order "late" is labelled and arrives at its station
    Then the package of order "late" waits in the earliest wave
    And moving order "late" to a later day is refused as not eligible
    And the promise of order "late" is not revised
