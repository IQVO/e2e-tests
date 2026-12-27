@retail @ep11
Feature: A declared disruption delays quotes and puts promises at risk until it ends
  node-topology declares a disruption with a scope and a span (ADR 0024). delivery-promise, with its policy
  field "disruptions" set to "apply", adds the delay to paths that cross the scope and flags the promises that
  can no longer keep their window (ADR 0038); order-sourcing can rank undisrupted candidates first (ADR 0027);
  customer-ordering decides a DISRUPTION_DELAY notice (ADR 0024).

  Scenario: A strike on a lane delays quotes and a promise, and its ending clears the risk
    Given a retail network with delivery stations "A,B" and fulfilment centres "1"
    And delivery-promise applies disruptions
    And the DISRUPTION_DELAY notice goes to the marketplace
    And order "hit" is checked out for station "A" and accepted by the vendor
    And order "spared" is checked out for station "B" and accepted by the vendor
    And the soonest quotes for stations "A,B" are noted
    When a strike of two days is declared on the lane to station "A"
    Then the soonest quote for station "A" is a day later and carries no confidence
    And the soonest quote for station "B" is unchanged
    And the promise of order "hit" is at risk because of the disruption
    And a DISRUPTION_DELAY notice is decided for order "hit"
    And the promise of order "spared" is still confirmed
    When the strike ends
    Then the risk of order "hit" is cleared with its window unchanged
    And the soonest quote for station "A" is back to the noted day

  Scenario: Sourcing avoids a disrupted fulfilment centre only when its policy asks
    Given a retail network with delivery stations "A" and fulfilment centres "1,2"
    And delivery-promise applies disruptions
    And a strike of two days is declared on the lane from fulfilment centre "1"
    And order-sourcing ignores disruptions
    When order "plain" is checked out for station "A" and accepted by the vendor
    Then order "plain" is sourced from fulfilment centre "1"
    Given order-sourcing avoids disrupted paths
    When order "careful" is checked out for station "A" and accepted by the vendor
    Then order "careful" is sourced from fulfilment centre "2"
    And order-sourcing ignores disruptions
