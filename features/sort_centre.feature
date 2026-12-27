@sort-centre @network
Feature: Sort-centre operations (linehaul-transportation ADR 0021)
  A sort plan sends each delivery station to one departure. A package sorted the
  wrong way is refused and recorded; a cage is loaded whole with one scan.

  Scenario: A wrong scan is a misroute, the cage rides with one scan and its packages arrive
    Given a sort network with delivery stations "A,B"
    And packages "a1,a2" are labelled and handed over for station "A"
    And packages "b1" are labelled and handed over for station "B"
    And the planner publishes a sort plan sending stations "A,B" to their own departures
    And a cage "cage-A" for station "A" is opened at the sortation center
    When packages "a1,a2" are scanned into cage "cage-A"
    Then scanning package "b1" into cage "cage-A" is refused as a misroute
    And repeating that scan with the same key is refused again
    And 1 PackageMisrouted event is published for package "b1"
    And cage "cage-A" is closed listing packages "a1,a2"
    When a load is opened for the departure to station "A"
    Then scanning package "b1" directly onto the load for station "A" is refused as a misroute
    And 2 PackageMisrouted events are published for package "b1"
    When cage "cage-A" is loaded onto the load for station "A" with one scan
    Then the load for station "A" carries packages "a1,a2" and books 2 places
    When the load for station "A" is closed, dispatched and received
    Then LoadArrived for station "A" lists packages "a1,a2"
    And shipping-and-tracking shows packages "a1,a2" at station "A"
