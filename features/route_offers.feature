@route-offers @network
Feature: Route offers to delivery partners (last-mile-delivery ADR 0025)
  A route planned without a partner is offered to the planner's ranked
  candidates one at a time. The expiry is the service's own sweep in real time.

  Scenario: The first partner lets the offer expire, the second accepts and starts the route
    Given a sort network with delivery stations "A"
    And a delivery wave is scheduled at station "A"
    And partners "first,second" work at station "A"
    And packages "p1,p2" are labelled and handed over for station "A"
    And packages "p1,p2" travel to station "A"
    And the wave holds packages "p1,p2" and its induction is closed
    And a route with packages "p1,p2" is planned without a partner
    When the route is offered to partners "first,second"
    Then the offer to partner "first" expires and partner "second" is offered the route
    And partner "first" can no longer accept the expired offer
    When partner "second" accepts the offer
    Then the wave is dispatched and the route starts under partner "second"
    And the offer events of the route are 2 offered, 1 expired and 1 accepted

  Scenario: With no partner left the route is uncovered and its packages are free again
    Given a sort network with delivery stations "A"
    And a delivery wave is scheduled at station "A"
    And partners "first,second" work at station "A"
    And packages "p1,p2" are labelled and handed over for station "A"
    And packages "p1,p2" travel to station "A"
    And the wave holds packages "p1,p2" and its induction is closed
    And a route with packages "p1,p2" is planned without a partner
    When the route is offered to partners "first"
    And partner "first" declines the offer
    Then the route is uncovered and RouteUncovered names packages "p1,p2"
    And the same packages can be planned again with partner "second"
