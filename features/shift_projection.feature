Feature: In-shift projection and labour move recommendation (EP-18)
  wes-work-planning publishes the path backlog by cutoff, workforce-management
  the head count per path, warehouse-planning projects each path against its
  cutoffs, and workforce-management recommends a move a supervisor accepts.

  Services: process-path-management, wes-work-planning, workforce-management,
  warehouse-planning and fulfillment-execution (installed stations). The three
  publishers are switched on in env.sh with second-scale intervals.

  What is injected: order-management's OrderAllocated, the only way a work unit
  gets a site (wes-work-planning's enqueue route takes none). Everything else is
  REST plus the producers' own events. The rate is the labour plan's
  (SHIFT_PROJECTION_PLAN_RATE_FALLBACK): an observed rate needs real shift time.

  Background:
    Given wes-work-planning, workforce-management and warehouse-planning are healthy

  @e2e @netwms @shift-projection
  Scenario: A path at risk of its cutoff gets a move recommendation, and the move clears it
    Given site "SP<run>" has pick paths "pick-e18in-<run>" and "pick-e18out-<run>" with a committed shift "shift-<run>" and labour plans at 5 units per hour
    And 1 associate works the path "pick-e18in-<run>" and 2 associates work the path "pick-e18out-<run>" at site "SP<run>"
    When 10 work units of site "SP<run>" are due on "pick-e18in-<run>" in 120 minutes
    And 1 work unit of site "SP<run>" is due on "pick-e18out-<run>" in 480 minutes
    Then warehouse-planning eventually projects "pick-e18in-<run>" at site "SP<run>" AT_RISK with 10 units, 1 working and 2 required heads
    And warehouse-planning eventually projects "pick-e18out-<run>" at site "SP<run>" OK with 1 units, 2 working and 1 required heads
    And CutoffAtRisk is published for "pick-e18in-<run>" at site "SP<run>"
    And workforce-management eventually recommends moving 1 head from "pick-e18out-<run>" to "pick-e18in-<run>" at site "SP<run>" shift "shift-<run>"
    And LabourMoveRecommended is published for that recommendation

    When the supervisor accepts the recommendation
    Then the recommendation is ACCEPTED and nobody has moved
    When the supervisor assigns one associate of "pick-e18out-<run>" to "pick-e18in-<run>"
    Then warehouse-planning eventually projects "pick-e18in-<run>" at site "SP<run>" OK with 10 units, 2 working and 2 required heads
    And CutoffRiskCleared is published for "pick-e18in-<run>" at site "SP<run>"
