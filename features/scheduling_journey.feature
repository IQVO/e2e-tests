Feature: Scheduling journey: a labour plan meets a published roster, the gap is filled and the floor shows up
  A site's labour need (warehouse-planning), its roster (workforce-scheduling) and the people on the floor
  (workforce-management) are three contexts that never call one another. This journey follows one shift from the
  forecast to the adherence over REST and Kafka alone, and asserts on the messages the services really publish:
  the CloudEvents type, source, data schema and subject, the Kafka KEY (which must be the subject, read from the
  record, never inferred) and the data.version that consumers keep the highest of.

    workforce-scheduling  declares the shift and publishes a roster of one associate
    warehouse-planning    turns a workload forecast into a labour plan of three heads that names the scheduled
                          shift (the shift owns the window), and publishes LabourPlanCommitted
    workforce-scheduling  keeps a version-guarded copy of the plan, sets its heads against the published roster
                          and announces the open gap (CoverageGapDetected, gap 2)
    the planner           reads the schedule proposal (a safe GET), applies the first proposed assignment (gap 1)
                          and opens a VET for the remainder, which an associate WITHOUT the qualification is
                          refused and a qualified one accepts: the offer is filled and the gap closes (gap 0)
    workforce-management  starts the shifts of two of the three rostered associates (AssociateShiftStarted); the
                          adherence of both reads on_time
    workforce-scheduling  judges the third one, who never started, a no_show and announces it once
                          (ScheduleAdherenceMissed)

  Every wait polls a condition against a deadline (never a bare sleep): the consumers and the outbox relays are
  eventually consistent. The only wait that is long is the no-show: the service judges an absence NO_SHOW_AFTER
  after the shift starts, which the harness sets to a minute (env.sh) and the step reads from the same variable.

  The site, the shift and every associate carry the run token, so a second run against dirty databases registers
  its own and meets nothing of the first. The topics are read from the end offsets taken before the first write.

  workforce-scheduling is not released or registered in warehouse-infra yet: this journey runs against the local
  harness (scripts/01-build.sh builds it from source), not against the cluster. See docs/adr/0002-scheduling-
  journey.md for what must exist before it can run anywhere else.

  Background:
    Given workforce-scheduling, warehouse-planning and workforce-management are healthy
    And the journey watches the topics of workforce-scheduling, warehouse-planning and workforce-management

  @e2e @scheduling-journey
  Scenario: forecast, labour plan, published roster, coverage gap, VET accepted, gap closed, shift start, adherence
    # --- the scheduler: the shift, four associates, a roster of one ---
    Given site "SJ<journey>" has a scheduled shift "JRN" starting in 3 minutes and lasting 8 hours in workforce-scheduling
    And associate "sj-a1-<journey>" based at site "SJ<journey>" is qualified for "PICK" in workforce-scheduling
    And associate "sj-a2-<journey>" based at site "SJ<journey>" is qualified for "PICK" in workforce-scheduling
    And associate "sj-a3-<journey>" based at site "SJ<journey>" is qualified for "PICK" in workforce-scheduling
    And associate "sj-x-<journey>" based at site "SJ<journey>" holds no qualification in workforce-scheduling
    When the roster of site "SJ<journey>" for the day of shift "JRN" is published in workforce-scheduling with "sj-a1-<journey>" on path "PICK"
    Then workforce-scheduling published "ShiftScheduled" for shift "JRN" at version 1
    And workforce-scheduling published "SchedulePublished" for the roster of site "SJ<journey>" for the day of shift "JRN" holding 1 assignment
    And workforce-scheduling published "AssociateScheduled" for "sj-a1-<journey>" on path "PICK" in the roster of site "SJ<journey>" for the day of shift "JRN"

    # --- warehouse-planning: forecast, then a labour plan whose heads are derived and whose window is the shift's ---
    Given warehouse-planning holds a workload forecast of 1300 units for site "SJ<journey>" on path "PICK" due 4 hours into shift "JRN"
    When warehouse-planning commits the labour plan "JRN-<journey>" of site "SJ<journey>" on path "PICK" naming shift "JRN" at 60 units an hour on 4 stations
    Then the labour plan holds 3 heads derived from the forecast and takes its window from the scheduled shift
    And warehouse-planning published "LabourPlanCommitted" about "SJ<journey>/JRN-<journey>/PICK" naming shift "JRN" with 3 heads at version 1

    # --- workforce-scheduling: the coverage the plan and the roster make ---
    Then workforce-scheduling eventually shows the coverage of shift "JRN" on path "PICK" requiring 3 heads with 1 published and a gap of 2
    And workforce-scheduling published "CoverageGapDetected" for shift "JRN" on path "PICK" in site "SJ<journey>" with a gap of 2 of 3 required

    # --- the planner: the proposal fills part of the gap, a VET the rest ---
    When the planner reads the schedule proposal of site "SJ<journey>" for the day of shift "JRN" on path "PICK"
    Then the proposal fills shift "JRN" on path "PICK" with exactly "sj-a2-<journey>, sj-a3-<journey>" in that order and leaves nothing unfilled
    When the planner applies the first proposed assignment in workforce-scheduling
    Then workforce-scheduling eventually shows the coverage of shift "JRN" on path "PICK" requiring 3 heads with 2 published and a gap of 1
    And workforce-scheduling published "CoverageGapDetected" for shift "JRN" on path "PICK" in site "SJ<journey>" with a gap of 1 of 3 required
    When the planner opens a VET of 1 head on shift "JRN" on path "PICK" at site "SJ<journey>" in workforce-scheduling closing when the shift starts
    Then workforce-scheduling published "FlexOfferOpened" for shift "JRN" on path "PICK" in site "SJ<journey>" offering 1 head at version 1
    And associate "sj-x-<journey>" is refused the open flex offer with 422 "qualification-missing" in workforce-scheduling
    When associate "sj-a3-<journey>" accepts the open flex offer in workforce-scheduling
    Then the flex offer is filled with 1 head accepted
    And workforce-scheduling published "FlexOfferAccepted" for shift "JRN" on path "PICK" in site "SJ<journey>" with 1 head accepted at version 2
    And workforce-scheduling published "FlexOfferClosed" for shift "JRN" on path "PICK" in site "SJ<journey>" with reason "FILLED" at version 3
    And workforce-scheduling eventually shows the coverage of shift "JRN" on path "PICK" requiring 3 heads with 3 published and a gap of 0
    And workforce-scheduling published "CoverageGapDetected" for shift "JRN" on path "PICK" in site "SJ<journey>" with a gap of 0 of 3 required
    And the coverage of shift "JRN" on path "PICK" in site "SJ<journey>" was announced as gaps "2,1,0" in that order, each at a higher version, the last one the version the read shows

    # --- the floor: two of the three come, workforce-scheduling judges them ---
    When associate "sj-a1-<journey>" starts a shift at site "SJ<journey>" in workforce-management
    And associate "sj-a3-<journey>" starts a shift at site "SJ<journey>" in workforce-management
    Then workforce-management published "AssociateShiftStarted" for "sj-a1-<journey>" at site "SJ<journey>"
    And workforce-management published "AssociateShiftStarted" for "sj-a3-<journey>" at site "SJ<journey>"
    And workforce-scheduling eventually shows "sj-a1-<journey>" on shift "JRN" as "on_time"
    And workforce-scheduling eventually shows "sj-a3-<journey>" on shift "JRN" as "on_time"

    # --- the one who never comes: a no show, judged by the sweeper once the shift has been missed long enough ---
    Then workforce-scheduling eventually shows "sj-a2-<journey>" on shift "JRN" as "no_show" once the no-show limit has passed
    And workforce-scheduling published "ScheduleAdherenceMissed" for "sj-a2-<journey>" on shift "JRN" in site "SJ<journey>" with outcome "no_show" at version 2
    And no "ScheduleAdherenceMissed" was published for "sj-a1-<journey>" or "sj-a3-<journey>" on shift "JRN" in site "SJ<journey>"
    And every message of the journey keeps its producer's contract and its order
