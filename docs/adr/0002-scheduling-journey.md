# ADR 0002: the scheduling journey, from a forecast to the adherence of the floor

Status: Accepted. Date: 2026-12-27.

Basis: code read from `origin/develop` of e2e-tests, warehouse-planning, workforce-management, process-path-management and
workforce-scheduling. The journey was run end to end against a private local stack built from those trees (see "How it
runs"); it was not run against the cluster, because workforce-scheduling is not released or registered in warehouse-infra.

## Context

A site's labour need (warehouse-planning), its roster (workforce-scheduling) and the people on the floor
(workforce-management) are three bounded contexts that never call one another. They meet only on Kafka, through the key
workforce-scheduling mints for a shift (`scheduled_shift_id`) and through the site/shift/path coordinates of a labour
plan. Their own tests prove each half against a fake of the other; nothing proved the halves meet. This repository is the
place that does, black box, over REST and Kafka alone.

## Decisions

### D1. `warehouse-day` gets a scheduler step, off by default

`-schedule` / `DAY_SCHEDULE=1` makes the day's simulator speak to workforce-scheduling BEFORE the planner's morning: it
declares the day's shift (`POST /sites/{site}/scheduled-shifts`, idempotent, read first), gives every associate of the day
a work profile and the qualifications of their path, assigns them and publishes the roster. The id the scheduler minted
then travels on the labour plan as the optional `scheduled_shift_id` (as an explicit `-scheduled-shift-id` already did).
Without the flag nothing is sent or called that was not before (`TestLegacyDayNeverSendsTheScheduledShift`), and the flag
and an explicit id are mutually exclusive. Every refusal of workforce-scheduling is a finding and the day goes on without
the key; a route that does not exist fails at once and names itself. A second run adds no write.

### D2. A godog journey, `@scheduling-journey`, one scenario

`features/scheduling_journey.feature` follows one shift: the shift and a roster of one, a labour plan of three heads, a
gap of two, the planner's reading of the schedule proposal (a safe GET) that closes one head, a flex offer (VET) refused
to an unqualified associate and accepted by a qualified one, the gap closed, two of the three rostered associates
starting their shift in workforce-management (`on_time`), and the third judged `no_show` once, with a
`ScheduleAdherenceMissed`. It drives only REST, and it READS Kafka, never writes.

The messages are judged on what consumers rely on, not on a payload that happens to look right: the CloudEvents type,
source, data schema, subject, the Kafka KEY (read from the record, and equal to the subject), and `data.version` (consumers
keep the highest; the gap's versions are asserted to rise, and to end at the version REST shows). One bad message about a
subject fails the step even when another one matches. A closing step audits every message of the journey on the three
topics. Topics are read from the end offsets taken before the first write, so a broker with history is never read.

### D3. Judgement is offline-testable and proven against the producers' own examples

The decisions (is this message the one the step wants, are the versions ordered, how long may the no-show take, the poll
with a deadline) live in `internal/schedjourney`, and are unit-tested without a service. Its expectations are proven
against examples RECORDED from the producers' `apis/asyncapi.yaml` at `origin/develop`
(`internal/schedjourney/testdata/producer-examples.json`). `scripts/check-journey-examples.py` fails when a producer's
develop differs from the recording (`make journey-examples`, a CI step; `--write` re-records and the diff is read). This is
the e2e-tests analogue of a pin: this repository pins no producer spec, so nothing is a byte copy and no pin was touched.

### D4. Gating

| What | Where | When |
|---|---|---|
| steps all defined, none ambiguous or dead, captured arguments equal the function's (`make scheduling-journey-dry-run`) | `make check`, CI | every PR |
| the recorded producer examples equal the producers' develop (`make journey-examples`) | CI | every PR |
| the judgement, the scheduler step against a contract fake, the sensors' tests | `make check`, CI | every PR |
| the journey itself (`GODOG_TAGS=@scheduling-journey bash scripts/04-run-tests.sh`) | local only | before merging a change to the contracts it crosses |

The journey is not in the E2E Behaviour workflow yet: that workflow starts from released image tags, and workforce-scheduling
has none.

## How it runs

The harness builds workforce-scheduling from source like every other service (`scripts/01-build.sh`, `WORKFORCE_SCHEDULING_REPO`
in `env.sh`), on port 8117 with its own Postgres (5476), its topic created by `cmd/ensure-topics`, and two consumer groups
(labour plan and attendance) per run. The attendance group is also the switch of the no-show judgement; the tolerances are
set to a minute (the production defaults would make the journey wait an hour). Once the siblings are checked out
(`REPOS_ROOT`):

```
bash scripts/01-build.sh && bash scripts/02-up-infra.sh && bash scripts/03-up-services.sh
GODOG_TAGS=@scheduling-journey bash scripts/04-run-tests.sh
bash scripts/05-down-services.sh
```

and offline: `make check` (includes the dry run) and `make journey-examples`.

## What must exist before it runs anywhere else (before-first-release)

1. A release of workforce-scheduling (an image tag that is a GitHub release); none was invented here.
2. Its registration in warehouse-infra's `terraform/apps.yaml`, then an entry in `coverage.yaml`
   (`scripts/check-coverage-manifest.py` verifies it against that registry; adding it earlier would be red).
3. Its topic `warehouse.workforce-scheduling.events` and the groups above on the cluster's broker.
4. The E2E Behaviour workflow pointed at the released tag, with the no-show tolerances set for the run.

## Consequences

- A producer merge makes the recording stale: re-record (`python3 scripts/check-journey-examples.py --write`), read the diff.
- The journey takes about four and a half minutes, the larger part the no-show limit and the three-minute lead of the shift.
- The roster step is a legitimate user of the labour-plan consumer (the coverage appears only after the copy of the plan is
  consumed), so every "eventually" polls against a deadline and names what it last saw when it times out.
