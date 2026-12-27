# Project: e2e-tests (warehouse-e2e)

<!-- harness-template: v4 -->

Black-box, over-the-wire end-to-end / system test harness for the
`warehouse-systems` fleet: builds and runs every bounded context's real
HTTP service (and MCP server) as independent OS processes against real
Postgres + the shared Kafka broker, then drives them purely over their
published REST APIs with a godog (Cucumber for Go) suite. It never
imports another repo's Go packages, exactly like a human running curl
against a live deployment.

> **Study project.** Personal DDD/hexagonal-architecture learning
> exercise. Not a production system; no uptime or support guarantee.

## Layout and assumptions

```
features/*.feature        Gherkin scenarios (bootstrap, flow_balance_exception,
                           order_management_choreographed_release, @soak, ...)
e2e_test.go                godog TestMain / step wiring
soak_test.go               @soak scenario driver
features/equipment_journey.feature  @equipment-journey (local only): a level-6 pallet task waits for a
                           reach truck, a cart pick does not; the equipment half of the journey
cmd/warehouse-day/         warehouse-day simulator (scripts/07)
env.sh                     ALL config: repo paths, ports, per-run Kafka
                            consumer group suffixes, seed data
scripts/01-build.sh        builds every sibling repo's binaries
scripts/02-up-infra.sh     Postgres (this repo) + checks the shared Kafka broker
scripts/03-up-services.sh  starts every service + MCP server + ops-agent
scripts/04-run-tests.sh    THE way to run the suite (never a bare `go test`)
scripts/05-down-services.sh
scripts/06-run-soak.sh
```

`env.sh`'s `REPOS_ROOT` assumes every sibling bounded-context repo is
checked out alongside this one under the same parent directory
(`~/warehouse-systems/<repo>`). Run from `~/warehouse-systems/e2e-tests`. A
`git worktree` works only with `REPOS_ROOT=<dir holding every sibling> bash scripts/0N-...`
(otherwise every sibling path resolves wrong), and the sibling main checkouts are
usually far behind develop: snapshot develop first. The harness runs
fulfillment-execution with `EQUIPMENT_REQUIREMENTS=on` (`FULFILLMENT_EQUIPMENT_REQUIREMENTS`
in env.sh) and starts equipment-management as a service.

## Non-negotiables (read before touching a scenario or step definition)

1. **Always run via `scripts/04-run-tests.sh`, never a bare `go test`.**
   Without the exported base URLs/DSNs, DB-seeding steps fail with `failed
   SASL auth`. `TestMain` reads scenario tags from `GODOG_TAGS` only (the
   `-godog.tags` flag is NOT wired): `GODOG_TAGS=@x bash scripts/04-run-tests.sh`.

2. **The suite is idempotent by design: keep it that way.** It re-runs
   cleanly against a DIRTY database with no reset between runs.
   - Give every run-scope MUTABLE entity the `<run>` token in the feature
     file, and call `w.rs(id)` in any step taking such an id.
   - Do NOT scope shared reference data (sites, zones, aisles, `pick-zone-a`).
   - Never relax an assertion to `>=` to hide accumulation; scope the id.
   - Never assert aggregate queue depth as a proxy for "my task arrived":
     use `GET /tasks?orderRef=`.
   - `POST /stations/{id}/task-claims` (the former claim-next) is PULL dispatch: use `claimNextTaskForOrder`.
   - Never purge tables in a setup step to fix interference.
   - Creating POSTs need an `Idempotency-Key` header (fresh key per logical
     action; the helper fix is in PR #28, do not touch it from other branches).
   Detail, symptoms and why: `.claude/rules/idempotent-suite.md`.

3. **Never share a Kafka consumer group with the live cluster.** The fleet
   has ONE broker; every Kafka-consuming service this harness starts must
   get a per-run-unique `<SERVICE>_CONSUMER_GROUP` derived from
   `E2E_CONSUMER_GROUP_SUFFIX` in `env.sh`, never a fixed string. equipment-management has no consumer;
   fulfillment-execution's two equipment groups are per-run like the rest, and script 03
   records the suffix in `run/consumer-group-suffix`. Symptom of
   getting it wrong: `condition not met within 30s` on a projection that
   never arrives. Detail: `.claude/rules/harness-infra-and-ci.md`.

## Key commands

```bash
make check-fast                  # fmt-check + vet: the agent gate, run before "done"
make check                       # adds go test -c, script syntax, compose config
bash scripts/02-up-infra.sh      # Postgres + checks the shared Kafka
bash scripts/01-build.sh         # build every sibling repo's binaries
bash scripts/03-up-services.sh   # start every service + MCP server + ops-agent
bash scripts/04-run-tests.sh     # run the godog suite: THE way to run tests
GODOG_TAGS=@soak bash scripts/06-run-soak.sh   # soak/backlog-ramp scenario
bash scripts/05-down-services.sh
```

CI: `.github/workflows/ci.yml` (every PR) never starts services: gofmt, vet,
`go test -c`, shell syntax, blocking `guide-lint`, `prop-fuzz` (`make prop`, `make fuzz-smoke`) and on PRs `mutation-fast` (`make mutation`; `mutation-weekly.yml` runs `make mutation-full`). The weekly/manual
`.github/workflows/e2e-behaviour.yml` runs `@bootstrap` against the 6
core services plus the per-feature slices listed in `.claude/rules/harness-infra-and-ci.md` (incl. `@yard-journey`); the rest of the suite still runs only locally. Widen CI one
feature at a time.

## Skills and rules

- `.claude/skills/adding-e2e-scenario-or-service/`: add an idempotent scenario/step or register a service
- `.claude/skills/running-e2e-suite-local-vs-ci/`: run locally, what CI runs, debugging
- `.claude/skills/discriminating-eventual-assertion/`: assertions that can fail
- `HARNESS.md`: every sensor and hook this repo runs, and when; `INCIDENTS.md`: the fleet incident log

<!-- harness:scoped-rules:start (generated by tools/migrate_v3.py in warehouse-harness-template; do not hand-edit) -->
## Scoped rules and harness

Claude Code loads each rule below automatically when you touch the matching paths. OpenCode and Codex do NOT: read the rule BEFORE editing matching files.

| When touching | Read |
|---|---|
| `scripts/*.sh`, `env.sh`, `docker-compose.yml` ... | `.claude/rules/harness-infra-and-ci.md` |
| `features/**`, `e2e_test.go`, `soak_test.go` ... | `.claude/rules/idempotent-suite.md` |

Hooks (`scripts/harness/hook.py`, wired for Claude Code, Codex and OpenCode) block pushes to develop/main, `--no-verify`, bare `rm -rf`, and edits to generated files, and feed gofmt/vet findings back after each edit. Before saying "done" run `make check-fast`; the full gate is `make check-all`. `HARNESS_OFF=1` disables the hooks when debugging the harness itself.
<!-- harness:scoped-rules:end -->
