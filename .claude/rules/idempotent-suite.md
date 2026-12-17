---
paths:
  - "features/**"
  - "e2e_test.go"
  - "soak_test.go"
  - "cmd/warehouse-day/**"
---

# Scenario and step rules (the suite is idempotent by design)

Verified: three consecutive full runs, no reset between them. Keep it that way. Step-by-step how-to: skill `adding-e2e-scenario-or-service`; assertion design: skill `discriminating-eventual-assertion`.

- **Run-scope mutable entities** (bins, SKUs, stations, associates, work units, order refs, process paths) with `<run>` in the feature file. `world.rs()` in `e2e_test.go` expands it per process. Every step taking such an id MUST call `w.rs(id)`; otherwise the literal token reaches the service (404/409 quoting `%3Crun%3E` or `<run>`).
- **Do not scope shared reference data** (sites, zones, aisles, location types, catalogue ids like `pick-zone-a`): use the idempotent `... exists in facility-layout` steps. `pick-t5-imbalance` cannot be scoped; `env.sh` pins it in `OPS_AGENT_PATH_TARGETS`.
- **Accumulation is silent**: a fixed SKU receiving 20 units per run reads 40 on run 2. Scope the id; never relax an assertion to `>=`.
- **No aggregate queue depth as a proxy** for "my task arrived" (scenarios share the PICK queue). Use `GET /tasks?orderRef=`.
- **`claim-next` is pull dispatch** (earliest CPT wins, caller cannot choose): use `claimNextTaskForOrder`, which re-claims until it gets its own task. Same for release: `releaseWorkEventuallyReleasesOrderLine`.
- **Check the station in before it claims.** The harness starts fulfillment-execution with `CLAIM_REQUIRES_CHECKIN=true` (its ADR 0071: work is claimed only at a checked-in station), so a claim at a registered but empty station is refused 409 `station-not-checked-in`. Every scenario that claims has an `associate "<id>-<run>" checks into station "<station>" in fulfillment-execution` step right after the registration; Go-driven actors (the soak) call `checkInAt`, which re-checks a station a previous run left occupied.
- **No table purges in setup steps.** Purging pending tasks in `registerStation` deleted the task `flow_balance_exception.feature` was about to await.
- **Eventual assertions** use `eventually(...)` (30s / 500ms). A bounded wait that expires reads like a service bug; first suspect run-scoping, a shared queue or a consumer group (see `.claude/rules/harness-infra-and-ci.md`).
- **Creating POSTs need an `Idempotency-Key` header** (new fleet contract, 2026-10-03). Fresh unique key per logical action; reuse only to retry the identical request; same key with a different body is 422, a missing key is 400. `cmd/warehouse-day/api.go` already sets one per POST; `doJSON`/`soakPostJSON` get it in the separate PR #28, so do not patch them from an unrelated branch. Put the header in the shared helper, never per step.
- `world.last` is not goroutine-safe: concurrent code (soak) must use its own request helper (`soakPostJSON`).
- **One world per process, not per scenario**: godog runs `InitializeScenario` once per worker and the step functions are bound to that first `world`, so `<run>` expands to the SAME value in every scenario and anything a step stores on `world` (ids minted by a service) outlives its scenario. Give each scenario its own id tokens (`SKU-INB-SHORT-<run>`, `SKU-INB-DMG-<run>`), key stored ids by them, and never assume an empty world.
- **`go test -run XXX_NONE` is NOT a compile-only check here**: `TestMain` runs the whole godog suite whatever `-run` says (against whatever is listening on the default ports). Compile-check with `go test -c -o /dev/null .` (what `make test-compile` does).
- Forcing a condition no endpoint offers: direct-seed the owning service's Postgres via `dbOpen`, mirroring `claimedTaskLeaseForcedExpired`, then trigger the consumer through its real REST endpoint.
- **A planner that reads the whole site needs its own site** (the one sanctioned exception to "do not scope shared reference data"): `slotting_optimization.feature` ranks EVERY SKU and slot of a site, so leftovers of an earlier run would take its slots. Each scenario registers a run-scoped site (`SLOTRANK<run>`, zone `AMB-FWD`) and publishes its own `SiteSkuDemandChanged` (`slotting_test.go`); order-management cannot serve it (one static site per deployment, promise-date `due_at` is 48 h ahead and outside a plan's `[now - lookback, now)` window). Nothing is cleaned up.
