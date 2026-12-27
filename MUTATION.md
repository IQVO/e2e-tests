# Mutation testing (gremlins)

> Fleet rule: `.claude/rules/fleet/property-and-fuzz-testing.md` section 4. Config: `.gremlins.yaml`. Run:
> `make mutation` (the PR gate), `make mutation-full` (every offline package). CI: job `mutation-fast` in
> `ci.yml` on every pull request (30 min, `ulimit -v 4000000`, `make mutation`), and `mutation-weekly.yml`
> (Sunday 04:00 UTC, `make mutation-full`, opens a `harness:red` issue when it fails).
> Tool: gremlins v0.6.0 (`go install github.com/go-gremlins/gremlins/cmd/gremlins@v0.6.0`).

e2e-tests is not a bounded context: there is no `internal/domain`. Mutation testing here measures the
offline tests of the simulators and helpers: the rapid model and property tests (PBT.md), the fuzz seed
corpora and the actors' tests against the httptest contract fakes.

## What runs, and what never does

- One gremlins run per package, so a weak package cannot hide behind a strong one. gremlins walks the whole
  tree below the path it is given (`unleash ./internal/sim` would also mutate every actor package below
  it), so `.gremlins.yaml` excludes `^[^/]+/` (paths are relative to the package): each run mutates only
  its own directory.
- Never mutated: the module root (the godog suite; its `TestMain` runs the scenarios against a live fleet,
  even for `go test -list`), and `cmd/*` binaries other than `cmd/week` (wiring over a live cluster; the
  seeders' offline tests are the property/fuzz layer, PBT.md).
- No test that needs a cluster, a broker or Docker runs under gremlins: the two such tests are opt-in by
  environment variable and skip themselves when it is unset (`RETAIL_DAY_DLQ_IT_BROKER` in
  `internal/retailday/dlq/kafka_test.go`, `STOREFRONT_NETWORK_DATA` in `cmd/seed-storefront`). The repo has
  no build tags. Property and model tests are NOT behind tags: they run inside gremlins' test command (at
  rapid's default 100 checks, which is why every model test has a coverage twin that must pass at 100).

## Gates

Each entry of `MUTATION_FAST_PKGS` / `MUTATION_SLOW_PKGS` in the Makefile is
`<package>:<efficacy floor>:<mutant-coverage floor>`. gremlins v0.6.0 silently ignores its
`--threshold-efficacy` / `--threshold-mcover` flags (measured: `--threshold-efficacy 101` passes; only a
config file gates), so `make mutation` runs each package with a temporary copy of `.gremlins.yaml` whose two
threshold lines carry that package's floors (`--config`). Proven live: `make mutation
MUTATION_FAST_PKGS=./internal/paging:85:0` exits 2 with `ERROR: below efficacy-threshold` (paging scores
84.62), `:84:99` passes. Plain numbers, never quoted. gremlins fails when a value is `<=` its threshold
(measured: mutant-coverage 100 fails at 100.00%), so each floor sits strictly below what the package scored
on a GitHub runner, with 1-2 points of headroom: TIMED OUT mutants drop out of both ratios, and the NOT
COVERED count moves by a mutant or two between runs because the coverage run draws rapid inputs at random
(sim/floor: 31 on the runner, 33 locally). Never lower a floor; raise it when a package improves.
`.gremlins.yaml`'s own 70/70 is only the backstop for a hand-run `gremlins unleash <pkg>`.

The PR gate is the packages that hold the class-A helpers (CallStats, the pollers, Timeline/ManualClock, the
crew pools, the dead-letter counter) plus the pure ones; about 14 minutes on a runner. The four actor
packages in `MUTATION_SLOW_PKGS` take 2-5 minutes each and would push the PR job past 30 minutes (the whole
set measured 35 minutes), so they are gated weekly.

## Numbers (GitHub runner, ubuntu-latest, workers 1, timeout coefficient 30)

Before = `origin/develop` (wave 1 tests only), measured by a throwaway workflow run on a runner (run
50526772140). After = this branch: the PR's own `mutation-fast` job for the gated packages (`make mutation`,
run 50529808015, 13m57s in all), the same throwaway workflow for the four weekly ones (run 50522562754).
K/L/T/NC = killed /
lived / timed out / not covered. Efficacy = K / (K + L); mutant coverage = (K + L) / (K + L + NC).

| Package | Gate | Before eff / mcov | After K/L/T/NC | After eff / mcov | Floors (eff:mcov) | Runner time |
|---|---|---|---|---|---|---|
| `./internal/paging` | PR + weekly | 84.62 / 100.00 | 11/2/0/0 | 84.62 / 100.00 | 83:99 | 3s |
| `./internal/equipjourney` | PR + weekly | 83.33 / 100.00 | 15/3/0/0 | 83.33 / 100.00 | 82:99 | 10s |
| `./internal/sim` | PR + weekly | 75.00 / 82.93 | 64/5/0/13 | 92.75 / 84.15 | 91:82 | 36s |
| `./internal/sim/floor` | PR + weekly | 88.48 / 85.77 | 199/20/6/33 | 90.87 / 86.90 | 89:85 | 148s |
| `./internal/sim/inbound` | PR + weekly | 93.48 / 93.50 | 213/15/3/16 | 93.42 / 93.44 | 92:91 | 184s |
| `./internal/sim/transport` | PR + weekly | 92.31 / 98.20 | 252/21/3/5 | 92.31 / 98.20 | 91:97 | 214s |
| `./internal/retailday` | PR + weekly | 89.72 / 92.24 | 97/10/1/9 | 90.65 / 92.24 | 89:90 | 114s |
| `./internal/retailday/dlq` | PR + weekly | 80.00 / 67.71 | 51/13/1/31 | 79.69 / 67.37 | 77:65 | 40s |
| `./internal/retailday/link` | PR + weekly | 83.02 / 75.71 | 44/9/1/17 | 83.02 / 75.71 | 82:74 | 23s |
| `./internal/week` | PR + weekly | 97.22 / 66.67 | 35/1/0/18 | 97.22 / 66.67 | 96:65 | 10s |
| `./cmd/week` | PR + weekly | 100.00 / 100.00 | 31/0/0/0 | 100.00 / 100.00 | 99:99 | 33s |
| `./internal/sim/outbound` | weekly | 85.65 / 83.08 | 185/31/12/44 | 85.65 / 83.08 | 84:81 | 260s |
| `./internal/sim/shopper` | weekly | 83.04 / 92.00 | 191/39/6/20 | 83.04 / 92.00 | 82:90 | 265s |
| `./internal/retailday/collect` | weekly | 88.37 / 97.73 | 152/20/2/4 | 88.37 / 97.73 | 87:96 | 189s |
| `./internal/retailday/day` | weekly | 78.45 / 85.78 | 142/39/0/30 | 78.45 / 85.78 | 77:84 | 130s |

## Why the mutant coverage floors are low where they are

- `internal/retailday/dlq` (mutant coverage 65; efficacy floor 77, because one TIMED OUT mutant flipping to
  LIVED moves it 1.5 points): `kafka.go` is the kafka-go adapter (Metadata, ListOffsets, Fetch). Its only
  test needs a real broker (`RETAIL_DAY_DLQ_IT_BROKER`), so its mutants are NOT COVERED offline. The counter
  itself is model-tested.
- `internal/week` (66) and `internal/retailday/link` (75): mostly the gremlins artefact of tagless `switch`
  statements: gremlins reports the mutants of every `case` condition (`Config.validate`, `link.reason`) as
  NOT COVERED, although the tests run each case (`TestPlanProp`, `TestPlanRefusesEachSingleFaultProp`). No
  test can raise that; rewriting the switches as if-chains to please the tool is not done. The rest of link's
  gap is the transport-error branches of the purchase-order reader that its fakes do not script.
- `internal/sim` (83): the Kafka reader loop of `EventTap` (`tap.go` `Run`) and `SuspendWatch.Run` (a 1 s wall-
  clock ticker) are not unit-testable without a broker or sleeping; `Covers`/`Snapshot` are property-tested.

## Known survivors (equivalent or accepted)

| Where | Mutator | Why it lives |
|---|---|---|
| `internal/sim/transport/timeline.go` `if at.IsZero() { return }` (hand mutant) | guard removed | equivalent: a zero time is never after the stored line, so it is never recorded either way |
| `internal/sim/client.go:163` (`ListAll`), `internal/paging/paging.go:73` (`All`) page loops (`pages < 10000`, `i < maxPages`) | CONDITIONALS_BOUNDARY, INCREMENT_DECREMENT | the safety bound of a cursor walk; reaching it needs 10000 pages, so `<` vs `<=` is unobservable in a unit test |
| `internal/equipjourney/equipjourney.go:17,20,75` (`ShortRun`: `n <= 0`, `len(run) <= n`; `Barrier.Note`: `offset > cur`) | CONDITIONALS_BOUNDARY | equivalent: at the boundary both branches give the same value (`ShortRun(run, 0)` is empty either way, a run as long as `n` is returned whole either way, an equal offset leaves the stored maximum as it was) |
| `internal/sim/stats.go:86` `sort.Slice(... out[i].Route < out[j].Route)` | CONDITIONALS_BOUNDARY | equivalent: routes are map keys, never equal, so `<` and `<=` sort alike |
| `internal/sim/floor/floor.go:254` `f.suppress++` | INCREMENT_DECREMENT | `suppress` is never read (PBT.md wave 2 observation, OPEN DECISION): the count is unobservable |
| `internal/sim/tap.go:213,215` `PinnedDialer` timeouts (`10 * time.Second`) | ARITHMETIC_BASE | dial timeouts against a real broker only |

Survivors of the actor packages (`floor` pick/pack/process, `outbound`, `shopper`, `collect`, `day`) are
mostly missing one-of-two or wrong-order scenarios of the contract fakes; they are held by the floors above,
not fixed in this change.
