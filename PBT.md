# Property-based and fuzz tests

> Fleet rule: `.claude/rules/fleet/property-and-fuzz-testing.md`. Run: `make prop` (rapid, 1000 checks per property), `make fuzz-smoke` (every `Fuzz*`, 10s each; `FUZZTIME=5m` for longer). CI: job `prop-fuzz` in `ci.yml`, nightly in `fuzz-nightly.yml`.

e2e-tests is a harness repo, not a service: it has no domain package, aggregate, Kafka consumer, MCP tool or A2A mapping, and ships no CloudEvents *builder*. What it ships is the simulators and seeders (`cmd/`, `internal/sim`, `internal/retailday`, `internal/week`), the contract fakes used by their own tests, and a handful of pure helpers (parsers, pagination, the event tap, the dead-letter counter). Those helpers are what is covered. The godog scenarios at the repo root and the simulators' own scenario code were not touched.

## Fuzz targets (Go native fuzzing)

| Target | Package | Contract |
|---|---|---|
| `FuzzDecodePageAcceptsOnlyPages` | `internal/paging` | `Decode` never panics; an accepted body is one JSON object with an `items` array, a refused one returns nothing; re-encoding what was returned decodes to the same items and cursor. |
| `FuzzWithKeepsTheFilterAndEncodesTheCursor` | `internal/paging` | `With` keeps the caller's filter as a prefix, adds `limit=` exactly once (idempotent), and a cursor decodes back to what was given. |
| `FuzzMessageType` | `internal/sim` | The event tap's `messageType` (CloudEvents structured `type`, legacy `event_type`, binary `ce_type`/`ce-type` header) never panics, always answers a non-empty dotless short type, and follows the documented precedence (checked against an independent restatement). |
| `FuzzShortType`, `FuzzTruncate`, `FuzzGatewayBase` | `internal/sim` | Short type has no dot and is idempotent; `Truncate` is identity within the limit, else the first n bytes plus the marker; `GatewayBase` is `<gateway sans trailing slashes>/<service>`. |
| `FuzzParseLegs`, `FuzzParseWeekday` | `internal/week` | `-legs` parses to exactly the non-blank trimmed names in order (and round-trips) or is refused when it holds none; a weekday is accepted iff it spells a name or an unambiguous 3+ letter prefix. |
| `FuzzReleaseWindowInputs` | `internal/retailday` | Any cutoff text, weekday and durations: no panic; an accepted cutoff is exactly `HH:MM` and lands on that minute, an accepted weekday is `Sun..Sat`, negative durations are refused, the window ends after now. |
| `FuzzCarriesFindsTheRunIDWhereverItIs` | `internal/retailday/dlq` | A dead letter carries a run id iff the id (non-empty) occurs in its value, key or a header value, and not in a header name. |
| `FuzzValidGTINNeverPanics`, `FuzzCleanTextIsCanonical`, `FuzzTruncateRunes`, `FuzzBuildDescriptionFitsProductMaster` | `cmd/seed-products` | GTIN acceptance means 8/12/13/14 ASCII digits with a correct mod-10 check digit; cleaned text is stable and free of control chars and doubled blanks; a description always fits product-master's 200-rune limit and stays clean. |
| `FuzzSlug` | `internal/sim/outbound` | `Slug` never panics on any body; a non-empty slug comes from a JSON object: its `code`, else the last slash-free segment of its `type`. |
| `FuzzIdempotencyKey`, `FuzzDecodeInto`, `FuzzAPIErr`, `FuzzValidText`, `FuzzClip` | `cmd/seed-storefront` | The idempotency key is `seed-sf:` + 40 hex, deterministic, and differs per command; response decoding never panics and its errors name the call; problem slugs lose their `/problems/` prefix; text validation and clipping respect their limits. |

## Properties (pgregory.net/rapid)

| Test | Package | Property |
|---|---|---|
| `TestAllWalkProp`, `TestAllFailureProp` | `internal/paging` | Pagination (empty pages and awkward cursors included): every item once, in order, no gap or duplicate; each request carries the filter and one `limit`; only the first has no cursor; a failing page fails the whole walk and stops asking; a repeated cursor ends the walk at once. |
| `TestSameSetProperties` | `internal/equipjourney` | Two capability lists are the same set exactly when they hold the same members: a rotation or reversal of a list is the same set, one member more or one fewer is another. |
| `TestBarrierProperty` | `internal/equipjourney` | A consumer group has applied the facts a scenario needs exactly when, on every partition the facts touch, its committed offset is above the highest of their offsets: all committed one past is reached, any one partition left on the offset itself is not. |
| `TestEventTapIndexesWhatTheRunProducedProp` | `internal/sim` | After any interleaving of `Track` and recorded messages the tap's counters agree with a brute-force recount: conservation, dead letters split by run id, `Seen(ref, type)` counts only messages after `Track`. |
| `TestPlanProp`, `TestExecuteProp` | `internal/week` | `Plan` accepts exactly the contract-valid configs and returns days x legs in order, on the right weekday, scaled by the weekday profile (floors respected), distinct run ids and seeds, network args only on network runs, pure; `Execute` reports every step once, nothing runs after the first failure (the rest is *skipped*, never silently green) unless `keepGoing`, `OK` only when all passed. |
| `TestReleaseWindowProp` | `internal/retailday` | `ReleaseWindow` answers the earliest allowed-weekday window that has not closed, in any zone: end = cutoff - handling, start = end - budget, wait/remaining are the distances, no earlier window is still open. |
| `TestDeadLetterPartitionsProp`, `TestCounterModelProp` | `internal/retailday/dlq` | Model test of the dead-letter counter against a fake broker: it counts only run-carrying messages appended to `.dlq` partitions after the snapshot (a partition born later counts from offset 0); nothing is known before the snapshot; a second snapshot and an empty run id are refused; it only reads. |
| `TestValidGTINProp` | `cmd/seed-products` | A body plus its GS1 check digit is valid; changing any single digit makes it invalid. |
| `TestSuspendWatchCoversProp` | `internal/sim` | `Covers(t, grace)` is true exactly inside some `[From, To+grace]` (ends included, 1ns either side drawn), checked by a linear scan; `Snapshot` is a copy in recording order. |
| `TestRespOKProp`, `TestCallWithSendsTheContractHeadersProp` | `internal/sim` | `OK` is exactly 2xx; every request carries `Accept`, a JSON `Content-Type` and body only with a body, an `Idempotency-Key` exactly on POST/PATCH (fresh, 32 hex) unless the caller's wins, every extra header, and one statistics entry under `<svc> <METHOD> <route sans method>`. |
| `TestSlugProp`, `TestCallTransientRetriesExactlyTheLagsProp` | `internal/sim/outbound` | A problem document's slug is its code, else the last segment of its type; `callTransient` asks again exactly while the answer is one of the lag refusals (status AND slug), returns the last answer, nil on 2xx and an error naming call/status/slug otherwise. |
| `TestFloorSlugProp`, `TestFindReservationProp` | `internal/sim/floor` | Slug as above; a line gets the reservation order-management names (or none), else the first live reservation of its number, else a released one of its number, never one of another line. |
| `TestNormaliseProp`, `TestDeficitProp` | `internal/sim/inbound` | `normalise` merges, drops non-positive/empty, sorts; idempotent and order-independent, input untouched. `Deficit` lists exactly the SKUs below their start with the difference, sorted; metamorphic: stock back at its start leaves nothing, lowering one SKU by d raises its deficit by d. |
| `TestMessageTypeBinaryHeaderProp` | `internal/sim` | With no type in the body, the FIRST `ce_type`/`ce-type` header gives the short type wherever it sits among other headers; none gives `?`. |
| `TestPlanRefusesEachSingleFaultProp` | `internal/week` | A valid config with exactly one field broken on or just past its bound is refused naming that field; the bound itself is planned. |
| `TestLatestCutoffProp` | `internal/retailday` | A cutoff is found iff there is one; it is the first of the latest HH:MM (compared as minutes), days included; an earlier extra cutoff changes nothing. |
| `TestPurchaseOrderNumberProp`, `TestUniqueProp` | `internal/retailday/link` | The poNumber is `PO-` + the first 16 hex of SHA-256(`<assignmentId>:<releaseNo>`) (vendor-connectivity ADR 0002 A1, the other side derives the same), deterministic, distinct over a universe built to collide under plain concatenation; `Release.PO` agrees; `unique` is the sorted distinct set and leaves its input alone. |

## Model-based coverage (wave 2)

e2e-tests has no `internal/domain` aggregates. Its class-A code is whatever keeps state across calls: the
call statistics, the pollers every actor waits with, the time line of each package, the crew pools, the
dead-letter counter. Each has a rapid model test (one action per public method plus an invariant, illegal
or degenerate inputs included) and a coverage twin `TestXModelPropCoverage` that asserts every action, outcome
and state was reached at the default 100 checks (verified with `-count=300`/`-count=500`, 0 misses).

| Package | Class | What | Test |
|---|---|---|---|
| `internal/paging` | B, D | pagination helpers (`Decode`, `With`, `All`) | wave 1 properties + fuzz |
| `internal/sim` | A | `CallStats` (`Record` incl. a nil receiver, `Failures` capped at 50 with the detail cut at 300 bytes, `Count5xx`, `Lines`; answers are copies) | `TestCallStatsModelProp` + `...Coverage` (states no-failures / failures / capped) |
| `internal/sim` | A (end-state) | `EventTap` (`Track` + recorded messages) | wave 1 `TestEventTapIndexesWhatTheRunProducedProp` (random interleavings, brute-force recount); its Kafka reader loop needs a broker (E) |
| `internal/sim` | B | `SuspendWatch.Covers`/`Snapshot` (`Run` watches the wall clock: not unit-testable without sleeping), `Resp.OK`, `Client.CallWith` headers, `Truncate`, `ShortType`, `GatewayBase`, `messageType` | properties above + wave 1 fuzz |
| `internal/sim/transport` | A | `Timeline` (`Observe`/`Stamp`/`Last`, zones and the zero time), `ManualClock` (`Advance`/`Sleep` on a done context), `await` (bounded poll) | `TestTimelineModelProp`, `TestManualClockModelProp`, `TestAwaitModelProp` + coverage twins |
| `internal/sim/floor` | A | `await` with progress looks (restart the timeout, no sleep; give up after `maxAgain` in a row), crew pools (`acquire`/`free`) and the capped floor findings | `TestFloorAwaitModelProp`, `TestFloorCrewPoolModelProp` + coverage twins |
| `internal/sim/inbound` | A | `callTransient` over `await` on the injected clock (exact status+slug lag retry, default Waits); the staged handover (`trackStaged` tracks each quoted SKU once, `awaitStaged` against the baseline) | `TestInboundCallTransientModelProp`, `TestStagedHandoverModelProp` + coverage twins |
| `internal/sim/inbound` | B | `normalise`, `Deficit` | `TestNormaliseProp`, `TestDeficitProp` |
| `internal/sim/outbound` | B, D | `Slug`, `callTransient` (its `poll` waits on the real clock, so the property bounds it by an hour no run reaches) | `TestSlugProp`, `FuzzSlug`, `TestCallTransientRetriesExactlyTheLagsProp` |
| `internal/retailday/dlq` | A | `Counter` (`Snapshot` once, `DeadLetters` per run id, read-only) | wave 1 `TestCounterModelProp`, now with `TestCounterModelPropCoverage` (snapshot ok / refused on an empty broker / refused twice, before-snapshot, zero and counted, a dead-letter topic born after the snapshot) |
| `internal/retailday`, `internal/retailday/link`, `internal/week`, `cmd/seed-*` | B, D | release window, latest cutoff, poNumber, unique, week plan, seeder parsers | wave 1 + the properties above |
| `internal/sim/{floor,inbound,outbound,shopper,transport}` actors, `internal/retailday/{collect,day,link}` readers and runner | actor over contract fakes | step logic of the simulated roles; their state is the remote services' | example tests against the httptest contract fakes (`fake_*_test.go`); a model of them would be a model of the fleet. Measured by mutation (MUTATION.md) instead |
| contract fakes (`fake_*_test.go`) | E | test code | exercised by the actors' tests |
| module root (godog suite), `cmd/*/main.go` wiring | E | needs a live fleet / wiring | out of scope |

Rapid names: every rapid test contains `Prop` (checked: `grep '^func Test'` over the rapid files), so `make prop` and
the `prop-fuzz` job run them all at 1000 checks.

Hand mutations (applied with `go test -overlay`, the tree untouched; script outside the repo): 32 mutants against
the new properties (at 1000 checks), 31 killed. Survivor: `transport/timeline.go` `if at.IsZero() { return }` in `Observe` is an
equivalent mutant (a zero time is never after the stored line, so it is never recorded either way). A first
`PurchaseOrderNumber` mutant (`[:15] + "0"`) lived against shape/determinism/distinctness alone; the property
now pins the ADR 0002 A1 derivation, and it dies.

### Wave 2 observations (not changed)

- `floor.Floor.finding` counts suppressed findings beyond 50 in `suppress`, but nothing ever reads it: a report
  never says that floor-level findings were dropped (the shopper's findings have the same cap). Reporting it is a
  visible change of the run report: OPEN DECISION for the owner.
- `outbound.poll` waits on the real clock (`time.Now`/`time.After`), while the inbound, floor and transport
  pollers take the injected `Clock`. Its timeout path cannot be tested instantly; the property bounds it instead.
- `transport.Timeline.Observe`'s zero-time guard is redundant (see the equivalent mutant above); kept as
  documentation of intent.

## Not covered, and why

- **Kafka consumers, CloudEvents envelope builders, aggregates, MCP/A2A decoders, value objects**: none exist in this repo (it consumes and produces events as a client; the tap and the DLQ counter *read* them, covered above).
- **The fakes' request decoding** (`internal/sim/shopper/fake_test.go`, the `fake_*_test.go` files): they live in `_test.go` files; a fuzz target there would test test code. Their contracts are exercised through the simulators' own tests.
- **The godog scenarios, `cmd/*/main.go` wiring, the sim actors' step logic**: scenario/flow code needing a live fleet; out of scope by instruction.
- The root package cannot be listed by `go test -list` without running the suite (its `TestMain` starts the scenarios), so `scripts/fuzz-smoke.sh` skips the module root.

## Findings

- **Fixed (pure bug fix, own commit):** `retailday.ReleaseWindow` validated the `HH:MM` cutoff with `fmt.Sscanf("%d:%d")`, which stops at the first unreadable byte: `00:0A` was accepted as `00:00`, `+1:30` / ` 1:30` as `01:30`, despite the error text "is not HH:MM". It now uses `time.Parse("15:04")` with the existing 5-byte guard. Crasher seed: `internal/retailday/testdata/fuzz/FuzzReleaseWindowInputs/0e6ae442a1e0a160`.

## Observations (not changed)

- `sim.EventTap.Track` does not de-duplicate: tracking the same ref twice counts each matching message twice in `Seen`. The property avoids duplicate `Track` calls (behavior left as is).
- `cmd/seed-storefront` idempotency keys hash `json.Marshal(body)`, which folds invalid UTF-8 into U+FFFD, so two bodies differing only in invalid bytes share a key. The seeder only sends valid UTF-8 (fixtures); the fuzz target skips invalid UTF-8.
- `cmd/seed-products` `buildDescription` returns text like `" (1 l)"` for a name that cleans to empty; its only caller drops such products first, so the target skips that input.
- `cmd/seed-storefront` `decodeInto` refuses a JSON object holding a number beyond float64 (`1.8e308`): that is `encoding/json`'s own refusal, and the error still names the call. `FuzzDecodeInto`'s oracle wrongly expected every valid object to decode (PR CI prop-fuzz crash, run 50526170425); the oracle now accepts that refusal when `json.Unmarshal(b, new(any))` also fails (oracle-only fix, seed `cmd/seed-storefront/testdata/fuzz/FuzzDecodeInto/2857bc891d865c0b`, code unchanged).
- `golangci-lint run ./...` reports 43 findings in existing code (errcheck, unused, staticcheck); the repo has no lint config or CI gate and none are in the new files (the count is the same on `develop`).
