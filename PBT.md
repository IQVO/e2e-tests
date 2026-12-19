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
| `FuzzIdempotencyKey`, `FuzzDecodeInto`, `FuzzAPIErr`, `FuzzValidText`, `FuzzClip` | `cmd/seed-storefront` | The idempotency key is `seed-sf:` + 40 hex, deterministic, and differs per command; response decoding never panics and its errors name the call; problem slugs lose their `/problems/` prefix; text validation and clipping respect their limits. |

## Properties (pgregory.net/rapid)

| Test | Package | Property |
|---|---|---|
| `TestAllWalkProp`, `TestAllFailureProp` | `internal/paging` | Pagination (empty pages and awkward cursors included): every item once, in order, no gap or duplicate; each request carries the filter and one `limit`; only the first has no cursor; a failing page fails the whole walk and stops asking; a repeated cursor ends the walk at once. |
| `TestEventTapIndexesWhatTheRunProducedProp` | `internal/sim` | After any interleaving of `Track` and recorded messages the tap's counters agree with a brute-force recount: conservation, dead letters split by run id, `Seen(ref, type)` counts only messages after `Track`. |
| `TestPlanProp`, `TestExecuteProp` | `internal/week` | `Plan` accepts exactly the contract-valid configs and returns days x legs in order, on the right weekday, scaled by the weekday profile (floors respected), distinct run ids and seeds, network args only on network runs, pure; `Execute` reports every step once, nothing runs after the first failure (the rest is *skipped*, never silently green) unless `keepGoing`, `OK` only when all passed. |
| `TestReleaseWindowProp` | `internal/retailday` | `ReleaseWindow` answers the earliest allowed-weekday window that has not closed, in any zone: end = cutoff - handling, start = end - budget, wait/remaining are the distances, no earlier window is still open. |
| `TestDeadLetterPartitionsProp`, `TestCounterModelProp` | `internal/retailday/dlq` | Model test of the dead-letter counter against a fake broker: it counts only run-carrying messages appended to `.dlq` partitions after the snapshot (a partition born later counts from offset 0); nothing is known before the snapshot; a second snapshot and an empty run id are refused; it only reads. |
| `TestValidGTINProp` | `cmd/seed-products` | A body plus its GS1 check digit is valid; changing any single digit makes it invalid. |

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
