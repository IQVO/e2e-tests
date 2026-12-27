# HARNESS.md — e2e-tests

What agent harness this repo has, what each piece runs, and when. Model (from
`warehouse-harness-template`, after Böckeler, "Harness engineering for coding agent users"):
**guides** steer an agent before it acts (feedforward), **sensors** report after it acts (feedback);
each is **computational** (deterministic) or **inferential** (LLM). This repo is a black-box godog
harness over the whole fleet, not a bounded-context service, so it carries none of the Go-service
sensors (coverage gate, arch-test, api-lint, helm); its offline helpers and simulators do carry the
property/fuzz and mutation sensors. Only what is listed below exists here.

harness-template: v4

## Guides (feedforward)

| File | Type | Purpose |
|---|---|---|
| `CLAUDE.md` (`AGENTS.md` is a symlink to it) | computational | Entry point: layout, the three non-negotiables, commands, what CI runs. |
| `.claude/rules/idempotent-suite.md` | computational | Scoped to `features/**` and the step files: the `<run>` token, no table purges, no `>=` assertions. |
| `.claude/rules/harness-infra-and-ci.md` | computational | Scoped to `scripts/*.sh`, `env.sh`, compose, Makefile: per-run consumer groups, the shared broker, CI topology. |
| `.claude/rules/fleet/readme-standard.md` | computational | Fleet README standard (copied from the template). |
| `.claude/skills/*/SKILL.md` | inferential | Add a scenario or service, run the suite locally vs CI, write assertions that can fail. |
| `.claude/agents/*.md` | inferential | `code-review`, `architecture-review`, `domain-review` subagents (template-managed). |
| `.claude/memory/MEMORY.md` | computational | Durable repo heuristics that are not incidents. |
| `INCIDENTS.md` | computational | Fleet incident log: every escape with its fix and the sensor that now guards it. |

## Sensors (feedback)

| Sensor | Where | Lifecycle | Blocking? |
|---|---|---|---|
| `guide-lint` job: `guide_lint.py` (skills load, cited paths and `make` targets exist, context budget), `repo_lint.py` (workflow paths, `needs:`, Dependabot entries, stale owner, placeholders), `test_hook.py`, `test_red_issue.py`, `test_repo_lint.py` | `.github/workflows/ci.yml` | PR + push to develop/main | yes |
| `build-and-vet` job: gofmt check, `go vet ./...`, `go test -c` (compile-check of the godog suite; it is not run) | ci.yml | PR + push | yes |
| `seed-products-tests` job: offline tests of the seeders (`cmd/seed-*`), `cmd/warehouse-day`, `internal/...` against contract fakes; `scripts/test_harvest_fulfilment_products.py` | ci.yml | PR + push | yes |
| Required-environment sensor: `scripts/check-required-env.py` with `scripts/test_check_required_env.py`: every binary the harness starts (read from `scripts/services.sh` and `scripts/03-up-services.sh`, 29 today) must receive every boot-required variable its own `cmd/<pkg>` declares, else `required-env: N gap(s)` and exit 1; `make required-env-test` runs the unit tests offline, `make required-env` audits the sibling services at `REQUIRED_ENV_REF` | ci.yml `seed-products-tests` job (unit tests offline, then the audit against the siblings' develop) | PR + push | yes |
| `scripts-sanity` job: `bash -n scripts/*.sh`, `docker compose config` | ci.yml | PR + push | yes |
| `prop-fuzz` job: `make prop` (rapid properties and model-based tests at 1000 checks) and `make fuzz-smoke` (every `Fuzz*`, 10 s each); `fuzz-nightly.yml` runs each target 5 min (PBT.md) | ci.yml, fuzz-nightly.yml | PR + push; nightly | yes (nightly: scheduled signal) |
| `mutation-fast` job: `make mutation`, gremlins v0.6.0 per package of `MUTATION_FAST_PKGS` at its own efficacy/mutant-coverage floor (`.gremlins.yaml`, MUTATION.md); `make mutation-full` adds the `MUTATION_SLOW_PKGS` actor packages | ci.yml | PR + manual | yes |
| Weekly mutation: `make mutation-full` (every offline package, `MUTATION_FAST_PKGS` + `MUTATION_SLOW_PKGS`, each at its floor) | `.github/workflows/mutation-weekly.yml` | weekly (Sun 04:00 UTC) + manual | scheduled signal; opens/closes a `harness:red` issue via `red_issue.py` |
| E2E Behaviour: `bootstrap-scenario`, `inter-warehouse-transfer-scenario`, `inbound-receiving-scenario`, `slotting-optimization-scenario`, `returns-exceptions-scenario`, `yard-journey-scenario` (real multi-repo checkout, real Kafka and Postgres) | `.github/workflows/e2e-behaviour.yml` | weekly (Mon 07:00 UTC) + manual | scheduled signal; `bootstrap-scenario` opens/closes a `harness:red` issue via `red_issue.py` |
| CodeQL (Go) | `.github/workflows/codeql.yml` | PR, push, weekly | yes |
| The full godog suite (`bash scripts/04-run-tests.sh`, `make run`) | local only | before merging a scenario change | by hand |
| The scheduling journey (`GODOG_TAGS=@scheduling-journey bash scripts/04-run-tests.sh`): a labour plan meets a published roster, a gap is filled by the proposal and a VET, the floor shows up, one associate is a no-show; steps bound offline by `make scheduling-journey-dry-run` (in `make check`), producer examples by `make journey-examples` (CI) | local only (workforce-scheduling is not released) | before merging a change to the contracts it crosses | by hand |
| The equipment journey (`GODOG_TAGS=@equipment-journey bash scripts/04-run-tests.sh`): a level-6 pallet task waits for a reach truck, a cart pick does not | local only | before merging a change to the equipment rule or to the contracts it crosses | by hand |

Local gates: `make check-fast` (fmt-check + vet; the agent Stop hook runs it), `make check` (adds
`go test -c`, script syntax, compose config, `required-env-test`), `make check-all` (= check), `make seed-tests`,
`make required-env` (the boot-required-variable audit against the sibling services),
`make guide-lint`, `make harness-test`, `make prop`, `make fuzz-smoke`, `make mutation`.

## Agent runtime harness

| Piece | Files | Lifecycle |
|---|---|---|
| Guard + feedback hooks | `scripts/harness/hook.py` (`pre` / `post` / `stop`) with adapters `.claude/settings.json`, `.codex/hooks.json`, `.opencode/plugins/harness.ts` | every tool call; end of turn |
| Skills for Codex | `.agents/skills` symlink to `.claude/skills` | on task match |
| Red-sensor loop | `scripts/harness/red_issue.py` in the scheduled bootstrap job and in `mutation-weekly.yml` | weekly |

The hooks block pushes to develop/main, `--no-verify`, force-push, bare `rm -rf` on non-scratch
paths, destructive git, and edits to generated files; after a Go edit they feed gofmt/vet findings
back; the Stop hook runs `make check-fast` when code changed. `HARNESS_OFF=1` disables them.
The `scripts/harness/*.py` files and the three adapters are template-managed copies: change them in
`warehouse-harness-template`, never here.

## Incident protocol

Every failure that was not caught before CI ends with the fix, a sensor or guide that would have
caught it, that sensor rolled out fleet-wide, and a row in [INCIDENTS.md](INCIDENTS.md). A row with
no guard is an open gap and says so.
