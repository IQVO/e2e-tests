# Makefile — the local quality gate for e2e-tests.
#
# Every target below mirrors a sensor in .github/workflows/ci.yml (or, for
# the full-suite targets, the documented local workflow in README.md) so
# an agent or human has one consistent `make check`/`make check-all`
# vocabulary across every repo in the warehouse-systems fleet.
#
# This repo is a pure godog/Gherkin black-box harness (package main,
# TestMain, no buildable non-test package) that drives 11 already-running
# binaries built from FIVE sibling bounded-context repos plus this repo's
# own warehouse-ops-agent build. `go build ./...` is not a meaningful
# check here (always "no packages to build") — `go test -c` is the real
# compile-check equivalent. The full suite (`04-run-tests.sh`) needs the
# whole fleet up (scripts/01-03) and is therefore NOT part of check/
# check-all — see the `up`/`run`/`down` targets for that local workflow.

GO ?= go
FUZZTIME ?= 10s

.PHONY: help fmt fmt-check vet test-compile scripts-sanity compose-config check check-all up run soak warehouse-day seed-products seed-inventory seed-tests provision-storefront provision-storefront-dry-run provision-storefront-verify retail-day retail-day-preflight week week-dry-run required-env-test required-env coverage-manifest-test coverage-manifest journey-examples-test journey-examples scheduling-journey-dry-run down prop fuzz-smoke mutation mutation-full mutation-run

help:
	@echo "e2e-tests — local quality gate (targets mirror .github/workflows/ci.yml)"
	@echo ""
	@echo "  help            Print this list of targets (default target)"
	@echo "  fmt             gofmt -w . — format the tree in place"
	@echo "  fmt-check       Fail if gofmt -l . is non-empty (the CI-style check)"
	@echo "  vet             go vet ./..."
	@echo "  test-compile    go test -c -o /dev/null . — compile-check the godog suite (no run)"
	@echo "  scripts-sanity  bash -n every scripts/*.sh (shell syntax check)"
	@echo "  compose-config  docker compose -f docker-compose.yml config"
	@echo ""
	@echo "  check           FAST bundle: fmt-check vet test-compile scripts-sanity compose-config required-env-test coverage-manifest-test journey-examples-test scheduling-journey-dry-run"
	@echo "  prop            property tests (rapid) at 1000 checks per property"
	@echo "  fuzz-smoke      every Fuzz* target for $(FUZZTIME) each (CI prop-fuzz job; not in check)"
	@echo "  check-all       alias for check — this repo has no local unit-test layer beyond compile-check"
	@echo "  mutation        gremlins per package of MUTATION_FAST_PKGS at its own floor (CI mutation-fast; MUTATION.md)"
	@echo "  mutation-full   also MUTATION_SLOW_PKGS (the actor packages; ~35 min on a runner): mutation-weekly.yml"
	@echo ""
	@echo "  Full black-box suite against a live fleet (see README.md):"
	@echo "  up              scripts/02-up-infra.sh + 01-build.sh + 03-up-services.sh"
	@echo "  run             scripts/04-run-tests.sh — the default godog suite (excludes @soak)"
	@echo "  soak            scripts/06-run-soak.sh — the long-running @soak backlog-ramp scenario"
	@echo "  warehouse-day   scripts/07-run-warehouse-day.sh — simulate a full operating day, KPI + cross-context audit"
	@echo "  seed-products   scripts/08-seed-products.sh — register >= 10,000 real products (real dimensions, weight, handling classes) in product-master, verified"
	@echo "  seed-inventory  scripts/09-seed-inventory.sh — stock the pilot sites with >= 100,000 units of the registered products (bins + stow), verified"
	@echo "  seed-tests      go test the seeders (seed-products, seed-inventory, seed-storefront) against their contract fakes + the warehouse-day site guard, offline"
	@echo ""
	@echo "  Harness-env sensor (scripts/check-required-env.py):"
	@echo "  required-env-test  unit-test the sensor offline (no sibling checkout needed)"
	@echo "  required-env       fail when a binary the harness starts requires a variable env.sh never sets;"
	@echo "                    reads the siblings at REQUIRED_ENV_REF (default origin/develop -- fetch them first)"
	@echo ""
	@echo "  Coverage-inventory sensor (scripts/check-coverage-manifest.py):"
	@echo "  coverage-manifest-test  unit-test the sensor offline (synthetic git trees)"
	@echo "  coverage-manifest       fail when coverage.yaml disagrees with warehouse-infra's application registry"
	@echo "                          or any repo's cmd/ runtimes at origin/develop (siblings under REPOS_ROOT; fetch them first)"
	@echo ""
	@echo "  Storefront (kind cluster via Kong; see docs/storefront-provisioning.md):"
	@echo "  provision-storefront          WRITES: network seed + dictionary check + cmd/seed-storefront, verified; a rerun writes nothing"
	@echo "  provision-storefront-dry-run  the same checks and plans, nothing written"
	@echo "  provision-storefront-verify   read-only: network verify, dictionary check, purchasable/quote/search verify"
	@echo "  retail-day-preflight          read-only: cluster gate + REST checks + Kafka dead-letter snapshot for the three-tier run (docs/adr/0001-retail-day.md)"
	@echo "  week-dry-run                  prints the simulated week's plan (cmd/week); touches nothing"
	@echo "  week                          WRITES: 7 days of warehouse-day + retail-day at weekday volumes; WEEK_ARGS=\"-days 3 -legs warehouse\" (needs the Kafka port-forward of retail-day)"
	@echo "  retail-day                    WRITES: the three-tier day (shoppers -> floor -> dock -> network -> doorstep), judged; RETAIL_DAY_ARGS=\"-start-now\" (needs a Kafka port-forward: docs/retail-day-journey.md)"
	@echo ""
	@echo "  Scheduling journey (features/scheduling_journey.feature, docs/adr/0002-scheduling-journey.md):"
	@echo "  journey-examples-test        unit-test the producer-example gate offline (synthetic specs, a throwaway git repo)"
	@echo "  journey-examples             fail when a producer's origin/develop differs from the examples the journey's assertions are proven against"
	@echo "                               (siblings under REPOS_ROOT; --write re-records: python3 scripts/check-journey-examples.py --write)"
	@echo "  scheduling-journey-dry-run   bind every step of the feature to a definition, offline (E2E_UNIT_ONLY=1): no service, no broker"
	@echo ""
	@echo "  down            scripts/05-down-services.sh — stops only what 'make up' started"

fmt:
	gofmt -w .

fmt-check:
	@files=$$(gofmt -l .); \
	if [ -n "$$files" ]; then \
		echo "gofmt: the following files are not formatted:"; \
		echo "$$files" | sed 's/^/  /'; \
		echo "run 'make fmt' to fix them"; \
		exit 1; \
	fi; \
	echo "gofmt: clean"

vet:
	$(GO) vet ./...

test-compile:
	$(GO) test -c -o /dev/null .

scripts-sanity:
	@for f in scripts/*.sh; do \
		echo "checking $$f"; \
		bash -n "$$f" || exit 1; \
	done

compose-config:
	docker compose -f docker-compose.yml config

# The fast self-correction loop: run this after every change, before committing.
# required-env-test and coverage-manifest-test are offline (synthetic sources /
# git trees); the audits against the real siblings are `make required-env` and
# `make coverage-manifest`, and CI's seed-products-tests job.
check: fmt-check vet test-compile scripts-sanity compose-config required-env-test coverage-manifest-test journey-examples-test scheduling-journey-dry-run

# No separate deeper local gate here (no DB/broker-backed unit tests, and
# the full godog suite needs the whole fleet up — see 'make run').
check-all: check

# --- property-based and fuzz tests (fleet rule property-and-fuzz-testing) ---
# Property tests use pgregory.net/rapid; fuzz tests are native Go `Fuzz*`. Both already run under the
# plain `go test ./internal/... ./cmd/...` of CI (rapid at 100 checks, fuzz on the committed seed corpus);
# these two targets only turn the volume up. Not part of `check`: they take minutes.
prop: ## property tests at 1000 checks per property (only the packages that import rapid)
	GO=$(GO) ./scripts/prop.sh 1000

fuzz-smoke: ## every Fuzz* target for $(FUZZTIME) each (the CI prop-fuzz job and the nightly run this)
	GO=$(GO) ./scripts/fuzz-smoke.sh $(FUZZTIME)

# --- mutation testing (gremlins; .gremlins.yaml, MUTATION.md) ------------------------------------
# One gremlins run per package (a weak package cannot hide behind a strong one), each gated at its OWN
# floor: every entry is <package>:<efficacy floor>:<mutant-coverage floor>, plain numbers strictly below
# what the package scores today (gremlins fails when a value is <= its threshold). gremlins v0.6.0 ignores
# its --threshold-efficacy/--threshold-mcover flags (only a config file gates), so each run gets a copy of
# .gremlins.yaml with that package's floors written in, passed with --config. The list is the single
# source of truth: the CI job mutation-fast runs `make mutation`. Only offline packages: the module root
# (the godog suite, its TestMain needs a live fleet) is never mutated, and the tests that need a broker or
# a cluster are opt-in by environment variable and skip themselves under gremlins.
GREMLINS ?= gremlins
GREMLINS_VERSION ?= v0.6.0
MUTATION_FAST_PKGS ?= \
	./internal/paging:83:99 \
	./internal/equipjourney:82:99 \
	./internal/sim:91:82 \
	./internal/sim/floor:89:85 \
	./internal/sim/inbound:92:91 \
	./internal/sim/transport:91:97 \
	./internal/retailday:89:90 \
	./internal/retailday/dlq:77:65 \
	./internal/retailday/link:82:74 \
	./internal/week:96:65 \
	./cmd/week:99:99
# The actor packages whose runs take 2-5 minutes each on a runner: together with the list above they would
# pass the 30-minute PR budget, so they are gated weekly (mutation-weekly.yml) and by `make mutation-full`.
MUTATION_SLOW_PKGS ?= \
	./internal/sim/outbound:84:81 \
	./internal/sim/shopper:82:90 \
	./internal/retailday/collect:87:96 \
	./internal/retailday/day:77:84

mutation: ## gremlins per package of MUTATION_FAST_PKGS, each at its own floor (CI mutation-fast)
	@$(MAKE) --no-print-directory mutation-run MUTATION_RUN="$(MUTATION_FAST_PKGS)"

mutation-full: ## every offline package: MUTATION_FAST_PKGS + MUTATION_SLOW_PKGS, each at its floor (weekly CI)
	@$(MAKE) --no-print-directory mutation-run MUTATION_RUN="$(MUTATION_FAST_PKGS) $(MUTATION_SLOW_PKGS)"

mutation-run:
	@command -v $(GREMLINS) >/dev/null 2>&1 || { echo "gremlins is not installed: go install github.com/go-gremlins/gremlins/cmd/gremlins@$(GREMLINS_VERSION)"; exit 1; }
	@for e in $(MUTATION_RUN); do \
		pkg=$${e%%:*}; floors=$${e#*:}; eff=$${floors%%:*}; mcov=$${floors#*:}; \
		echo "== gremlins unleash $$pkg (floors: efficacy > $$eff, mutant coverage > $$mcov)"; \
		cfg=$$(mktemp "$${TMPDIR:-/tmp}/gremlins.XXXXXX"); \
		sed -e "s/^    efficacy: .*/    efficacy: $$eff/" -e "s/^    mutant-coverage: .*/    mutant-coverage: $$mcov/" .gremlins.yaml > "$$cfg"; \
		$(GREMLINS) unleash --config "$$cfg" "$$pkg"; rc=$$?; rm -f "$$cfg"; \
		[ $$rc -eq 0 ] || exit 1; \
	done

up:
	bash scripts/02-up-infra.sh
	bash scripts/01-build.sh
	bash scripts/03-up-services.sh

run:
	bash scripts/04-run-tests.sh

soak:
	bash scripts/06-run-soak.sh

warehouse-day:
	bash scripts/07-run-warehouse-day.sh
seed-products:
	bash scripts/08-seed-products.sh

seed-inventory:
	bash scripts/09-seed-inventory.sh

# Storefront provisioning (scripts/10-provision-storefront.sh, docs/storefront-provisioning.md):
# WRITES to the kind cluster through Kong (network tier + storefront tier), idempotent; NOT part of check.
provision-storefront:
	bash scripts/10-provision-storefront.sh

provision-storefront-dry-run:
	bash scripts/10-provision-storefront.sh --dry-run

provision-storefront-verify:
	bash scripts/10-provision-storefront.sh --verify-only

# The retail day (scripts/11-run-retail-day.sh, docs/adr/0001-retail-day.md).
retail-day-preflight:
	bash scripts/11-run-retail-day.sh --preflight

retail-day:
	bash scripts/11-run-retail-day.sh $(RETAIL_DAY_ARGS)

# The simulated week (cmd/week): seven back-to-back days, each a warehouse-day (SIM1) and a retail-day
# (storefront -> network -> AUS3 floor), at the volume of its weekday. WEEK_ARGS="-days 3 -legs warehouse".
week-dry-run:
	$(GO) run ./cmd/week -dry-run $(WEEK_ARGS)

week:
	$(GO) run ./cmd/week $(WEEK_ARGS)

# Offline tests of the seeders (contract fakes; no cluster) and of warehouse-day's site guard
# and order body (httptest fakes), as in CI's seed-products-tests job.
seed-tests:
	$(GO) test ./cmd/seed-products/... ./cmd/seed-inventory/... ./cmd/seed-storefront/... ./cmd/warehouse-day/... ./cmd/retail-day/... ./cmd/week/... ./internal/...

# --- harness-env sensor (scripts/check-required-env.py) --------------------
# Every binary scripts/services.sh and scripts/03-up-services.sh start must declare
# no required environment variable that env.sh never sets (the 2026-11-30 weekly
# run died at boot on HELD_STOCK_EXCEPTIONS_CONSUMER_GROUP and
# PROCESS_FLOW_CONSUMER_GROUP). The declarations live in the sibling services, so
# the audit reads them at REQUIRED_ENV_REF -- origin/develop, the refs the weekly
# E2E Behaviour run builds: `git fetch origin` in every sibling first (CI clones
# them). The registry (binaries, repos, env) comes from the harness's own files.
.PHONY: required-env-test required-env
required-env-test: ## unit-test the harness-env sensor offline (synthetic sources only)
	python3 scripts/test_check_required_env.py

required-env: ## audit env.sh + scripts/services.sh against the siblings at REQUIRED_ENV_REF
	python3 scripts/check-required-env.py --ref $(REQUIRED_ENV_REF)

REQUIRED_ENV_REF ?= origin/develop

down:
	bash scripts/05-down-services.sh

# --- coverage-inventory sensor (scripts/check-coverage-manifest.py) -----------
# coverage.yaml declares every deployed surface of the fleet. The deployed truth is
# warehouse-infra's application registry (terraform/apps.yaml) plus each repo's own
# committed cmd/ tree at origin/develop, so fetch the siblings first; the registry
# needs every application, the console and warehouse-infra
# (`python3 scripts/check-coverage-manifest.py --list-repos`). The 2026-12-05 audit
# found 184 stale rows this way (15 undeployed components missing, every cmd/a2a unlisted).
.PHONY: coverage-manifest-test coverage-manifest
coverage-manifest-test: ## unit-test the coverage-inventory sensor offline (synthetic git trees)
	python3 scripts/check_coverage_manifest_test.py

coverage-manifest: ## fail when coverage.yaml disagrees with the registry or any cmd/ runtime
	python3 scripts/check-coverage-manifest.py --repos-root $(REPOS_ROOT)

REPOS_ROOT ?= $(abspath ..)

# --- agent harness (harness-template v3) -----------------------------------
.PHONY: check-fast guide-lint harness-test
# Fast local gate used by the agent Stop hook (this repo's own quick checks).
check-fast: fmt-check vet

guide-lint: ## lint agent guides: skills load, references resolve, context budget
	python3 scripts/harness/guide_lint.py

harness-test: ## unit-test the agent hooks (pre/post/stop)
	python3 scripts/harness/test_hook.py
	python3 scripts/harness/test_red_issue.py

# --- the scheduling journey (features/scheduling_journey.feature; docs/adr/0002-scheduling-journey.md) --------
# Its assertions on Kafka messages are proven offline against the PRODUCERS' OWN examples, recorded in
# internal/schedjourney/testdata/producer-examples.json. journey-examples keeps that recording equal to the
# producers' origin/develop (a producer merge makes it stale: re-record and read the diff); the dry run binds the
# feature's steps to definitions without a service, a broker or a database.
.PHONY: journey-examples-test journey-examples scheduling-journey-dry-run
journey-examples-test: ## unit-test the producer-example gate offline
	python3 scripts/test_check_journey_examples.py

journey-examples: ## fail when a producer's origin/develop differs from the recorded examples
	python3 scripts/check-journey-examples.py --repos-root $(REPOS_ROOT)

scheduling-journey-dry-run: ## bind every step of scheduling_journey.feature to a definition, offline
	E2E_UNIT_ONLY=1 $(GO) test -run '^TestSchedulingJourney' -count=1 .
