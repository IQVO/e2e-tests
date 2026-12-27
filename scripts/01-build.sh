#!/usr/bin/env bash
# e2e-tests/scripts/01-build.sh
#
# Builds each bounded context's HTTP service binary (cmd/<svc>, the same
# entrypoint each Dockerfile builds — NOT cmd/mcp) straight out of its own
# repo, into e2e-tests/bin/. Native binaries, not containers: this is a
# local full-warehouse-bootstrap harness, not a Kubernetes deploy — that
# job already belongs to warehouse-infra/terraform.
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1091
source "${SCRIPT_DIR}/lib.sh"

log "building 31 service binaries into ${BIN_DIR}"

build_one() {
  local name="$1" repo="$2" cmd_pkg="$3"
  require_repo "$(basename "${repo}")" "${repo}"
  log "go build ${name} (${repo}/cmd/${cmd_pkg})"
  ( cd "${repo}" && CGO_ENABLED=0 go build -o "${BIN_DIR}/${name}" "./cmd/${cmd_pkg}" )
  ok "${name} -> ${BIN_DIR}/${name}"
}

build_one facility     "${FACILITY_REPO}"     facility
build_one inventory    "${INVENTORY_REPO}"    inventory
build_one wes          "${WES_REPO}"          wes
build_one execution    "${FULFILLMENT_REPO}"  execution
build_one workforce    "${WORKFORCE_REPO}"    workforce
# order-management (6th bounded context): cmd/order is its HTTP binary
# package, same cmd/<name> convention as the other five services above.
build_one order        "${ORDER_REPO}"        order
# process-path-management (8th bounded context): cmd/pathmgmt is its HTTP
# binary package.
build_one process-path "${PROCESS_PATH_REPO}" pathmgmt
# labor-performance (7th bounded context): cmd/labor is its HTTP binary
# package. It also has cmd/labor-projector and cmd/labor-reports (the
# analytics data product) which this harness does not build/run --
# out of scope, no consumer of them exists in this harness's own scenarios.
build_one labor         "${LABOR_REPO}"         labor
# network-fulfillment (9th bounded context): cmd/netfulfil is its HTTP
# binary package (poller + read-only REST, ADR 0001). No cmd/mcp exists
# yet in this repo (see its own AGENTS.md "CURRENT STATE"), so there is
# no *-mcp binary to build for it below, unlike the other 6 contexts.
build_one network       "${NETWORK_REPO}"       netfulfil
# product-master (10th bounded context): cmd/api is its only binary (HTTP
# API + outbox relay + the optional legacy importer, its ADR 0003). No
# cmd/mcp, so no *-mcp binary below.
build_one product-master "${PRODUCT_MASTER_REPO}" api
# inbound-receiving: cmd/api is its only binary today (HTTP API, the two
# local-copy consumers and the outbox relay; migrations embedded). It has no
# cmd/mcp yet, so no *-mcp binary below.
build_one inbound-receiving "${INBOUND_REPO}" api
# slotting-optimization: cmd/api is its only binary today (HTTP API, the three
# local-copy consumers and the outbox relay; migrations embedded). It has no
# cmd/mcp yet, so no *-mcp binary below.
build_one slotting-optimization "${SLOTTING_REPO}" api
# returns-processing: cmd/api is its only binary the harness runs (HTTP API,
# the three local-copy consumers and the outbox relay; migrations embedded).
# Its cmd/mcp (read-only ops surface) is not started by this harness.
build_one returns "${RETURNS_REPO}" api
# exception-management: cmd/api is its only binary the harness runs (HTTP
# API, the six fact consumers, the SLA sweep and the outbox relay;
# migrations embedded). Its cmd/mcp is not started by this harness.
build_one exceptions "${EXCEPTIONS_REPO}" api
# network-inventory-planning: cmd/network-inventory-planning is its only
# binary (HTTP :8080 + five Kafka consumers + the outbox relay, all in one
# process, env-gated).
build_one nip           "${NIP_REPO}"           network-inventory-planning
# warehouse-planning: cmd/api is its OLTP HTTP binary (it also has
# cmd/mcp, cmd/planning-projector and cmd/planning-reports, none of which
# this harness runs).
build_one planning      "${WAREHOUSE_PLANNING_REPO}" api
# dock-scheduling: cmd/api is its HTTP binary (REST, the Kafka consumers and an
# in-process outbox relay; migrations embedded). Its projector, reports, sweep and
# mcp binaries are not run by this harness.
build_one dock-scheduling "${DOCK_SCHEDULING_REPO}" api
# yard-management: cmd/api is the REST and consumer process (migrations embedded)
# and cmd/relay the SEPARATE outbox relay: the API never relays, so without the
# relay nothing reaches Kafka. Its projector, reports and mcp are not run here.
build_one yard-management "${YARD_REPO}" api
build_one yard-relay "${YARD_REPO}" relay
# outbound-shipping: cmd/api is its HTTP binary (REST, six consumers and the
# in-process outbox relay). Its cmd/mcp is not run by this harness.
build_one outbound-shipping "${OUTBOUND_SHIPPING_REPO}" api
# equipment-management: cmd/api is its HTTP binary (REST and the in-process outbox relay; migrations
# embedded; no consumer). Its cmd/mcp (read-only) is not run by this harness.
build_one equipment-management "${EQUIPMENT_REPO}" api

# workforce-scheduling: cmd/api is its HTTP binary (REST, the labour plan and attendance consumers, the no-show
# sweeper and the in-process outbox relay; migrations embedded). Its cmd/mcp, scheduling-projector and
# scheduling-reports are not run by this harness.
build_one workforce-scheduling "${WORKFORCE_SCHEDULING_REPO}" api

# The network tier: cmd/api of each (REST, consumers and in-process outbox
# relay; migrations embedded). Their mcp/a2a/projector/reports are not run.
build_one node-topology     "${NODE_TOPOLOGY_REPO}"     api
build_one linehaul          "${LINEHAUL_REPO}"          api
build_one shipping-tracking "${SHIPPING_TRACKING_REPO}" api
build_one last-mile         "${LAST_MILE_REPO}"         api

# The retail order chain: cmd/api of each.
build_one offer-availability "${OFFER_AVAILABILITY_REPO}" api
build_one vendor-connectivity "${VENDOR_CONNECTIVITY_REPO}" api
build_one delivery-promise "${DELIVERY_PROMISE_REPO}" api
build_one order-sourcing "${ORDER_SOURCING_REPO}" api
build_one customer-ordering "${CUSTOMER_ORDERING_REPO}" api

log "building 7 MCP server binaries into ${BIN_DIR} (cmd/mcp — the agentic see-layer)"
build_one facility-mcp     "${FACILITY_REPO}"     mcp
build_one inventory-mcp    "${INVENTORY_REPO}"    mcp
build_one wes-mcp          "${WES_REPO}"          mcp
build_one execution-mcp    "${FULFILLMENT_REPO}"  mcp
build_one workforce-mcp    "${WORKFORCE_REPO}"    mcp
build_one labor-mcp        "${LABOR_REPO}"        mcp
build_one order-mcp        "${ORDER_REPO}"        mcp

log "building warehouse-ops-agent (cmd/agent — the agentic analyze/act layer, T5)"
build_one ops-agent "${OPS_AGENT_REPO}" agent

log "all 39 binaries built"
ls -la "${BIN_DIR}"
