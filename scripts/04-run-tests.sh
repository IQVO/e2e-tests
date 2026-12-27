#!/usr/bin/env bash
# e2e-tests/scripts/04-run-tests.sh
#
# Runs the godog suite (e2e_test.go) against the already-running services
# (scripts/03-up-services.sh). Exports the same base URLs/DB URL the
# scripts use so the Go test binary and the shell agree on where
# everything lives.
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# The consumer groups env.sh names embed a suffix derived per invocation; the fleet this run drives was started
# by scripts/03-up-services.sh with the suffix it recorded, so take that one (an exported value wins).
if [[ -z "${E2E_CONSUMER_GROUP_SUFFIX:-}" && -f "${SCRIPT_DIR}/../run/consumer-group-suffix" ]]; then
  E2E_CONSUMER_GROUP_SUFFIX="$(cat "${SCRIPT_DIR}/../run/consumer-group-suffix")"
  export E2E_CONSUMER_GROUP_SUFFIX
fi
# shellcheck disable=SC1091
source "${SCRIPT_DIR}/lib.sh"

export FACILITY_BASE_URL INVENTORY_BASE_URL WES_BASE_URL FULFILLMENT_BASE_URL WORKFORCE_BASE_URL OPS_AGENT_BASE_URL ORDER_BASE_URL PRODUCT_MASTER_BASE_URL INVENTORY_DB_URL WES_DB_URL FULFILLMENT_DB_URL ORDER_DB_URL
# inbound_receiving.feature: inbound-receiving's URL, and the broker it scans
# for ReceiptClosed / DockAppointmentCompleted / inventory-storage's
# StockReceived (KAFKA_BROKERS is exported below with the transfer vars).
export INBOUND_BASE_URL
# slotting_optimization.feature: slotting-optimization's URL, and the broker it
# scans for SlotPlanApproved and publishes the SiteSkuDemandChanged facts to.
export SLOTTING_BASE_URL
# inter_warehouse_transfer.feature: the two services it adds, NIP's own
# Postgres (read as a fallback until NIP ships GET /v1/transfers/{id}), the
# broker it publishes injected facts to and reads published facts from, and
# the saga's path ids (so the scenario and 03-up-services.sh cannot drift).
export NIP_BASE_URL WAREHOUSE_PLANNING_BASE_URL NIP_DB_URL KAFKA_BROKERS NIP_TRANSFER_PICK_PATH_ID NIP_TRANSFER_DISPATCH_PATH_ID
# returns_exceptions.feature: the two new contexts' URLs (their defaults in
# returns_test.go match env.sh, exported so the shell and the Go binary can
# never drift).
export RETURNS_BASE_URL EXCEPTIONS_BASE_URL
# yard_journey.feature: dock-scheduling, yard-management and outbound-shipping, next to the
# facility-layout, product-master and inbound-receiving URLs exported above (the
# broker it reads is KAFKA_BROKERS, exported with the transfer vars).
export DOCK_SCHEDULING_BASE_URL YARD_BASE_URL OUTBOUND_SHIPPING_BASE_URL
# equipment_journey.feature: equipment-management's URL, and the per-run consumer group of fulfillment-execution's
# facility-layout consumer (the scenario waits for that group's committed offsets to pass the layout facts it
# declared, the lag check before a task is created: a need is derived once, at creation).
export EQUIPMENT_BASE_URL FULFILLMENT_FACILITY_LAYOUT_CONSUMER_GROUP

# scheduling_journey.feature: workforce-scheduling's URL, the broker it reads (KAFKA_BROKERS, exported with the
# transfer vars), the per-run groups of its two consumers (the scenario waits for their committed offsets) and the
# tolerances the service was started with (the scenario's waits are derived from them, never typed twice).
export WORKFORCE_SCHEDULING_BASE_URL WORKFORCE_SCHEDULING_LABOUR_PLAN_CONSUMER_GROUP WORKFORCE_SCHEDULING_ATTENDANCE_CONSUMER_GROUP
export WORKFORCE_SCHEDULING_ATTENDANCE_LATE_GRACE WORKFORCE_SCHEDULING_ATTENDANCE_NO_SHOW_AFTER

# sort_centre.feature and route_offers.feature: the network tier, the port the
# suite serves customer-ordering's ship-to route on, and the consumer groups it
# watches to know a service has read an upstream fact.
export NETWORK_NODE_TOPOLOGY_BASE_URL LINEHAUL_BASE_URL SHIPPING_TRACKING_BASE_URL LAST_MILE_BASE_URL SHIP_TO_STUB_URL
export LINEHAUL_NODE_TOPOLOGY_CONSUMER_GROUP LINEHAUL_SHIPPING_CONSUMER_GROUP ST_AREAS_GROUP LAST_MILE_NODE_TOPOLOGY_CONSUMER_GROUP LAST_MILE_SHIPPING_CONSUMER_GROUP

# delivery_change.feature and disruption.feature: the retail order chain on top of the network tier.
export OFFER_AVAILABILITY_BASE_URL VENDOR_CONNECTIVITY_BASE_URL DELIVERY_PROMISE_BASE_URL ORDER_SOURCING_BASE_URL CUSTOMER_ORDERING_BASE_URL

# The *_DB_URL values above deliberately carry NO password in the URL
# itself (see env.sh's own comment) -- e2e_test.go's dbOpen helper fills
# in each DSN's password explicitly via pgx.ParseConfig +
# stdlib.RegisterConnConfig rather than relying on the process-global
# PGPASSWORD env var, since this one test binary talks to THREE different
# databases with three different passwords in the same process.

log "running e2e suite (godog) against the live services"
cd "${WORKSPACE_ROOT}"
go test -v -run TestMain -timeout 10m "$@" ./...
