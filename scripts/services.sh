#!/usr/bin/env bash
# e2e-tests/scripts/services.sh -- one up_<service> function per bounded-context
# HTTP service: the SINGLE definition of the environment each binary is started
# with. Sourced (after lib.sh) by scripts/03-up-services.sh for the whole
# estate and by every job of .github/workflows/e2e-behaviour.yml for the subset
# that job checks out. Not runnable on its own.
#
# Why one definition: the workflow used to carry its own copy of every
# service's env per job. Each service has since moved to the real-wiring
# standard (DATABASE_URL, KAFKA_BROKERS and every *_CONSUMER_GROUP mandatory,
# no permissive mode) and keeps gaining consumers, so every new mandatory
# variable had to be added in N+1 places and the copies drifted: all five jobs
# of the 2026-11-09 run died at boot on a group env var one copy lacked. A
# service that gains a mandatory variable is now fixed here, once.
#
# Every function logs, starts the binary under scripts/lib.sh's start_service
# (log in ${LOG_DIR}/<name>.log, pid in ${RUN_DIR}/pids) and waits for its
# /healthz. Required env of each service: its cmd/*/config.go on develop.
# shellcheck shell=bash

[[ -n "${BIN_DIR:-}" ]] || { echo "services.sh: source scripts/lib.sh first" >&2; return 1; }
SERVICES_SH_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

up_process_path() {
  log "starting process-path-management on ${PROCESS_PATH_BASE_URL}"
  start_service process-path "${BIN_DIR}/process-path" \
    HTTP_ADDR=":${PROCESS_PATH_HTTP_PORT}" \
    DATABASE_URL="${PROCESS_PATH_DB_URL}" \
    PGPASSWORD="process_path" \
    MIGRATIONS_PATH="${PROCESS_PATH_REPO}/migrations" \
    EVENT_PUBLISHER=kafka \
    KAFKA_BROKERS="${KAFKA_BROKERS}" \
    LOG_LEVEL=info
  wait_for_http "${PROCESS_PATH_BASE_URL}/healthz"
  bash "${SERVICES_SH_DIR}/seed-process-paths.sh"
}

up_facility() {
  log "starting facility-layout on ${FACILITY_BASE_URL}"
  start_service facility "${BIN_DIR}/facility" \
    HTTP_ADDR=":${FACILITY_HTTP_PORT}" \
    DATABASE_URL="${FACILITY_DB_URL}" \
    PGPASSWORD="facility" \
    MIGRATIONS_PATH="${FACILITY_REPO}/migrations" \
    EVENT_PUBLISHER=kafka \
    KAFKA_BROKERS="${KAFKA_BROKERS}" \
    LOG_LEVEL=info
  wait_for_http "${FACILITY_BASE_URL}/healthz"
}

# product-master: cmd/api, migrations embedded in the binary (no
# MIGRATIONS_PATH). SHUTDOWN_DRAIN_DELAY=0 so stop_service's bounded wait is
# not spent idling on the default 5s readiness drain. Its legacy importer
# (LEGACY_IMPORT_CONSUMER_GROUP) is NOT started: it is a one-off migration
# aid, and on a shared broker it would replay the cluster's whole inventory
# history into this local database.
up_product_master() {
  log "starting product-master on ${PRODUCT_MASTER_BASE_URL}"
  start_service product-master "${BIN_DIR}/product-master" \
    HTTP_ADDR=":${PRODUCT_MASTER_HTTP_PORT}" \
    DATABASE_URL="${PRODUCT_MASTER_DB_URL}" \
    PGPASSWORD="product_master" \
    EVENT_PUBLISHER=kafka \
    KAFKA_BROKERS="${KAFKA_BROKERS}" \
    SHUTDOWN_DRAIN_DELAY=0 \
    LOG_LEVEL=info
  wait_for_http "${PRODUCT_MASTER_BASE_URL}/healthz"
}

# inbound-receiving: cmd/api, migrations embedded. Six mandatory consumer
# groups (product, dock door, packaging, dock appointment, visit arrival,
# carton stow); PRODUCT_MODE and DOCK_DOOR_MODE may only be kafka or unset (a
# stale "DOCK_DOOR_MODE=permissive" is a boot error). Its dock-door copy is fed
# by facility-layout's dock slots, its appointment copy by dock-scheduling and
# its arrival copy by yard-management, so a scenario that opens a receipt
# against an appointment needs those three running.
#
# The two GS1 label env vars of ADR 0024 are harness literals, one definition
# here (the scenarios in labels_test.go mirror them and say so):
#   RECEIVING_SITE_GLNS=0614141000012 -- ONE valid 13-digit test GLN (mod-10
#     check digit 2) under the same test company prefix as the SSCCs below; it
#     turns the AI 410 destination rule ON, so a label naming any other GLN is
#     refused as WrongDestination. Unset, the rule would be off and those
#     scenarios could not run.
#   RECEIVER_GS1_COMPANY_PREFIX=0614141 -- the 7-digit test prefix (the same
#     one the chart render test uses as data), so AssignSscc allocates real
#     SSCCs (extension 0 + prefix + serial, e.g. 00614141000000014) instead of
#     answering 409 sscc-prefix-not-configured.
up_inbound_receiving() {
  log "starting inbound-receiving on ${INBOUND_BASE_URL}"
  start_service inbound-receiving "${BIN_DIR}/inbound-receiving" \
    HTTP_ADDR=":${INBOUND_HTTP_PORT}" \
    DATABASE_URL="${INBOUND_DB_URL}" \
    PGPASSWORD="inbound_receiving" \
    EVENT_PUBLISHER=kafka \
    KAFKA_BROKERS="${KAFKA_BROKERS}" \
    PRODUCT_MODE=kafka \
    PRODUCT_CONSUMER_GROUP="${INBOUND_PRODUCT_CONSUMER_GROUP}" \
    DOCK_DOOR_CONSUMER_GROUP="${INBOUND_DOCK_DOOR_CONSUMER_GROUP}" \
    PACKAGING_CONSUMER_GROUP="${INBOUND_PACKAGING_CONSUMER_GROUP}" \
    DOCK_APPOINTMENT_CONSUMER_GROUP="${INBOUND_DOCK_APPOINTMENT_CONSUMER_GROUP}" \
    VISIT_ARRIVAL_CONSUMER_GROUP="${INBOUND_VISIT_ARRIVAL_CONSUMER_GROUP}" \
    CARTON_STOW_CONSUMER_GROUP="${INBOUND_CARTON_STOW_CONSUMER_GROUP}" \
    RECEIVING_SITE_GLNS="0614141000012" \
    RECEIVER_GS1_COMPANY_PREFIX="0614141" \
    OUTBOX_RELAY_INTERVAL="500ms" \
    SHUTDOWN_DRAIN_DELAY=0 \
    LOG_LEVEL=info
  wait_for_http "${INBOUND_BASE_URL}/healthz"
}

# slotting-optimization: cmd/api, migrations embedded. Five always-on local-copy
# consumers (demand, product, layout, relocation, pack level), each with its
# own per-run group. FORWARD_ZONE_CODES stays at its default (FWD).
up_slotting() {
  log "starting slotting-optimization on ${SLOTTING_BASE_URL}"
  start_service slotting-optimization "${BIN_DIR}/slotting-optimization" \
    HTTP_ADDR=":${SLOTTING_HTTP_PORT}" \
    DATABASE_URL="${SLOTTING_DB_URL}" \
    PGPASSWORD="slotting" \
    EVENT_PUBLISHER=kafka \
    KAFKA_BROKERS="${KAFKA_BROKERS}" \
    DEMAND_MODE=kafka \
    DEMAND_CONSUMER_GROUP="${SLOTTING_DEMAND_CONSUMER_GROUP}" \
    PRODUCT_MODE=kafka \
    PRODUCT_CONSUMER_GROUP="${SLOTTING_PRODUCT_CONSUMER_GROUP}" \
    LAYOUT_MODE=kafka \
    LAYOUT_CONSUMER_GROUP="${SLOTTING_LAYOUT_CONSUMER_GROUP}" \
    RELOCATION_MODE=kafka \
    RELOCATION_CONSUMER_GROUP="${SLOTTING_RELOCATION_CONSUMER_GROUP}" \
    PACK_LEVEL_MODE=kafka \
    PACK_LEVEL_CONSUMER_GROUP="${SLOTTING_PACK_LEVEL_CONSUMER_GROUP}" \
    OUTBOX_RELAY_INTERVAL="500ms" \
    SHUTDOWN_DRAIN_DELAY=0 \
    LOG_LEVEL=info
  wait_for_http "${SLOTTING_BASE_URL}/healthz"
}

# returns-processing: cmd/api, migrations embedded. Three mandatory
# local-copy consumer groups. Start it BEFORE inventory-storage so
# warehouse.returns-processing.events exists when its RETURN_LINE consumer
# subscribes.
up_returns() {
  log "starting returns-processing on ${RETURNS_BASE_URL}"
  start_service returns "${BIN_DIR}/returns" \
    HTTP_ADDR=":${RETURNS_HTTP_PORT}" \
    DATABASE_URL="${RETURNS_DB_URL}" \
    PGPASSWORD="returns_processing" \
    KAFKA_BROKERS="${KAFKA_BROKERS}" \
    PRODUCT_CLASSIFICATION_CONSUMER_GROUP="${RETURNS_PRODUCT_CLASSIFICATION_CONSUMER_GROUP}" \
    ORDER_LINES_CONSUMER_GROUP="${RETURNS_ORDER_LINES_CONSUMER_GROUP}" \
    MANIFEST_CONSUMER_GROUP="${RETURNS_MANIFEST_CONSUMER_GROUP}" \
    OUTBOX_RELAY_INTERVAL="500ms" \
    SHUTDOWN_DRAIN_DELAY=0 \
    LOG_LEVEL=info
  wait_for_http "${RETURNS_BASE_URL}/healthz"
}

# inventory-storage: DATABASE_URL, KAFKA_BROKERS, LOCATION_LOOKUP_MODE
# (kafka|http; permissive and unset were removed) and FIVE mandatory
# consumer groups (transfer allocation, product master, inbound receipt,
# return line, task completed), plus the slot-plan group, which the service
# defaults to a FIXED id (inventory-storage-slot-plan) that would join the live
# cluster's group -- always set it per-run. FACILITY_LAYOUT_BASE_URL is only read
# in http mode; it is exported so one word flips the rollback.
up_inventory() {
  log "starting inventory-storage on ${INVENTORY_BASE_URL}"
  start_service inventory "${BIN_DIR}/inventory" \
    HTTP_ADDR=":${INVENTORY_HTTP_PORT}" \
    DATABASE_URL="${INVENTORY_DB_URL}" \
    PGPASSWORD="inventory" \
    MIGRATIONS_PATH="${INVENTORY_REPO}/migrations" \
    EVENT_PUBLISHER=kafka \
    KAFKA_BROKERS="${KAFKA_BROKERS}" \
    LOCATION_LOOKUP_MODE=kafka \
    FACILITY_LAYOUT_BASE_URL="${FACILITY_BASE_URL}" \
    PRODUCT_MASTER_CONSUMER_GROUP="${INVENTORY_PRODUCT_MASTER_CONSUMER_GROUP}" \
    INBOUND_RECEIPT_CONSUMER_GROUP="${INVENTORY_INBOUND_RECEIPT_CONSUMER_GROUP}" \
    RETURN_LINE_CONSUMER_GROUP="${INVENTORY_RETURN_LINE_CONSUMER_GROUP}" \
    TASK_COMPLETED_CONSUMER_GROUP="${INVENTORY_TASK_COMPLETED_CONSUMER_GROUP}" \
    TRANSFER_ALLOCATION_CONSUMER_MODE=kafka \
    TRANSFER_ALLOCATION_CONSUMER_GROUP="${INVENTORY_TRANSFER_CONSUMER_GROUP}" \
    SLOT_PLAN_CONSUMER_GROUP="${INVENTORY_SLOT_PLAN_CONSUMER_GROUP}" \
    COUNT_SHORTFALL_MODE="${INVENTORY_COUNT_SHORTFALL_MODE}" \
    COUNT_BOOKING_MODE="${INVENTORY_COUNT_BOOKING_MODE}" \
    LOG_LEVEL=info
  wait_for_http "${INVENTORY_BASE_URL}/healthz"
}

# wes-work-planning: process-path catalogue from Kafka (process-path-management
# must be up and seeded), product classification and pack-view copies of
# product-master, pick-face replenishment consumer, and the integration-event
# consumer group.
up_wes() {
  log "starting wes-work-planning on ${WES_BASE_URL}"
  start_service wes "${BIN_DIR}/wes" \
    HTTP_ADDR=":${WES_HTTP_PORT}" \
    DATABASE_URL="${WES_DB_URL}" \
    PGPASSWORD="wes" \
    MIGRATIONS_PATH="${WES_REPO}/migrations" \
    EVENT_PUBLISHER=kafka \
    KAFKA_BROKERS="${KAFKA_BROKERS}" \
    KAFKA_CONSUMER_GROUP="${WES_CONSUMER_GROUP}" \
    PRODUCT_CLASSIFICATION_MODE=kafka \
    PRODUCT_CLASSIFICATION_CONSUMER_GROUP="${WES_CLASSIFICATION_CONSUMER_GROUP}" \
    PACK_VIEW_CONSUMER_GROUP="${WES_PACK_VIEW_CONSUMER_GROUP}" \
    REPLENISHMENT_CONSUMER_GROUP="${WES_REPLENISHMENT_CONSUMER_GROUP}" \
    PATH_CATALOGUE_SOURCE=kafka \
    COUNT_MODE="${WES_COUNT_MODE}" \
    COUNT_CONSUMER_GROUP="${WES_COUNT_CONSUMER_GROUP}" \
    PATH_BACKLOG_INTERVAL="${PATH_BACKLOG_INTERVAL}" \
    LOG_LEVEL=info
  wait_for_http "${WES_BASE_URL}/healthz"
}

# equipment-management: cmd/api, migrations embedded, no MIGRATIONS_PATH. It relays its transactional
# outbox in this process to warehouse.equipment-management.events (created by cmd/ensure-topics) and consumes
# nothing, so there is no consumer group to set (its licence feed is not built yet). SHUTDOWN_DRAIN_DELAY=0 so
# stop_service's bounded wait is not spent idling on the default 5s readiness drain.
up_equipment_management() {
  log "starting equipment-management on ${EQUIPMENT_BASE_URL}"
  start_service equipment-management "${BIN_DIR}/equipment-management" \
    HTTP_ADDR=":${EQUIPMENT_HTTP_PORT}" \
    DATABASE_URL="${EQUIPMENT_DB_URL}" \
    PGPASSWORD="equipment_management" \
    KAFKA_BROKERS="${KAFKA_BROKERS}" \
    OUTBOX_RELAY_INTERVAL="500ms" \
    SHUTDOWN_DRAIN_DELAY=0 \
    LOG_LEVEL=info
  wait_for_http "${EQUIPMENT_BASE_URL}/healthz"
}

# fulfillment-execution's main() hardcodes postgres.Migrate(databaseURL,
# "migrations") -- a relative path, unlike the other services which read
# MIGRATIONS_PATH from the environment -- so it must be launched with its CWD
# set to the repo root for that relative path to resolve. Its pack-view group
# must differ from its classification group (both read
# warehouse.product-master.events); INVENTORY_STORAGE_BASE_URL is mandatory
# (a BREAK_CASE task completes through inventory-storage). CLAIM_REQUIRES_CHECKIN
# runs the suite under the production rule (ADR 0071): work is claimed only at
# a checked-in station, so every scenario that claims checks its station in.
# EQUIPMENT_REQUIREMENTS runs the equipment rule (ADR 0072) as env.sh sets it (`on`): the layout and
# equipment copies are filled from warehouse.facility.events and warehouse.equipment-management.events by
# two consumers with per-run groups, a task created from a work release is stamped with the equipment its
# aisle's access profile demands, and a claim is matched against the occupant's equipment grants. With no
# site allow-list the rule is global and stays inert for every journey that never declares an access
# profile. EQUIPMENT_WAIT_GRACE is 1s so the wait sweep (POST /equipment-wait-sweeps) can report a stalled
# task inside a scenario.
up_execution() {
  log "starting fulfillment-execution on ${FULFILLMENT_BASE_URL}"
  start_service_in execution "${FULFILLMENT_REPO}" "${BIN_DIR}/execution" \
    HTTP_ADDR=":${FULFILLMENT_HTTP_PORT}" \
    DATABASE_URL="${FULFILLMENT_DB_URL}" \
    PGPASSWORD="fulfillment" \
    EVENT_PUBLISHER=kafka \
    CLAIM_REQUIRES_CHECKIN=true \
    KAFKA_BROKERS="${KAFKA_BROKERS}" \
    WORK_RELEASED_CONSUMER_GROUP="${FULFILLMENT_CONSUMER_GROUP}" \
    PRODUCT_CLASSIFICATION_MODE=kafka \
    PRODUCT_CLASSIFICATION_CONSUMER_GROUP="${FULFILLMENT_CLASSIFICATION_CONSUMER_GROUP}" \
    PACK_VIEW_CONSUMER_GROUP="${FULFILLMENT_PACK_VIEW_CONSUMER_GROUP}" \
    TASK_INTERLEAVING_CONSUMER_GROUP="${FULFILLMENT_TASK_INTERLEAVING_CONSUMER_GROUP}" \
    INVENTORY_STORAGE_BASE_URL="${INVENTORY_BASE_URL}" \
    PATH_CATALOGUE_SOURCE=kafka \
    EQUIPMENT_REQUIREMENTS="${FULFILLMENT_EQUIPMENT_REQUIREMENTS}" \
    COUNT_TASKS_MODE="${FULFILLMENT_COUNT_TASKS_MODE}" \
    EQUIPMENT_WAIT_GRACE="${FULFILLMENT_EQUIPMENT_WAIT_GRACE}" \
    FACILITY_LAYOUT_CONSUMER_GROUP="${FULFILLMENT_FACILITY_LAYOUT_CONSUMER_GROUP}" \
    EQUIPMENT_CONSUMER_GROUP="${FULFILLMENT_EQUIPMENT_CONSUMER_GROUP}" \
    LOG_LEVEL=info
  wait_for_http "${FULFILLMENT_BASE_URL}/healthz"
}

# labor-performance: a pure Kafka consumer of fulfillment-execution's
# TaskCompleted (no EVENT_PUBLISHER flag at all).
up_labor() {
  log "starting labor-performance on ${LABOR_BASE_URL}"
  start_service labor "${BIN_DIR}/labor" \
    HTTP_ADDR=":${LABOR_HTTP_PORT}" \
    DATABASE_URL="${LABOR_DB_URL}" \
    PGPASSWORD="labor" \
    MIGRATIONS_PATH="${LABOR_REPO}/migrations" \
    KAFKA_BROKERS="${KAFKA_BROKERS}" \
    KAFKA_CONSUMER_GROUP="${LABOR_CONSUMER_GROUP}" \
    LOG_LEVEL=info
  wait_for_http "${LABOR_BASE_URL}/healthz"
}

# workforce-management: PATH_CATALOGUE_SOURCE=file is REJECTED at boot (the
# catalogue is replayed from process-path-management's topic, so that service
# must be up and seeded before it commits a shift plan).
up_workforce() {
  log "starting workforce-management on ${WORKFORCE_BASE_URL}"
  start_service workforce "${BIN_DIR}/workforce" \
    HTTP_ADDR=":${WORKFORCE_HTTP_PORT}" \
    DATABASE_URL="${WORKFORCE_DB_URL}" \
    PGPASSWORD="workforce" \
    MIGRATIONS_PATH="${WORKFORCE_REPO}/migrations" \
    EVENT_PUBLISHER=kafka \
    KAFKA_BROKERS="${KAFKA_BROKERS}" \
    PATH_CATALOGUE_SOURCE=kafka \
    INSTALLED_CAPACITY_MODE=http \
    FULFILLMENT_EXECUTION_BASE_URL="${FULFILLMENT_BASE_URL}" \
    LABOUR_PLAN_CONSUMER_GROUP="${WORKFORCE_LABOUR_PLAN_CONSUMER_GROUP}" \
    PATH_HEADCOUNT_INTERVAL="${PATH_HEADCOUNT_INTERVAL}" \
    MOVE_RECOMMENDATIONS_ENABLED="${MOVE_RECOMMENDATIONS_ENABLED}" \
    LOG_LEVEL=info
  wait_for_http "${WORKFORCE_BASE_URL}/healthz"
}

# order-management: calls inventory-storage over HTTP (synchronous
# allocation), reads a local classification copy and publishes
# OrderAllocated / OrderPartiallyAllocated, which wes-work-planning turns into
# a work unit. No WES_WORK_PLANNING_BASE_URL: the HTTP release path is gone.
up_order() {
  log "starting order-management on ${ORDER_BASE_URL}"
  start_service order "${BIN_DIR}/order" \
    HTTP_ADDR=":${ORDER_HTTP_PORT}" \
    DATABASE_URL="${ORDER_DB_URL}" \
    PGPASSWORD="order" \
    MIGRATIONS_PATH="${ORDER_REPO}/migrations" \
    EVENT_PUBLISHER=kafka \
    KAFKA_BROKERS="${KAFKA_BROKERS}" \
    PATH_CATALOGUE_SOURCE=kafka \
    INVENTORY_STORAGE_MODE=http \
    INVENTORY_STORAGE_BASE_URL="${INVENTORY_BASE_URL}" \
    PRODUCT_CLASSIFICATION_MODE=kafka \
    PRODUCT_CLASSIFICATION_CONSUMER_GROUP="${ORDER_CLASSIFICATION_CONSUMER_GROUP}" \
    LOG_LEVEL=info
  wait_for_http "${ORDER_BASE_URL}/healthz"
}

# network-fulfillment: the anti-corruption layer to the external retail
# network. NETWORK_MODE stays at its default (stub): the harness must never
# need real network credentials. Inbound demand arrives ONLY via
# NETWORK_SEED_FILE; PRODUCT_TRANSLATION_FILE is the ACL dictionary.
# KAFKA_BROKERS is mandatory at boot (the real-wiring rule: events leave through
# the transactional outbox and its relay even in stub mode, and the
# capability-offer caches are always-on consumers); unset, the service exits
# before binding.
up_network() {
  log "starting network-fulfillment on ${NETWORK_BASE_URL}"
  start_service network "${BIN_DIR}/network" \
    PORT="${NETWORK_HTTP_PORT}" \
    DATABASE_URL="${NETWORK_DB_URL}" \
    PGPASSWORD="network" \
    MIGRATIONS_PATH="${NETWORK_REPO}/migrations" \
    KAFKA_BROKERS="${KAFKA_BROKERS}" \
    ORDER_MANAGEMENT_URL="${ORDER_BASE_URL}" \
    PRODUCT_TRANSLATION_FILE="${NETWORK_PRODUCT_TRANSLATION_FILE}" \
    NETWORK_SEED_FILE="${NETWORK_SEED_FILE}" \
    POLL_INTERVAL="5s" \
    SWEEP_INTERVAL="30s" \
    LOG_LEVEL=info
  wait_for_http "${NETWORK_BASE_URL}/healthz"
}

# warehouse-planning: producer of CapacityPlanPublished. Every consumer group
# is mandatory (labor capacity, storage capacity, order demand, dock
# appointment, observed capacity, labour standards, process flows) plus the one
# DEMAND_SITE_ID the consumed orders and task completions are attributed to.
up_planning() {
  log "starting warehouse-planning on ${WAREHOUSE_PLANNING_BASE_URL}"
  start_service planning "${BIN_DIR}/planning" \
    HTTP_ADDR=":${WAREHOUSE_PLANNING_HTTP_PORT}" \
    DATABASE_URL="${WAREHOUSE_PLANNING_DB_URL}" \
    PGPASSWORD="planning" \
    MIGRATIONS_PATH="${WAREHOUSE_PLANNING_REPO}/internal/adapters/outbound/postgres/migrations" \
    EVENT_PUBLISHER=kafka \
    KAFKA_BROKERS="${KAFKA_BROKERS}" \
    LABOR_CAPACITY_CONSUMER_GROUP="${WAREHOUSE_PLANNING_LABOR_CONSUMER_GROUP}" \
    STORAGE_CAPACITY_CONSUMER_GROUP="${WAREHOUSE_PLANNING_STORAGE_CONSUMER_GROUP}" \
    DEMAND_CONSUMER_GROUP="${WAREHOUSE_PLANNING_DEMAND_CONSUMER_GROUP}" \
    DOCK_APPOINTMENT_CONSUMER_GROUP="${WAREHOUSE_PLANNING_DOCK_APPOINTMENT_CONSUMER_GROUP}" \
    OBSERVED_CAPACITY_CONSUMER_GROUP="${WAREHOUSE_PLANNING_OBSERVED_CAPACITY_CONSUMER_GROUP}" \
    LABOR_STANDARD_CONSUMER_GROUP="${WAREHOUSE_PLANNING_LABOR_STANDARD_CONSUMER_GROUP}" \
    PROCESS_FLOW_CONSUMER_GROUP="${WAREHOUSE_PLANNING_PROCESS_FLOW_CONSUMER_GROUP}" \
    SCHEDULED_SHIFT_CONSUMER_GROUP="${WAREHOUSE_PLANNING_SCHEDULED_SHIFT_CONSUMER_GROUP}" \
    DEMAND_SITE_ID="${WAREHOUSE_PLANNING_DEMAND_SITE_ID}" \
    PATH_BACKLOG_CONSUMER_GROUP="${WAREHOUSE_PLANNING_PATH_BACKLOG_CONSUMER_GROUP}" \
    PATH_HEADCOUNT_CONSUMER_GROUP="${WAREHOUSE_PLANNING_PATH_HEADCOUNT_CONSUMER_GROUP}" \
    SHIFT_PROJECTION_INTERVAL="${SHIFT_PROJECTION_INTERVAL}" \
    SHIFT_PROJECTION_BACKLOG_INTERVAL="${SHIFT_PROJECTION_BACKLOG_INTERVAL}" \
    SHIFT_PROJECTION_HEADCOUNT_INTERVAL="${SHIFT_PROJECTION_HEADCOUNT_INTERVAL}" \
    SHIFT_PROJECTION_PLAN_RATE_FALLBACK=true \
    OUTBOX_RELAY_INTERVAL="500ms" \
    LOG_LEVEL=info
  wait_for_http "${WAREHOUSE_PLANNING_BASE_URL}/healthz"
}

# workforce-scheduling: cmd/api, migrations embedded (no MIGRATIONS_PATH), outbox relayed in-process to
# warehouse.workforce-scheduling.events. Its two consumers are off unless their group is set (README of the
# service, ADR 0014 and 0016): LABOUR_PLAN_CONSUMER_GROUP feeds the coverage from warehouse-planning's
# LabourPlanCommitted, ATTENDANCE_CONSUMER_GROUP feeds the adherence from workforce-management's
# AssociateShiftStarted/Ended and is also the switch of the no-show judgement and its sweeper. The tolerances
# are minutes here (env.sh) so the journey does not wait an hour for a no show. SHUTDOWN_DRAIN_DELAY=0 so
# stop_service's bounded wait is not spent on the readiness drain.
up_workforce_scheduling() {
  log "starting workforce-scheduling on ${WORKFORCE_SCHEDULING_BASE_URL}"
  start_service workforce-scheduling "${BIN_DIR}/workforce-scheduling" \
    HTTP_ADDR=":${WORKFORCE_SCHEDULING_HTTP_PORT}" \
    DATABASE_URL="${WORKFORCE_SCHEDULING_DB_URL}" \
    PGPASSWORD="workforce_scheduling" \
    KAFKA_BROKERS="${KAFKA_BROKERS}" \
    LABOUR_PLAN_CONSUMER_GROUP="${WORKFORCE_SCHEDULING_LABOUR_PLAN_CONSUMER_GROUP}" \
    ATTENDANCE_CONSUMER_GROUP="${WORKFORCE_SCHEDULING_ATTENDANCE_CONSUMER_GROUP}" \
    ATTENDANCE_LATE_GRACE="${WORKFORCE_SCHEDULING_ATTENDANCE_LATE_GRACE}" \
    ATTENDANCE_NO_SHOW_AFTER="${WORKFORCE_SCHEDULING_ATTENDANCE_NO_SHOW_AFTER}" \
    ATTENDANCE_SWEEP_INTERVAL="${WORKFORCE_SCHEDULING_ATTENDANCE_SWEEP_INTERVAL}" \
    OUTBOX_RELAY_INTERVAL="500ms" \
    SHUTDOWN_DRAIN_DELAY=0 \
    LOG_LEVEL=info
  wait_for_http "${WORKFORCE_SCHEDULING_BASE_URL}/healthz"
}

# network-inventory-planning: Kafka + its own Postgres, no HTTP out. Each
# consumer group env var is its own on-switch (no defaults) and the pack-level
# group is mandatory once KAFKA_BROKERS is set. OUTBOX_RELAY_ENABLED turns on
# the relay that drains approvals / work demands. TRANSFER_PICK_PATH_ID has no
# default (unset => approve answers 503 config-incomplete).
up_nip() {
  log "starting network-inventory-planning on ${NIP_BASE_URL}"
  start_service nip "${BIN_DIR}/nip" \
    HTTP_ADDR=":${NIP_HTTP_PORT}" \
    DATABASE_URL="${NIP_DB_URL}" \
    PGPASSWORD="nip" \
    MIGRATIONS_PATH="${NIP_REPO}/internal/adapters/outbound/postgres/migrations" \
    KAFKA_BROKERS="${KAFKA_BROKERS}" \
    SITE_CAPABILITY_CONSUMER_GROUP="${NIP_CAPABILITY_CONSUMER_GROUP}" \
    SITE_SKU_DEMAND_CONSUMER_GROUP="${NIP_DEMAND_CONSUMER_GROUP}" \
    CAPACITY_PLAN_CONSUMER_GROUP="${NIP_CAPACITY_PLAN_CONSUMER_GROUP}" \
    TRANSFER_REPLY_CONSUMER_GROUP="${NIP_TRANSFER_REPLY_CONSUMER_GROUP}" \
    TRANSFER_FACT_CONSUMER_GROUP="${NIP_TRANSFER_FACT_CONSUMER_GROUP}" \
    PACK_LEVEL_CONSUMER_GROUP="${NIP_PACK_LEVEL_CONSUMER_GROUP}" \
    OUTBOX_RELAY_ENABLED=true \
    TRANSFER_PICK_PATH_ID="${NIP_TRANSFER_PICK_PATH_ID}" \
    TRANSFER_DISPATCH_PATH_ID="${NIP_TRANSFER_DISPATCH_PATH_ID}" \
    PLANNING_MAX_STALENESS="${NIP_PLANNING_MAX_STALENESS}" \
    LOG_LEVEL=info
  wait_for_http "${NIP_BASE_URL}/healthz"
}

# exception-management: cmd/api, migrations embedded. TWELVE mandatory fact
# consumer groups (fulfillment, work planning, network fulfillment, order
# correlation, inventory, held stock, returns, carton discrepancy, yard
# management, dock scheduling, outbound shipping, asrs control), all per-run.
# asrs-control is not started here: that consumer holds its group join until
# its topic exists (topic wait, the service's ADR 0021) and never touches
# /readyz, so only the group id matters for boot. The held-stock
# group reads the SAME topic as the inventory group under its own offsets (its
# ADR 0012). SLA_SWEEP_INTERVAL stays at its 1m default (escalation is not
# under test). Started LAST: it watches facts from nearly every other context.
up_exceptions() {
  log "starting exception-management on ${EXCEPTIONS_BASE_URL}"
  start_service exceptions "${BIN_DIR}/exceptions" \
    HTTP_ADDR=":${EXCEPTIONS_HTTP_PORT}" \
    DATABASE_URL="${EXCEPTIONS_DB_URL}" \
    PGPASSWORD="exception_management" \
    KAFKA_BROKERS="${KAFKA_BROKERS}" \
    FULFILLMENT_EXCEPTIONS_CONSUMER_GROUP="${EXCEPTIONS_FULFILLMENT_CONSUMER_GROUP}" \
    WORK_PLANNING_EXCEPTIONS_CONSUMER_GROUP="${EXCEPTIONS_WORK_PLANNING_CONSUMER_GROUP}" \
    NETWORK_FULFILLMENT_EXCEPTIONS_CONSUMER_GROUP="${EXCEPTIONS_NETWORK_FULFILLMENT_CONSUMER_GROUP}" \
    ORDER_CORRELATION_CONSUMER_GROUP="${EXCEPTIONS_ORDER_CORRELATION_CONSUMER_GROUP}" \
    INVENTORY_EXCEPTIONS_CONSUMER_GROUP="${EXCEPTIONS_INVENTORY_CONSUMER_GROUP}" \
    HELD_STOCK_EXCEPTIONS_CONSUMER_GROUP="${EXCEPTIONS_HELD_STOCK_CONSUMER_GROUP}" \
    RETURNS_EXCEPTIONS_CONSUMER_GROUP="${EXCEPTIONS_RETURNS_CONSUMER_GROUP}" \
    CARTON_DISCREPANCY_CONSUMER_GROUP="${EXCEPTIONS_CARTON_DISCREPANCY_CONSUMER_GROUP}" \
    YARD_MANAGEMENT_EXCEPTIONS_CONSUMER_GROUP="${EXCEPTIONS_YARD_MANAGEMENT_CONSUMER_GROUP}" \
    DOCK_SCHEDULING_EXCEPTIONS_CONSUMER_GROUP="${EXCEPTIONS_DOCK_SCHEDULING_CONSUMER_GROUP}" \
    OUTBOUND_SHIPPING_EXCEPTIONS_CONSUMER_GROUP="${EXCEPTIONS_OUTBOUND_SHIPPING_CONSUMER_GROUP}" \
    ASRS_CONTROL_EXCEPTIONS_CONSUMER_GROUP="${EXCEPTIONS_ASRS_CONTROL_CONSUMER_GROUP}" \
    OUTBOX_RELAY_INTERVAL="500ms" \
    SHUTDOWN_DRAIN_DELAY=0 \
    LOG_LEVEL=info
  wait_for_http "${EXCEPTIONS_BASE_URL}/healthz"
}

# dock-scheduling: cmd/api, migrations embedded. It OWNS the appointment
# writes since inbound-receiving ADR 0019 (book, reschedule, cancel). FOUR
# mandatory consumer groups (yard-management facts, facility-layout dock slots
# and operating hours, inbound-receiving's ASN, process-path-management's
# cut-off times). The transactional-outbox relay runs in this process (its
# cmd/relay is the same loop as a stand-alone binary), so there is no second
# worker to start. DOCK_LEGACY_IMPORT_CONSUMER_GROUP stays unset: that is the
# strangler stage A importer and would replay a shared broker's history.
up_dock_scheduling() {
  log "starting dock-scheduling on ${DOCK_SCHEDULING_BASE_URL}"
  start_service dock-scheduling "${BIN_DIR}/dock-scheduling" \
    HTTP_ADDR=":${DOCK_SCHEDULING_HTTP_PORT}" \
    DATABASE_URL="${DOCK_SCHEDULING_DB_URL}" \
    PGPASSWORD="dock_scheduling" \
    KAFKA_BROKERS="${KAFKA_BROKERS}" \
    YARD_CONSUMER_GROUP="${DOCK_YARD_CONSUMER_GROUP}" \
    FACILITY_CONSUMER_GROUP="${DOCK_FACILITY_CONSUMER_GROUP}" \
    ASN_CONSUMER_GROUP="${DOCK_ASN_CONSUMER_GROUP}" \
    CPT_CONSUMER_GROUP="${DOCK_CPT_CONSUMER_GROUP}" \
    OUTBOX_RELAY_INTERVAL="500ms" \
    SHUTDOWN_DRAIN_DELAY=0 \
    LOG_LEVEL=info
  wait_for_http "${DOCK_SCHEDULING_BASE_URL}/healthz"
}

# yard-management: cmd/api, migrations embedded. THREE mandatory consumer
# groups (dock-scheduling's appointments, facility-layout, inbound-receiving's
# ReceiptClosed, which drives the auto-complete of the unload). Unlike
# dock-scheduling its outbox relay is a SEPARATE binary (up_yard_management_relay,
# its own Deployment in the chart): without it VisitCheckedIn and every other
# yard fact stays in the outbox.
up_yard_management() {
  log "starting yard-management on ${YARD_BASE_URL}"
  start_service yard-management "${BIN_DIR}/yard-management" \
    HTTP_ADDR=":${YARD_HTTP_PORT}" \
    DATABASE_URL="${YARD_DB_URL}" \
    PGPASSWORD="yard_management" \
    KAFKA_BROKERS="${KAFKA_BROKERS}" \
    DOCK_SCHEDULING_CONSUMER_GROUP="${YARD_DOCK_CONSUMER_GROUP}" \
    FACILITY_CONSUMER_GROUP="${YARD_FACILITY_CONSUMER_GROUP}" \
    INBOUND_RECEIVING_CONSUMER_GROUP="${YARD_INBOUND_CONSUMER_GROUP}" \
    SHUTDOWN_DRAIN_DELAY=0 \
    LOG_LEVEL=info
  wait_for_http "${YARD_BASE_URL}/healthz"
}

# yard-management's outbox relay worker. It serves /healthz on RELAY_HEALTH_ADDR
# (default :8081, which is facility-layout's port here, hence its own).
# Started AFTER the API: the API owns the (embedded) migrations of the outbox
# table the relay drains.
up_yard_management_relay() {
  log "starting yard-management outbox relay on ${YARD_RELAY_BASE_URL}"
  start_service yard-relay "${BIN_DIR}/yard-relay" \
    DATABASE_URL="${YARD_DB_URL}" \
    PGPASSWORD="yard_management" \
    KAFKA_BROKERS="${KAFKA_BROKERS}" \
    OUTBOX_POLL_INTERVAL="500ms" \
    RELAY_HEALTH_ADDR=":${YARD_RELAY_HEALTH_PORT}" \
    LOG_LEVEL=info
  wait_for_http "${YARD_RELAY_BASE_URL}/healthz"
}

# outbound-shipping: cmd/api, migrations embedded. SIX mandatory consumer groups
# (fulfillment-execution, dock-scheduling, yard-management, CPT schedules,
# facility-layout, analytics), all per-run. The outbox relay runs in this
# process (it publishes warehouse.outbound-shipping.events and .analytics, both
# pre-created by cmd/ensure-topics). The listen address variable is ADDR, not
# HTTP_ADDR.
up_outbound_shipping() {
  log "starting outbound-shipping on ${OUTBOUND_SHIPPING_BASE_URL}"
  start_service outbound-shipping "${BIN_DIR}/outbound-shipping" \
    ADDR=":${OUTBOUND_SHIPPING_HTTP_PORT}" \
    DATABASE_URL="${OUTBOUND_SHIPPING_DB_URL}" \
    PGPASSWORD="outbound_shipping" \
    KAFKA_BROKERS="${KAFKA_BROKERS}" \
    FULFILLMENT_CONSUMER_GROUP="${OUTBOUND_FULFILLMENT_CONSUMER_GROUP}" \
    DOCK_CONSUMER_GROUP="${OUTBOUND_DOCK_CONSUMER_GROUP}" \
    YARD_CONSUMER_GROUP="${OUTBOUND_YARD_CONSUMER_GROUP}" \
    CPT_CONSUMER_GROUP="${OUTBOUND_CPT_CONSUMER_GROUP}" \
    LAYOUT_CONSUMER_GROUP="${OUTBOUND_LAYOUT_CONSUMER_GROUP}" \
    ANALYTICS_CONSUMER_GROUP="${OUTBOUND_ANALYTICS_CONSUMER_GROUP}" \
    PRODUCT_CONSUMER_GROUP="${OUTBOUND_PRODUCT_CONSUMER_GROUP}" \
    SHIPPER_GS1_COMPANY_PREFIX="${SHIPPER_GS1_COMPANY_PREFIX}" \
    OUTBOX_INTERVAL_MS=250 \
    LOG_LEVEL=info
  wait_for_http "${OUTBOUND_SHIPPING_BASE_URL}/healthz"
}

# The network tier (features/sort_centre.feature, route_offers.feature). All
# four embed their migrations and relay their own outbox.

up_node_topology() {
  log "starting node-topology on ${NETWORK_NODE_TOPOLOGY_BASE_URL}"
  start_service node-topology "${BIN_DIR}/node-topology" \
    HTTP_ADDR=":${NODE_TOPOLOGY_HTTP_PORT}" \
    KAFKA_BROKERS="${KAFKA_BROKERS}" \
    DATABASE_URL="${NODE_TOPOLOGY_DB_URL}" \
    PGPASSWORD="node_topology" \
    OUTBOX_RELAY_INTERVAL="500ms" \
    SHUTDOWN_DRAIN_DELAY=0 \
    LOG_LEVEL=info
  wait_for_http "${NETWORK_NODE_TOPOLOGY_BASE_URL}/healthz"
}

# linehaul-transportation: GENERATE_INTERVAL is how often the departure horizon
# rolls (default 1h); a scenario needs the departures of a lane schedule it has
# just defined, so it rolls every 2s here.

up_linehaul() {
  log "starting linehaul-transportation on ${LINEHAUL_BASE_URL}"
  start_service linehaul "${BIN_DIR}/linehaul" \
    HTTP_ADDR=":${LINEHAUL_HTTP_PORT}" \
    KAFKA_BROKERS="${KAFKA_BROKERS}" \
    DATABASE_URL="${LINEHAUL_DB_URL}" \
    PGPASSWORD="linehaul" \
    NODE_TOPOLOGY_CONSUMER_GROUP="${LINEHAUL_NODE_TOPOLOGY_CONSUMER_GROUP}" \
    ORDER_SOURCING_CONSUMER_GROUP="${LINEHAUL_ORDER_SOURCING_CONSUMER_GROUP}" \
    SHIPPING_AND_TRACKING_CONSUMER_GROUP="${LINEHAUL_SHIPPING_CONSUMER_GROUP}" \
    GENERATE_INTERVAL="2s" \
    OUTBOX_RELAY_INTERVAL="500ms" \
    SHUTDOWN_DRAIN_DELAY=0 \
    LOG_LEVEL=info
  wait_for_http "${LINEHAUL_BASE_URL}/healthz"
}

# shipping-and-tracking: the two secrets seal the ship-to snapshot and key the
# stop identity. They are random per start (no literal in this repository); the
# scenarios never read a label back after a restart.

up_shipping_tracking() {
  log "starting shipping-and-tracking on ${SHIPPING_TRACKING_BASE_URL}"
  start_service shipping-tracking "${BIN_DIR}/shipping-tracking" \
    HTTP_ADDR=":${SHIPPING_TRACKING_HTTP_PORT}" \
    KAFKA_BROKERS="${KAFKA_BROKERS}" \
    DATABASE_URL="${SHIPPING_TRACKING_DB_URL}" \
    PGPASSWORD="shipping_tracking" \
    EVENT_PUBLISHER=kafka \
    VENDOR_CONSUMER_GROUP="${ST_VENDOR_CONSUMER_GROUP}" \
    LINEHAUL_CONSUMER_GROUP="${ST_LINEHAUL_CONSUMER_GROUP}" \
    LASTMILE_CONSUMER_GROUP="${ST_LASTMILE_CONSUMER_GROUP}" \
    CATALOG_CONSUMER_GROUP="${ST_CATALOG_CONSUMER_GROUP}" \
    ST_AREAS_CONSUMER_GROUP="${ST_AREAS_GROUP}" \
    CUSTOMER_ORDERING_URL="${SHIP_TO_STUB_URL}" \
    SHIP_TO_ENCRYPTION_KEY="$(openssl rand -base64 32)" \
    STOP_KEY_SECRET="$(openssl rand -hex 16)" \
    OUTBOX_RELAY_INTERVAL="500ms" \
    SHUTDOWN_DRAIN_DELAY=0 \
    LOG_LEVEL=info
  wait_for_http "${SHIPPING_TRACKING_BASE_URL}/healthz"
}

up_last_mile() {
  log "starting last-mile-delivery on ${LAST_MILE_BASE_URL}"
  start_service last-mile "${BIN_DIR}/last-mile" \
    HTTP_ADDR=":${LAST_MILE_HTTP_PORT}" \
    KAFKA_BROKERS="${KAFKA_BROKERS}" \
    DATABASE_URL="${LAST_MILE_DB_URL}" \
    PGPASSWORD="last_mile" \
    LINEHAUL_CONSUMER_GROUP="${LAST_MILE_LINEHAUL_CONSUMER_GROUP}" \
    NODE_TOPOLOGY_CONSUMER_GROUP="${LAST_MILE_NODE_TOPOLOGY_CONSUMER_GROUP}" \
    SHIPPING_CONSUMER_GROUP="${LAST_MILE_SHIPPING_CONSUMER_GROUP}" \
    CUSTOMER_ORDERING_CONSUMER_GROUP="${LAST_MILE_CUSTOMER_ORDERING_CONSUMER_GROUP}" \
    OUTBOX_RELAY_INTERVAL="500ms" \
    SHUTDOWN_DRAIN_DELAY=0 \
    LOG_LEVEL=info
  wait_for_http "${LAST_MILE_BASE_URL}/healthz"
}

# The retail order chain (checkout, quote, sourcing, purchase order) that the delivery change and
# disruption scenarios drive. No credentials anywhere.

up_offer_availability() {
  log "starting offer-availability on ${OFFER_AVAILABILITY_BASE_URL}"
  start_service offer-availability "${BIN_DIR}/offer-availability" \
    HTTP_ADDR=":${OFFER_AVAILABILITY_HTTP_PORT}" \
    KAFKA_BROKERS="${KAFKA_BROKERS}" \
    DATABASE_URL="${OFFER_AVAILABILITY_DB_URL}" \
    PGPASSWORD="offer_availability" \
    NODE_TOPOLOGY_CONSUMER_GROUP="${OA_NODE_TOPOLOGY_GROUP}" \
    SELLER_INBOUND_CONSUMER_GROUP="${OA_SELLER_INBOUND_GROUP}" \
    CUSTOMER_RETURNS_CONSUMER_GROUP="${OA_CUSTOMER_RETURNS_GROUP}" \
    OUTBOX_RELAY_INTERVAL="500ms" \
    SHUTDOWN_DRAIN_DELAY=0 \
    LOG_LEVEL=info
  wait_for_http "${OFFER_AVAILABILITY_BASE_URL}/healthz"
}

# NODE_PERFORMANCE_URL is mandatory at boot and only read by the scorecard route, which no
# scenario calls: it points at a closed port.
up_vendor_connectivity() {
  log "starting vendor-connectivity on ${VENDOR_CONNECTIVITY_BASE_URL}"
  start_service vendor-connectivity "${BIN_DIR}/vendor-connectivity" \
    HTTP_ADDR=":${VENDOR_CONNECTIVITY_HTTP_PORT}" \
    KAFKA_BROKERS="${KAFKA_BROKERS}" \
    DATABASE_URL="${VENDOR_CONNECTIVITY_DB_URL}" \
    PGPASSWORD="vendor_connectivity" \
    NODE_CONSUMER_GROUP="${VC_NODE_GROUP}" \
    LISTING_CONSUMER_GROUP="${VC_LISTING_GROUP}" \
    SOURCING_CONSUMER_GROUP="${VC_SOURCING_GROUP}" \
    INBOUND_CONSUMER_GROUP="${VC_INBOUND_GROUP}" \
    PACKAGING_CONSUMER_GROUP="${VC_PACKAGING_GROUP}" \
    CUSTOMER_RETURNS_CONSUMER_GROUP="${VC_CUSTOMER_RETURNS_GROUP}" \
    APPLICATION_CONSUMER_GROUP="${VC_APPLICATION_GROUP}" \
    NODE_TOPOLOGY_URL="${NETWORK_NODE_TOPOLOGY_BASE_URL}" \
    OFFER_AVAILABILITY_URL="${OFFER_AVAILABILITY_BASE_URL}" \
    SHIPPING_AND_TRACKING_URL="${SHIPPING_TRACKING_BASE_URL}" \
    NODE_PERFORMANCE_URL="http://localhost:1" \
    SUBMISSION_POLL_INTERVAL="200ms" \
    OUTBOX_RELAY_INTERVAL="500ms" \
    SHUTDOWN_DRAIN_DELAY=0 \
    LOG_LEVEL=info
  wait_for_http "${VENDOR_CONNECTIVITY_BASE_URL}/healthz"
}

up_delivery_promise() {
  log "starting delivery-promise on ${DELIVERY_PROMISE_BASE_URL}"
  start_service delivery-promise "${BIN_DIR}/delivery-promise" \
    HTTP_ADDR=":${DELIVERY_PROMISE_HTTP_PORT}" \
    KAFKA_BROKERS="${KAFKA_BROKERS}" \
    DATABASE_URL="${DELIVERY_PROMISE_DB_URL}" \
    PGPASSWORD="delivery_promise" \
    DELIVERY_PROMISE_CONSUMER_GROUP="${DP_GROUP}" \
    SWEEP_INTERVAL="1s" \
    OUTBOX_RELAY_INTERVAL="500ms" \
    SHUTDOWN_DRAIN_DELAY=0 \
    LOG_LEVEL=info
  wait_for_http "${DELIVERY_PROMISE_BASE_URL}/healthz"
}

up_order_sourcing() {
  log "starting order-sourcing on ${ORDER_SOURCING_BASE_URL}"
  start_service order-sourcing "${BIN_DIR}/order-sourcing" \
    HTTP_ADDR=":${ORDER_SOURCING_HTTP_PORT}" \
    KAFKA_BROKERS="${KAFKA_BROKERS}" \
    DATABASE_URL="${ORDER_SOURCING_DB_URL}" \
    PGPASSWORD="order_sourcing" \
    CUSTOMER_ORDERING_CONSUMER_GROUP="${OS_CUSTOMER_ORDERING_GROUP}" \
    DELIVERY_PROMISE_CONSUMER_GROUP="${OS_DELIVERY_PROMISE_GROUP}" \
    LAST_MILE_DELIVERY_CONSUMER_GROUP="${OS_LAST_MILE_DELIVERY_GROUP}" \
    LINEHAUL_TRANSPORTATION_CONSUMER_GROUP="${OS_LINEHAUL_TRANSPORTATION_GROUP}" \
    NODE_PERFORMANCE_CONSUMER_GROUP="${OS_NODE_PERFORMANCE_GROUP}" \
    NODE_TOPOLOGY_CONSUMER_GROUP="${OS_NODE_TOPOLOGY_GROUP}" \
    OFFER_AVAILABILITY_CONSUMER_GROUP="${OS_OFFER_AVAILABILITY_GROUP}" \
    SHIPPING_AND_TRACKING_CONSUMER_GROUP="${OS_SHIPPING_AND_TRACKING_GROUP}" \
    VENDOR_CONNECTIVITY_CONSUMER_GROUP="${OS_VENDOR_CONNECTIVITY_GROUP}" \
    SWEEP_INTERVAL="1s" \
    OUTBOX_RELAY_INTERVAL="500ms" \
    SHUTDOWN_DRAIN_DELAY=0 \
    LOG_LEVEL=info
  wait_for_http "${ORDER_SOURCING_BASE_URL}/healthz"
}

# DELIVERY_CHANGE_POLICY=later-day is EP-10's switch (customer-ordering ADR 0023).
up_customer_ordering() {
  log "starting customer-ordering on ${CUSTOMER_ORDERING_BASE_URL}"
  start_service customer-ordering "${BIN_DIR}/customer-ordering" \
    HTTP_ADDR=":${CUSTOMER_ORDERING_HTTP_PORT}" \
    KAFKA_BROKERS="${KAFKA_BROKERS}" \
    DATABASE_URL="${CUSTOMER_ORDERING_DB_URL}" \
    PGPASSWORD="customer_ordering" \
    DELIVERY_PROMISE_CONSUMER_GROUP="${CO_DELIVERY_PROMISE_GROUP}" \
    ORDER_SOURCING_CONSUMER_GROUP="${CO_ORDER_SOURCING_GROUP}" \
    SHIPPING_CONSUMER_GROUP="${CO_SHIPPING_GROUP}" \
    LAST_MILE_CONSUMER_GROUP="${CO_LAST_MILE_GROUP}" \
    DELIVERY_PROMISE_URL="${DELIVERY_PROMISE_BASE_URL}" \
    DELIVERY_CHANGE_POLICY="later-day" \
    OUTBOX_RELAY_INTERVAL="500ms" \
    SHUTDOWN_DRAIN_DELAY=0 \
    LOG_LEVEL=info
  wait_for_http "${CUSTOMER_ORDERING_BASE_URL}/healthz"
}
