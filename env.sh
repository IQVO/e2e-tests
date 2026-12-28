####################################################################
# e2e-tests/.env  (sourced by every scripts/*.sh — edit ports here only)
####################################################################

# ---- repo layout -------------------------------------------------
WORKSPACE_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# REPOS_ROOT is the directory holding every sibling repo checkout. It
# defaults to the parent of this checkout, but is overridable so a git
# worktree of e2e-tests (whose parent is NOT the repos root) can still point
# at the sibling checkouts: REPOS_ROOT=/path/to/repos bash scripts/01-build.sh
REPOS_ROOT="${REPOS_ROOT:-$(cd "${WORKSPACE_ROOT}/.." && pwd)}"

FACILITY_REPO="${REPOS_ROOT}/facility-layout"
INVENTORY_REPO="${REPOS_ROOT}/inventory-storage"
WES_REPO="${REPOS_ROOT}/wes-work-planning"
FULFILLMENT_REPO="${REPOS_ROOT}/fulfillment-execution"
WORKFORCE_REPO="${REPOS_ROOT}/workforce-management"
OPS_AGENT_REPO="${REPOS_ROOT}/warehouse-ops-agent"
ORDER_REPO="${REPOS_ROOT}/order-management"

# The fleet's declared process-path catalogue file (a Published Language,
# owned by warehouse-infra -- see that file's own header comment), read
# at boot by fulfillment-execution/wes-work-planning/workforce-management
# whenever they run with PATH_CATALOGUE_SOURCE=file (this harness's own
# default -- see 03-up-services.sh's header comment). Genuinely required:
# each of those three services' main() treats a missing/malformed
# catalogue as a boot-time fatal error, by design (never falls back to
# an empty catalogue).
#
# This harness points at ITS OWN copy (fixtures/process-paths/sortable-fc.yaml):
# warehouse-infra's four entries plus the dispatch family the inter-warehouse
# transfer saga needs (fulfillment-execution ADR-0036 requires a
# `dispatch-*` family in the catalogue before TRANSFER_DISPATCH work can be
# released; warehouse-infra's frozen file has none). Override
# PATH_CATALOGUE_FILE to run against the infra file verbatim (the transfer
# scenario then fails at the dispatch leg, by design).
PATH_CATALOGUE_FILE="${PATH_CATALOGUE_FILE:-${WORKSPACE_ROOT}/fixtures/process-paths/sortable-fc.yaml}"
# process-path-management (8th bounded context — Generic Subdomain owning
# the fleet's declared process-path catalogue, replacing the static
# config/process-paths/*.yaml file the other five services used to boot
# from — see warehouse-infra's ADR for the Kafka-propagation redesign).
PROCESS_PATH_REPO="${REPOS_ROOT}/process-path-management"
# labor-performance (7th bounded context — engineered labor standards /
# performance scoring, a pure Kafka consumer of fulfillment-execution's
# TaskCompleted event; no HTTP dependency on any other context, so it
# starts after fulfillment-execution purely so its consumer has a real
# topic to subscribe to from the start, not because of a synchronous
# call).
LABOR_REPO="${REPOS_ROOT}/labor-performance"
# network-fulfillment (9th bounded context — Supporting Subdomain / ACL to
# the external retail network, ADR 0001). Started LAST: its own gateway is
# ModeStub by default (no credentials ever needed), and its ONLY outbound
# HTTP dependency is order-management, which must already be up. It
# receives inbound demand entirely by polling a seeded stub file (never
# by an HTTP intake -- there is none, ADR 0001 §5), so this harness feeds
# it via NETWORK_SEED_FILE/PRODUCT_TRANSLATION_FILE fixtures in
# fixtures/network-fulfillment/ rather than an HTTP step.
NETWORK_REPO="${REPOS_ROOT}/network-fulfillment"
# product-master (10th bounded context -- the WMS-tier owner of SKU master
# data: handling classification and the declared/measured physical profile,
# its ADR 0001/0002). Classification moved here from inventory-storage (its
# ADR 0003, inventory-storage ADR 0034): inventory-storage's PUT answers
# 410 classification-moved and every reader (inventory-storage,
# order-management, wes-work-planning, fulfillment-execution) keeps a local
# copy fed by warehouse.product-master.events. Started right after
# facility-layout and BEFORE inventory-storage, so its topic exists by the
# time the consumers subscribe.
PRODUCT_MASTER_REPO="${REPOS_ROOT}/product-master"
# inbound-receiving (WMS-tier inbound dock workflow: ASN, dock appointment,
# receipt -- its ADR 0001/0002). Its Good receipt lines are handed to
# inventory-storage as ReceiptLineReceived events (inbound-receiving ADR 0003,
# inventory-storage ADR 0037); it keeps local copies of product-master's
# ProductRegistered (known SKUs) and facility-layout's dock doors. Started
# after product-master and BEFORE inventory-storage, so
# warehouse.inbound-receiving.events exists when inventory-storage subscribes.
INBOUND_REPO="${REPOS_ROOT}/inbound-receiving"
# slotting-optimization (WMS-tier planner of forward pick slots, its ADR
# 0001/0002): a SlotPlan is computed from event-fed local copies of
# order-management's SiteSkuDemandChanged, product-master's classification and
# physical profile, and facility-layout's zones and slots (its ADR 0003). It
# is started after product-master and facility-layout, whose events feed its
# product and layout copies. Its demand copy is fed by SiteSkuDemandChanged
# facts the scenarios publish themselves (see features/slotting_optimization.feature).
SLOTTING_REPO="${REPOS_ROOT}/slotting-optimization"
# returns-processing (WMS-tier returns context: RMA authorization, receipt,
# inspection, disposition; its ADR 0001-0004). Consumes product-master's
# ProductClassified, order-management's OrderAllocated and
# fulfillment-execution's PackageManifested into local copies; publishes
# warehouse.returns-processing.events, whose ReturnLineStaged
# inventory-storage books as staged stock (its ADR 0044). Started before
# inventory-storage so the topic exists when its RETURN_LINE consumer
# subscribes.
RETURNS_REPO="${REPOS_ROOT}/returns-processing"
# exception-management (WES-tier exception context: one case per consumed
# exception fact, operator lifecycle, declarative auto-resolve; its ADR
# 0001/0002). Consumes the six pinned source topics; publishes
# warehouse.exception-management.events. Started LAST: it watches facts from
# nearly every other context.
EXCEPTIONS_REPO="${REPOS_ROOT}/exception-management"
# network-inventory-planning (NIP): plans and drives the inter-warehouse
# transfer saga (approve -> allocate at origin -> pick -> dispatch ->
# destination receipt). Started AFTER every service it exchanges events
# with; it has no outbound HTTP at all (Kafka + its own Postgres only).
NIP_REPO="${REPOS_ROOT}/network-inventory-planning"
# warehouse-planning: the producer of CapacityPlanPublished, one of the
# three fail-closed read-model inputs NIP needs before it will simulate or
# approve anything (the other two are facility-layout's SiteCapabilityChanged
# and order-management's SiteSkuDemandChanged -- see
# features/inter_warehouse_transfer.feature's header for which of the three
# this harness can produce from a real service and which it must inject).
WAREHOUSE_PLANNING_REPO="${REPOS_ROOT}/warehouse-planning"
# dock-scheduling (WMS-tier door calendar: every booked window on every dock
# door, inbound and outbound; its ADR 0001/0002). Door and ASN knowledge are
# event-fed copies (facility-layout, inbound-receiving, process-path-management);
# it learns arrivals and door release ONLY from yard-management's events.
# cmd/api relays its outbox inline, so it needs no separate relay process.
DOCK_SCHEDULING_REPO="${REPOS_ROOT}/dock-scheduling"
# yard-management (WMS-tier yard: gate, trailers, moves, door work; its ADR
# 0001/0002). Locations, appointments, ASNs and receipts are event-fed copies of
# facility-layout, dock-scheduling and inbound-receiving. cmd/api serves REST and
# the three consumers; the outbox is relayed by the SEPARATE cmd/relay binary,
# which must run too or nothing reaches Kafka.
YARD_REPO="${REPOS_ROOT}/yard-management"
# outbound-shipping (WMS-tier outbound loads, ship-confirm follows the physical
# departure; its ADR 0001/0002). cmd/api relays its outbox in-process.
OUTBOUND_SHIPPING_REPO="${REPOS_ROOT}/outbound-shipping"
# equipment-management (WMS-tier operator-handled equipment: which units exist, whether each is fit to use
# and who is signed on to it; its ADR 0001/0002). cmd/api serves REST and relays its outbox inline to
# warehouse.equipment-management.events; it keeps no consumer, so it has no consumer group of its own.
# fulfillment-execution reads that topic (and facility-layout's) into local copies, see the
# FULFILLMENT_* equipment variables below.
EQUIPMENT_REPO="${REPOS_ROOT}/equipment-management"
# workforce-scheduling (generic-subdomain scheduler of the workforce: the shift calendar, the associate work
# profile, the roster of a site, the coverage of the labour plan, the flex offers, the schedule adherence; its
# ADR 0001). cmd/api serves REST, the two consumers (warehouse-planning's LabourPlanCommitted, workforce-
# management's AssociateShiftStarted/Ended) and relays its outbox inline to warehouse.workforce-scheduling.events.
# Its cmd/mcp, scheduling-projector and scheduling-reports are not run by this harness.
WORKFORCE_SCHEDULING_REPO="${REPOS_ROOT}/workforce-scheduling"

BIN_DIR="${WORKSPACE_ROOT}/bin"
LOG_DIR="${WORKSPACE_ROOT}/logs"
RUN_DIR="${RUN_DIR:-${WORKSPACE_ROOT}/run}"

# ---- HTTP ports (offset from each repo's own default :8080 so all
#      five can run side by side on one machine) -------------------
FACILITY_HTTP_PORT=8081
INVENTORY_HTTP_PORT=8082
WES_HTTP_PORT=8083
FULFILLMENT_HTTP_PORT=8084
WORKFORCE_HTTP_PORT=8085
# order-management (6th bounded context, choreographed-release redesign —
# see CLAUDE.md's "Cross-service integration" section) — next free slot
# after workforce-management's :8085.
ORDER_HTTP_PORT=8086
# process-path-management (8th bounded context) — next free slot after
# order-management's :8086.
PROCESS_PATH_HTTP_PORT=8087
# labor-performance (7th bounded context) — next free slot after
# process-path-management's :8087.
LABOR_HTTP_PORT=8088
# network-fulfillment (9th bounded context) — next free slot after
# labor-performance's :8088.
NETWORK_HTTP_PORT=8089
# product-master (10th bounded context) — next free slot after
# network-fulfillment's :8089 (8091+ are the MCP ports below).
PRODUCT_MASTER_HTTP_PORT=8090
# network-inventory-planning / warehouse-planning -- 8099 and 8100 are the
# next free slots after the 8091-8098 MCP/agent range and before the
# 8101-8107 analytics reports range below.
NIP_HTTP_PORT=8099
WAREHOUSE_PLANNING_HTTP_PORT=8100
# inbound-receiving -- 8108 is the next free slot after the 8101-8107
# analytics *-reports range below (8091-8100 are taken above).
INBOUND_HTTP_PORT=8108
# slotting-optimization -- the next free slot after inbound-receiving's :8108.
SLOTTING_HTTP_PORT=8109
# returns-processing / exception-management -- the next free slots after
# slotting-optimization's :8109.
RETURNS_HTTP_PORT=8110
EXCEPTIONS_HTTP_PORT=8111
# dock-scheduling / yard-management / outbound-shipping -- the next free slots
# after exception-management's :8111. yard-management's separate outbox relay
# serves its /healthz on YARD_RELAY_HEALTH_PORT (its own default :8081 would
# collide with facility-layout).
DOCK_SCHEDULING_HTTP_PORT=8112
YARD_HTTP_PORT=8113
YARD_RELAY_HEALTH_PORT=8114
OUTBOUND_SHIPPING_HTTP_PORT=8115
# equipment-management -- the next free slot after outbound-shipping's :8115.
EQUIPMENT_HTTP_PORT=8116
# workforce-scheduling -- the next free slot after equipment-management's :8116.
WORKFORCE_SCHEDULING_HTTP_PORT=8117

FACILITY_BASE_URL="http://localhost:${FACILITY_HTTP_PORT}"
INVENTORY_BASE_URL="http://localhost:${INVENTORY_HTTP_PORT}"
WES_BASE_URL="http://localhost:${WES_HTTP_PORT}"
FULFILLMENT_BASE_URL="http://localhost:${FULFILLMENT_HTTP_PORT}"
WORKFORCE_BASE_URL="http://localhost:${WORKFORCE_HTTP_PORT}"
ORDER_BASE_URL="http://localhost:${ORDER_HTTP_PORT}"
PROCESS_PATH_BASE_URL="http://localhost:${PROCESS_PATH_HTTP_PORT}"
LABOR_BASE_URL="http://localhost:${LABOR_HTTP_PORT}"
NETWORK_BASE_URL="http://localhost:${NETWORK_HTTP_PORT}"
PRODUCT_MASTER_BASE_URL="http://localhost:${PRODUCT_MASTER_HTTP_PORT}"
NIP_BASE_URL="http://localhost:${NIP_HTTP_PORT}"
WAREHOUSE_PLANNING_BASE_URL="http://localhost:${WAREHOUSE_PLANNING_HTTP_PORT}"
WORKFORCE_SCHEDULING_BASE_URL="http://localhost:${WORKFORCE_SCHEDULING_HTTP_PORT}"
INBOUND_BASE_URL="http://localhost:${INBOUND_HTTP_PORT}"
SLOTTING_BASE_URL="http://localhost:${SLOTTING_HTTP_PORT}"
RETURNS_BASE_URL="http://localhost:${RETURNS_HTTP_PORT}"
EXCEPTIONS_BASE_URL="http://localhost:${EXCEPTIONS_HTTP_PORT}"
DOCK_SCHEDULING_BASE_URL="http://localhost:${DOCK_SCHEDULING_HTTP_PORT}"
YARD_BASE_URL="http://localhost:${YARD_HTTP_PORT}"
YARD_RELAY_BASE_URL="http://localhost:${YARD_RELAY_HEALTH_PORT}"
OUTBOUND_SHIPPING_BASE_URL="http://localhost:${OUTBOUND_SHIPPING_HTTP_PORT}"
EQUIPMENT_BASE_URL="http://localhost:${EQUIPMENT_HTTP_PORT}"

# ---- network tier (features/sort_centre.feature, route_offers.feature) -----
# node-topology (the network), linehaul-transportation (sort centre, ADR 0021),
# shipping-and-tracking (labels) and last-mile-delivery (route offers, ADR
# 0025). All four embed their migrations.
NODE_TOPOLOGY_REPO="${REPOS_ROOT}/node-topology"
LINEHAUL_REPO="${REPOS_ROOT}/linehaul-transportation"
SHIPPING_TRACKING_REPO="${REPOS_ROOT}/shipping-and-tracking"
LAST_MILE_REPO="${REPOS_ROOT}/last-mile-delivery"
NODE_TOPOLOGY_HTTP_PORT=8117
LINEHAUL_HTTP_PORT=8118
SHIPPING_TRACKING_HTTP_PORT=8119
LAST_MILE_HTTP_PORT=8120
# shipping-and-tracking reads each order's ship-to from customer-ordering, which
# this harness does not start: the godog process serves that one route itself.
SHIP_TO_STUB_PORT=8121
NETWORK_NODE_TOPOLOGY_BASE_URL="http://localhost:${NODE_TOPOLOGY_HTTP_PORT}"
LINEHAUL_BASE_URL="http://localhost:${LINEHAUL_HTTP_PORT}"
SHIPPING_TRACKING_BASE_URL="http://localhost:${SHIPPING_TRACKING_HTTP_PORT}"
LAST_MILE_BASE_URL="http://localhost:${LAST_MILE_HTTP_PORT}"
SHIP_TO_STUB_URL="http://localhost:${SHIP_TO_STUB_PORT}"

# ---- retail order chain (features/delivery_change.feature, disruption.feature)
OFFER_AVAILABILITY_REPO="${REPOS_ROOT}/offer-availability"
OFFER_AVAILABILITY_HTTP_PORT=8131
OFFER_AVAILABILITY_BASE_URL="http://localhost:${OFFER_AVAILABILITY_HTTP_PORT}"
VENDOR_CONNECTIVITY_REPO="${REPOS_ROOT}/vendor-connectivity"
VENDOR_CONNECTIVITY_HTTP_PORT=8132
VENDOR_CONNECTIVITY_BASE_URL="http://localhost:${VENDOR_CONNECTIVITY_HTTP_PORT}"
DELIVERY_PROMISE_REPO="${REPOS_ROOT}/delivery-promise"
DELIVERY_PROMISE_HTTP_PORT=8133
DELIVERY_PROMISE_BASE_URL="http://localhost:${DELIVERY_PROMISE_HTTP_PORT}"
ORDER_SOURCING_REPO="${REPOS_ROOT}/order-sourcing"
ORDER_SOURCING_HTTP_PORT=8134
ORDER_SOURCING_BASE_URL="http://localhost:${ORDER_SOURCING_HTTP_PORT}"
CUSTOMER_ORDERING_REPO="${REPOS_ROOT}/customer-ordering"
CUSTOMER_ORDERING_HTTP_PORT=8135
CUSTOMER_ORDERING_BASE_URL="http://localhost:${CUSTOMER_ORDERING_HTTP_PORT}"

# ---- MCP ports (each context's Streamable-HTTP MCP server, cmd/mcp,
#      alongside its HTTP service above) ----------------------------
FACILITY_MCP_PORT=8091
INVENTORY_MCP_PORT=8092
WES_MCP_PORT=8093
FULFILLMENT_MCP_PORT=8094
WORKFORCE_MCP_PORT=8095
# labor-performance (7th bounded context) -- placed after
# OPS_AGENT_HTTP_PORT (8096) below rather than immediately following
# WORKFORCE_MCP_PORT, since 8096 is already claimed by ops-agent's own
# HTTP port. Registered here for harness parity with the other 5
# contexts' MCP servers; NOT yet wired into warehouse-ops-agent's config
# (no T5 use case consumes it today -- see 03-up-services.sh's own note
# on the labor-mcp block for the full rationale).
LABOR_MCP_PORT=8097
# order-management (6th bounded context) -- next free slot after
# LABOR_MCP_PORT.
ORDER_MCP_PORT=8098

FACILITY_MCP_URL="http://localhost:${FACILITY_MCP_PORT}/mcp"
INVENTORY_MCP_URL="http://localhost:${INVENTORY_MCP_PORT}/mcp"
WES_MCP_URL="http://localhost:${WES_MCP_PORT}/mcp"
FULFILLMENT_MCP_URL="http://localhost:${FULFILLMENT_MCP_PORT}/mcp"
WORKFORCE_MCP_URL="http://localhost:${WORKFORCE_MCP_PORT}/mcp"
LABOR_MCP_URL="http://localhost:${LABOR_MCP_PORT}/mcp"
ORDER_MCP_URL="http://localhost:${ORDER_MCP_PORT}/mcp"

# MCP servers expose unauthenticated Streamable HTTP on the local harness.

# ---- warehouse-ops-agent (the agentic decision-support layer, T5) --
OPS_AGENT_HTTP_PORT=8096
OPS_AGENT_BASE_URL="http://localhost:${OPS_AGENT_HTTP_PORT}"

# ---- Analytics *-reports ports (each context's separate read-only reports
#      binary -- cmd/<svc>-reports, backed by its own analytical Postgres,
#      NOT the OLTP HTTP ports above) -- feeds warehouse-ops-agent's
#      console-bff WMS/WES dashboard fan-out (GET /console/reports/wms and
#      /wes; see internal/config/config.go's *ReportsRESTURL fields).
#
#      New port assignment, not an existing convention: every *-reports
#      binary defaults to the SAME HTTP_ADDR=":8092" today (which also
#      collides with INVENTORY_MCP_PORT above), so running more than one
#      locally already needed a per-service override before this harness
#      ever cared about reports ports. This 8101-8107 range mirrors the
#      8081-8086 OLTP ordering above, shifted by +20, clear of the existing
#      8081-8096 OLTP/MCP/agent range this file already occupies.
FACILITY_REPORTS_HTTP_PORT=8101
INVENTORY_REPORTS_HTTP_PORT=8102
WES_REPORTS_HTTP_PORT=8103
FULFILLMENT_REPORTS_HTTP_PORT=8104
WORKFORCE_REPORTS_HTTP_PORT=8105
ORDER_REPORTS_HTTP_PORT=8106
# labor-performance is not (yet) one of this harness's orchestrated OLTP
# services (no LABOR_REPO/LABOR_HTTP_PORT above) -- its reports port is
# still assigned here, in sequence, purely so
# LABOR_PERFORMANCE_REPORTS_REST_URL lines up with warehouse-ops-agent's
# own env var naming if/when this harness starts that service too.
LABOR_REPORTS_HTTP_PORT=8107

FACILITY_REPORTS_BASE_URL="http://localhost:${FACILITY_REPORTS_HTTP_PORT}"
INVENTORY_REPORTS_BASE_URL="http://localhost:${INVENTORY_REPORTS_HTTP_PORT}"
WES_REPORTS_BASE_URL="http://localhost:${WES_REPORTS_HTTP_PORT}"
FULFILLMENT_REPORTS_BASE_URL="http://localhost:${FULFILLMENT_REPORTS_HTTP_PORT}"
WORKFORCE_REPORTS_BASE_URL="http://localhost:${WORKFORCE_REPORTS_HTTP_PORT}"
ORDER_REPORTS_BASE_URL="http://localhost:${ORDER_REPORTS_HTTP_PORT}"
LABOR_REPORTS_BASE_URL="http://localhost:${LABOR_REPORTS_HTTP_PORT}"

# Maps 1:1 onto warehouse-ops-agent's own env var names, so a local run of
# the agent against this harness's services can source this file directly
# rather than re-deriving the mapping by hand.
FACILITY_LAYOUT_REPORTS_REST_URL="${FACILITY_REPORTS_BASE_URL}"
INVENTORY_STORAGE_REPORTS_REST_URL="${INVENTORY_REPORTS_BASE_URL}"
WES_WORK_PLANNING_REPORTS_REST_URL="${WES_REPORTS_BASE_URL}"
FULFILLMENT_EXECUTION_REPORTS_REST_URL="${FULFILLMENT_REPORTS_BASE_URL}"
WORKFORCE_MANAGEMENT_REPORTS_REST_URL="${WORKFORCE_REPORTS_BASE_URL}"
ORDER_MANAGEMENT_REPORTS_REST_URL="${ORDER_REPORTS_BASE_URL}"
LABOR_PERFORMANCE_REPORTS_REST_URL="${LABOR_REPORTS_BASE_URL}"

# DAILY_BRIEF_PATH_TARGETS override: points the E3 daily-brief synthesis at
# a dedicated T5 process path ("pick-t5-imbalance", building "wh1", shift
# "shift-t5") instead of ops-agent's built-in default ("pick-zone-a",
# "wh1"/"shift-1" — the same identifiers the bootstrap.feature scenario
# already seeds). Using a disjoint path keeps the T5 exception-decisioning
# scenario deterministic and independent of bootstrap.feature's execution
# order/state, per the T5 card's "deterministic seeding" guardrail.
OPS_AGENT_PATH_TARGETS='[{"siteCode":"WH1","pathId":"pick-t5-imbalance","processPath":"PICK","buildingId":"wh1","shiftId":"shift-t5"}]'

# ---- Postgres (docker-compose.yml in this directory) --------------
FACILITY_DB_URL="postgres://facility@localhost:5441/facility?sslmode=disable"
INVENTORY_DB_URL="postgres://inventory@localhost:5442/inventory?sslmode=disable"
WES_DB_URL="postgres://wes@localhost:5443/wes?sslmode=disable"
FULFILLMENT_DB_URL="postgres://fulfillment@localhost:5444/fulfillment_execution?sslmode=disable"
WORKFORCE_DB_URL="postgres://workforce@localhost:5445/workforce?sslmode=disable"
# order-management's own docker-compose.yml defaults to host port 5434 —
# this harness's own e2e-specific offset continues past workforce's :5445
# (avoiding both the 5441-5445 range already in use here AND order-
# management's own :5434 default, per this file's own port-offset
# convention documented in docker-compose.yml's header comment).
ORDER_DB_URL="postgres://order@localhost:5446/order?sslmode=disable"
# process-path-management (8th bounded context) — next free slot after
# order-management's :5446.
PROCESS_PATH_DB_URL="postgres://process_path@localhost:5447/process_path?sslmode=disable"
# labor-performance (7th bounded context) — next free slot after
# process-path-management's :5447.
LABOR_DB_URL="postgres://labor@localhost:5448/labor?sslmode=disable"
# network-fulfillment (9th bounded context) — next free slot after
# labor-performance's :5448.
NETWORK_DB_URL="postgres://network@localhost:5449/network?sslmode=disable"
# product-master (10th bounded context) — next free slot after
# network-fulfillment's :5449. product-master ships no docker-compose of its
# own; user/db "product_master" follows the fleet's <context> naming.
PRODUCT_MASTER_DB_URL="postgres://product_master@localhost:5450/product_master?sslmode=disable"
# network-inventory-planning -- next free slot after network-fulfillment's
# :5449. Own user/db name "nip" (it ships no docker-compose.yml of its own).
NIP_DB_URL="postgres://nip@localhost:5451/nip?sslmode=disable"
# warehouse-planning -- next free slot after NIP's :5451.
WAREHOUSE_PLANNING_DB_URL="postgres://planning@localhost:5452/planning?sslmode=disable"
# inbound-receiving -- next free slot after warehouse-planning's :5452. It
# ships no docker-compose of its own; user/db "inbound_receiving" follows the
# fleet's <context> naming (like product_master). Migrations are embedded.
INBOUND_DB_URL="postgres://inbound_receiving@localhost:5453/inbound_receiving?sslmode=disable"
# slotting-optimization -- next free slot after :5453.
# It ships no docker-compose of its own; user/db "slotting" follow the
# fleet's <context> naming. Migrations are embedded.
SLOTTING_DB_URL="postgres://slotting@localhost:5454/slotting?sslmode=disable"
# returns-processing -- next free slot after slotting's :5454. It ships no
# docker-compose of its own; user/db "returns_processing" follow the fleet's
# <context> naming. Migrations are embedded in its binary.
RETURNS_DB_URL="postgres://returns_processing@localhost:5455/returns_processing?sslmode=disable"
# exception-management -- next free slot after returns-processing's :5455.
# Same shape: no compose of its own, user/db "exception_management",
# migrations embedded.
EXCEPTIONS_DB_URL="postgres://exception_management@localhost:5456/exception_management?sslmode=disable"
# dock-scheduling / yard-management / outbound-shipping -- the next free slots
# after exception-management's :5456. None ships a docker-compose of its own;
# user/db follow the fleet's <context> naming and migrations are embedded in the
# binaries.
DOCK_SCHEDULING_DB_URL="postgres://dock_scheduling@localhost:5457/dock_scheduling?sslmode=disable"
YARD_DB_URL="postgres://yard_management@localhost:5458/yard_management?sslmode=disable"
OUTBOUND_SHIPPING_DB_URL="postgres://outbound_shipping@localhost:5459/outbound_shipping?sslmode=disable"
# equipment-management -- next free slot after outbound-shipping's :5459. It ships no docker-compose of its
# own; user/db "equipment_management" follow the fleet's <context> naming. Migrations are embedded.
EQUIPMENT_DB_URL="postgres://equipment_management@localhost:5460/equipment_management?sslmode=disable"
# workforce-scheduling -- next free slot after the retail chain's :5475. It ships no docker-compose of its own;
# user/db "workforce_scheduling" follow the fleet's <context> naming. Migrations are embedded (btree_gist is
# created by the migration: the compose user owns the database).
WORKFORCE_SCHEDULING_DB_URL="postgres://workforce_scheduling@localhost:5476/workforce_scheduling?sslmode=disable"

# ---- Kafka: single broker platform-wide, owned by the warehouse-infra
#      k3s cluster and exposed to the host at localhost:9092 via a
#      Bitnami externalAccess NodePort (warehouse-infra PR #6). This
#      harness does not start its own broker -- see scripts/02-up-infra.sh.
#      KAFKA_BROKERS is overridable so a run can target a throwaway broker
#      instead (CI's `services: kafka` container is on :9092 too; a
#      developer who must not touch the shared cluster topics -- the
#      transfer saga publishes and CONSUMES commands on shared topics --
#      starts e.g. an apache/kafka container on :29092 and exports
#      KAFKA_BROKERS=localhost:29092).
KAFKA_BROKERS="${KAFKA_BROKERS:-localhost:9092}"

# ---- Kafka consumer-group isolation --------------------------------
# Consumer-group offsets are SHARED infrastructure state, not per-process
# state. Because the broker above is the same one the warehouse-infra k3s
# cluster runs, a harness binary using its service's default group id joins
# the SAME group as that service's live in-cluster Deployment. With one
# partition per topic, Kafka's rebalance protocol awards the partition to
# exactly ONE member -- and the live pod usually wins, leaving the harness
# process healthy but consuming nothing. Scenarios then fail as "condition
# not met within 30s" on a projection that never arrives, which reads like a
# service bug and is not one.
#
# Confirmed concretely: kafka-consumer-groups.sh --describe showed the
# in-cluster wes/fulfillment/labor pods holding every partition of the groups
# this harness needs.
#
# A per-run suffix gives each harness process its own group, so it replays
# the topics itself instead of competing for them. This does NOT change how
# the services behave in the cluster, where sharing one group per service is
# exactly right.
# Overridable: the warehouse-day simulator pins a STABLE suffix so the
# services resume their committed offsets across restarts (as in
# production) instead of replaying the shared broker's whole history on
# every boot. Unset, every run still gets an isolated, unique group.
E2E_CONSUMER_GROUP_SUFFIX="${E2E_CONSUMER_GROUP_SUFFIX:-e2e-$$-$(date +%s)}"
WES_CONSUMER_GROUP="wes-work-planning-${E2E_CONSUMER_GROUP_SUFFIX}"
FULFILLMENT_CONSUMER_GROUP="fulfillment-execution-${E2E_CONSUMER_GROUP_SUFFIX}"
LABOR_CONSUMER_GROUP="labor-performance-${E2E_CONSUMER_GROUP_SUFFIX}"
# product-master's ProductClassified fan-out (product-master ADR 0003 stages
# C and D): one per-run group per local copy, so a harness process never
# joins the live cluster's group for warehouse.product-master.events.
# inventory-storage reads PRODUCT_MASTER_CONSUMER_GROUP; the three readers
# read PRODUCT_CLASSIFICATION_CONSUMER_GROUP (with
# PRODUCT_CLASSIFICATION_MODE=kafka -- "http" is rejected at boot).
INVENTORY_PRODUCT_MASTER_CONSUMER_GROUP="inventory-storage-product-master-${E2E_CONSUMER_GROUP_SUFFIX}"
WES_CLASSIFICATION_CONSUMER_GROUP="wes-work-planning-product-classification-${E2E_CONSUMER_GROUP_SUFFIX}"
FULFILLMENT_CLASSIFICATION_CONSUMER_GROUP="fulfillment-execution-product-classification-${E2E_CONSUMER_GROUP_SUFFIX}"
ORDER_CLASSIFICATION_CONSUMER_GROUP="order-management-product-classification-${E2E_CONSUMER_GROUP_SUFFIX}"

# inbound-receiving <-> inventory-storage handover. inbound-receiving keeps a
# local copy of product-master's ProductRegistered (PRODUCT_MODE=kafka +
# PRODUCT_CONSUMER_GROUP; its dock-door copy is fed by facility-layout's dock
# slots through DOCK_DOOR_CONSUMER_GROUP, below). inventory-storage's consumer of
# ReceiptLineReceived (its ADR 0037) does not exist unless
# INBOUND_RECEIPT_CONSUMER_GROUP is set. Both are per-run groups, never the
# live cluster's: a first start under a new group reads from the first offset.
INBOUND_PRODUCT_CONSUMER_GROUP="inbound-receiving-product-${E2E_CONSUMER_GROUP_SUFFIX}"
INVENTORY_INBOUND_RECEIPT_CONSUMER_GROUP="inventory-storage-inbound-receipt-${E2E_CONSUMER_GROUP_SUFFIX}"
# inventory-storage's two always-on WMS-tier handover consumers, both
# mandatory env on that service (no default, boot error when unset) and both
# per-run groups here so a harness process never joins the live cluster's:
# ReturnLineStaged of returns-processing (its ADR 0044) and fulfillment-
# execution's TaskCompleted confirm-pick fact (its ADR 0035).
INVENTORY_RETURN_LINE_CONSUMER_GROUP="inventory-storage-return-line-${E2E_CONSUMER_GROUP_SUFFIX}"
INVENTORY_TASK_COMPLETED_CONSUMER_GROUP="inventory-storage-task-completed-${E2E_CONSUMER_GROUP_SUFFIX}"
# inventory-storage's slot-plan consumer (ADR 0050; slotting-optimization's
# warehouse.slotting-optimization.events, the forward_pick_faces copy) is the
# one consumer on that service whose group env DOES have a literal default
# (inventory-storage-slot-plan), which would join the live cluster's group --
# always override, like warehouse-planning's two below.
INVENTORY_SLOT_PLAN_CONSUMER_GROUP="inventory-storage-slot-plan-${E2E_CONSUMER_GROUP_SUFFIX}"

# returns-processing's three local-copy consumers (its ADR 0003; each group
# env is mandatory on the service, no default), all per-run.
RETURNS_PRODUCT_CLASSIFICATION_CONSUMER_GROUP="returns-processing-product-classification-${E2E_CONSUMER_GROUP_SUFFIX}"
RETURNS_ORDER_LINES_CONSUMER_GROUP="returns-processing-order-lines-${E2E_CONSUMER_GROUP_SUFFIX}"
RETURNS_MANIFEST_CONSUMER_GROUP="returns-processing-manifests-${E2E_CONSUMER_GROUP_SUFFIX}"

# exception-management's fact consumers (the pinned source topics of its
# .claude/rules/integration-events.md; each group env is mandatory on the
# service, no default), all per-run. The held-stock view (its ADR 0012) reads
# inventory-storage's StockHeld / StockDispositioned / StockReleased on
# warehouse.inventory.events -- the SAME topic as the inventory group above --
# under its OWN group, so the two concerns keep independent offsets and
# failure isolation; the service made its variable mandatory and the weekly
# run died at boot until it was added here.
EXCEPTIONS_FULFILLMENT_CONSUMER_GROUP="exception-management-fulfillment-${E2E_CONSUMER_GROUP_SUFFIX}"
EXCEPTIONS_WORK_PLANNING_CONSUMER_GROUP="exception-management-work-planning-${E2E_CONSUMER_GROUP_SUFFIX}"
EXCEPTIONS_NETWORK_FULFILLMENT_CONSUMER_GROUP="exception-management-network-fulfillment-${E2E_CONSUMER_GROUP_SUFFIX}"
EXCEPTIONS_ORDER_CORRELATION_CONSUMER_GROUP="exception-management-order-correlation-${E2E_CONSUMER_GROUP_SUFFIX}"
EXCEPTIONS_INVENTORY_CONSUMER_GROUP="exception-management-inventory-${E2E_CONSUMER_GROUP_SUFFIX}"
EXCEPTIONS_HELD_STOCK_CONSUMER_GROUP="exception-management-held-stock-${E2E_CONSUMER_GROUP_SUFFIX}"
EXCEPTIONS_RETURNS_CONSUMER_GROUP="exception-management-returns-${E2E_CONSUMER_GROUP_SUFFIX}"

# inbound-receiving's remaining always-on consumers (all mandatory env on its
# develop, no default): the facility-layout dock-door copy, the packaging view,
# dock-scheduling's appointment copy (its ADR 0019/0020), yard-management's
# VisitCheckedIn arrival copy and inventory-storage's ContainerStowed copy (its
# ADR 0021). A first start under a new group reads from the first offset.
INBOUND_DOCK_DOOR_CONSUMER_GROUP="inbound-receiving-dock-door-${E2E_CONSUMER_GROUP_SUFFIX}"
INBOUND_PACKAGING_CONSUMER_GROUP="inbound-receiving-packaging-${E2E_CONSUMER_GROUP_SUFFIX}"
INBOUND_DOCK_APPOINTMENT_CONSUMER_GROUP="inbound-receiving-dock-appointment-${E2E_CONSUMER_GROUP_SUFFIX}"
INBOUND_VISIT_ARRIVAL_CONSUMER_GROUP="inbound-receiving-visit-arrival-${E2E_CONSUMER_GROUP_SUFFIX}"
INBOUND_CARTON_STOW_CONSUMER_GROUP="inbound-receiving-carton-stow-${E2E_CONSUMER_GROUP_SUFFIX}"

# The yard journey (features/yard_journey.feature). Every consumer group is
# mandatory env on its service (no default) and per-run, so a harness process
# never joins the live cluster's group for warehouse.dock-scheduling.events,
# warehouse.yard-management.events or warehouse.facility.events.
# dock-scheduling: yard facts, facility doors, ASNs, CPT schedules.
DOCK_YARD_CONSUMER_GROUP="dock-scheduling-yard-${E2E_CONSUMER_GROUP_SUFFIX}"
DOCK_FACILITY_CONSUMER_GROUP="dock-scheduling-facility-${E2E_CONSUMER_GROUP_SUFFIX}"
DOCK_ASN_CONSUMER_GROUP="dock-scheduling-asn-${E2E_CONSUMER_GROUP_SUFFIX}"
DOCK_CPT_CONSUMER_GROUP="dock-scheduling-cpt-${E2E_CONSUMER_GROUP_SUFFIX}"
# yard-management: appointments, facility locations, ASNs and receipts.
YARD_DOCK_CONSUMER_GROUP="yard-management-dock-scheduling-${E2E_CONSUMER_GROUP_SUFFIX}"
YARD_FACILITY_CONSUMER_GROUP="yard-management-facility-${E2E_CONSUMER_GROUP_SUFFIX}"
YARD_INBOUND_CONSUMER_GROUP="yard-management-inbound-receiving-${E2E_CONSUMER_GROUP_SUFFIX}"
# outbound-shipping: six groups (fulfillment, dock, yard, CPT, layout, analytics).
OUTBOUND_FULFILLMENT_CONSUMER_GROUP="outbound-shipping-fulfillment-${E2E_CONSUMER_GROUP_SUFFIX}"
OUTBOUND_DOCK_CONSUMER_GROUP="outbound-shipping-dock-${E2E_CONSUMER_GROUP_SUFFIX}"
OUTBOUND_YARD_CONSUMER_GROUP="outbound-shipping-yard-${E2E_CONSUMER_GROUP_SUFFIX}"
OUTBOUND_CPT_CONSUMER_GROUP="outbound-shipping-cpt-${E2E_CONSUMER_GROUP_SUFFIX}"
OUTBOUND_LAYOUT_CONSUMER_GROUP="outbound-shipping-layout-${E2E_CONSUMER_GROUP_SUFFIX}"
OUTBOUND_ANALYTICS_CONSUMER_GROUP="outbound-shipping-analytics-${E2E_CONSUMER_GROUP_SUFFIX}"
# despatch_advice.feature and pallet_plan.feature. outbound-shipping's copy of
# product-master (ADR 0020) starts only when its group is set; the shipper's
# GS1 prefix has no default (ADR 0019): without it an SSCC assignment answers 409.
OUTBOUND_PRODUCT_CONSUMER_GROUP="outbound-shipping-product-${E2E_CONSUMER_GROUP_SUFFIX}"
SHIPPER_GS1_COMPANY_PREFIX="0614142"

# slotting-optimization's three local-copy consumers (DEMAND_MODE,
# PRODUCT_MODE, LAYOUT_MODE=kafka; each needs its group and has no default),
# all per-run groups so a harness process never joins the live cluster's.
SLOTTING_DEMAND_CONSUMER_GROUP="slotting-optimization-demand-${E2E_CONSUMER_GROUP_SUFFIX}"
SLOTTING_PRODUCT_CONSUMER_GROUP="slotting-optimization-product-${E2E_CONSUMER_GROUP_SUFFIX}"
SLOTTING_LAYOUT_CONSUMER_GROUP="slotting-optimization-layout-${E2E_CONSUMER_GROUP_SUFFIX}"

# inventory-storage's transfer allocation command consumer (ADR-0030; dark
# unless TRANSFER_ALLOCATION_CONSUMER_MODE=kafka, set in 03-up-services.sh)
# and network-inventory-planning's five consumers (each group env var is its
# own on-switch; none has a default).
INVENTORY_TRANSFER_CONSUMER_GROUP="inventory-storage-transfer-${E2E_CONSUMER_GROUP_SUFFIX}"
NIP_CAPABILITY_CONSUMER_GROUP="nip-site-capability-${E2E_CONSUMER_GROUP_SUFFIX}"
NIP_DEMAND_CONSUMER_GROUP="nip-site-sku-demand-${E2E_CONSUMER_GROUP_SUFFIX}"
NIP_CAPACITY_PLAN_CONSUMER_GROUP="nip-capacity-plan-${E2E_CONSUMER_GROUP_SUFFIX}"
NIP_TRANSFER_REPLY_CONSUMER_GROUP="nip-transfer-reply-${E2E_CONSUMER_GROUP_SUFFIX}"
NIP_TRANSFER_FACT_CONSUMER_GROUP="nip-transfer-fact-${E2E_CONSUMER_GROUP_SUFFIX}"
# warehouse-planning's two inbound consumers DO have literal defaults, which
# would join the live cluster's groups -- always override.
WAREHOUSE_PLANNING_LABOR_CONSUMER_GROUP="warehouse-planning-labor-${E2E_CONSUMER_GROUP_SUFFIX}"
WAREHOUSE_PLANNING_STORAGE_CONSUMER_GROUP="warehouse-planning-storage-${E2E_CONSUMER_GROUP_SUFFIX}"
# Real-wiring standard (each service's ADR on develop): every consumer always
# runs and its group env var is mandatory with no default, so a service that
# gained a consumer since this file was written fails its boot until the group
# is added here. Per-run groups, never the live cluster's.
#
# warehouse-planning: order-demand and task-completion (observed capacity)
# consumers plus the dock-appointment consumer fed by dock-scheduling (its ADR
# 0020). DEMAND_SITE_ID is the one site every consumed order and task
# completion is attributed to; the transfer scenario creates its plans with an
# explicit assigned_demand, so no run reads that attribution.
WAREHOUSE_PLANNING_DEMAND_CONSUMER_GROUP="warehouse-planning-demand-${E2E_CONSUMER_GROUP_SUFFIX}"
WAREHOUSE_PLANNING_DOCK_APPOINTMENT_CONSUMER_GROUP="warehouse-planning-dock-appointment-${E2E_CONSUMER_GROUP_SUFFIX}"
WAREHOUSE_PLANNING_OBSERVED_CAPACITY_CONSUMER_GROUP="warehouse-planning-observed-capacity-${E2E_CONSUMER_GROUP_SUFFIX}"
# warehouse-planning ADR 0022: the labour-standard copy of labor-performance (required at boot).
WAREHOUSE_PLANNING_LABOR_STANDARD_CONSUMER_GROUP="warehouse-planning-labor-standards-${E2E_CONSUMER_GROUP_SUFFIX}"
# warehouse-planning ADR 0025: the process-flow copy of process-path-management
# (warehouse.process-path-management.events), the local copy the path capacity
# resolves a path id from (flows first). Mandatory at boot like the six above;
# the 2026-11-30 weekly transfer job died at boot until it was added here.
WAREHOUSE_PLANNING_PROCESS_FLOW_CONSUMER_GROUP="warehouse-planning-process-flows-${E2E_CONSUMER_GROUP_SUFFIX}"
# warehouse-planning ADR 0029: the scheduled-shift copy of workforce-scheduling
# (warehouse.workforce-scheduling.events: ShiftScheduled, ShiftCancelled), required at boot.
WAREHOUSE_PLANNING_SCHEDULED_SHIFT_CONSUMER_GROUP="warehouse-planning-scheduled-shifts-${E2E_CONSUMER_GROUP_SUFFIX}"
# workforce-management ADR 0043: the labour-plan copy of warehouse-planning (required at boot).
WORKFORCE_LABOUR_PLAN_CONSUMER_GROUP="workforce-management-labour-plans-${E2E_CONSUMER_GROUP_SUFFIX}"
WAREHOUSE_PLANNING_DEMAND_SITE_ID="${WAREHOUSE_PLANNING_DEMAND_SITE_ID:-E2E-DEMAND}"
# NIP's pack-level consumer (product-master ProductPackLevel* facts).
NIP_PACK_LEVEL_CONSUMER_GROUP="nip-pack-level-${E2E_CONSUMER_GROUP_SUFFIX}"
# wes-work-planning: the pack-level view (ADR-0045) and the pick-face
# replenishment consumer (ADR-0042). fulfillment-execution: the pack-level view
# (ADR 0054; it MUST differ from PRODUCT_CLASSIFICATION_CONSUMER_GROUP, both
# read warehouse.product-master.events) and the task-interleaving hint consumer.
WES_PACK_VIEW_CONSUMER_GROUP="wes-work-planning-pack-view-${E2E_CONSUMER_GROUP_SUFFIX}"
WES_REPLENISHMENT_CONSUMER_GROUP="wes-work-planning-replenishment-${E2E_CONSUMER_GROUP_SUFFIX}"
FULFILLMENT_PACK_VIEW_CONSUMER_GROUP="fulfillment-execution-pack-view-${E2E_CONSUMER_GROUP_SUFFIX}"
FULFILLMENT_TASK_INTERLEAVING_CONSUMER_GROUP="fulfillment-execution-task-interleaving-${E2E_CONSUMER_GROUP_SUFFIX}"
# slotting-optimization's two further consumers: inventory-storage's
# StockRelocated (plan execution progress, its ADR 0010) and product-master's
# pack levels (its ADR 0012).
SLOTTING_RELOCATION_CONSUMER_GROUP="slotting-optimization-relocation-${E2E_CONSUMER_GROUP_SUFFIX}"
SLOTTING_PACK_LEVEL_CONSUMER_GROUP="slotting-optimization-pack-level-${E2E_CONSUMER_GROUP_SUFFIX}"
# inbound-receiving's six consumers (its ADR 0011 / 0019 / 0021): product
# (INBOUND_PRODUCT_CONSUMER_GROUP above), dock door (facility-layout dock
# slots), packaging, dock appointment (the local copy fed by dock-scheduling),
# visit arrival (yard-management VisitCheckedIn) and carton stow
# (inventory-storage ContainerStowed).
# (defined once, above)
# exception-management's five further consumers (carton discrepancy from
# inbound-receiving, yard-management, dock-scheduling, outbound-shipping,
# asrs-control's blocked/released storage positions).
EXCEPTIONS_CARTON_DISCREPANCY_CONSUMER_GROUP="exception-management-carton-discrepancy-${E2E_CONSUMER_GROUP_SUFFIX}"
EXCEPTIONS_YARD_MANAGEMENT_CONSUMER_GROUP="exception-management-yard-management-${E2E_CONSUMER_GROUP_SUFFIX}"
EXCEPTIONS_DOCK_SCHEDULING_CONSUMER_GROUP="exception-management-dock-scheduling-${E2E_CONSUMER_GROUP_SUFFIX}"
EXCEPTIONS_OUTBOUND_SHIPPING_CONSUMER_GROUP="exception-management-outbound-shipping-${E2E_CONSUMER_GROUP_SUFFIX}"
EXCEPTIONS_ASRS_CONTROL_CONSUMER_GROUP="exception-management-asrs-control-${E2E_CONSUMER_GROUP_SUFFIX}"
# dock-scheduling's four mandatory consumers (yard-management's gate and unload
# facts, facility-layout's dock slots and operating hours, inbound-receiving's
# ASN, process-path-management's cut-off times) and yard-management's three
# (dock-scheduling's appointments, facility-layout, inbound-receiving's
# ReceiptClosed for the auto-complete). Its legacy importer
# (DOCK_LEGACY_IMPORT_CONSUMER_GROUP) stays unset: that is the strangler
# stage A migration aid and would replay a shared broker's history.
# (The DOCK_* / YARD_* group variables themselves are defined once, in the
# "yard journey" block above.)

# ---- count programme (features/count_programme.feature, EP-15) -------------
# All four switches are off (or `unit`) by default on the services. On here:
# inventory-storage takes exactly the missing eaches on a shortfall (ADR 0062;
# a count policy with a trigger is refused while the mode is `unit`) and books a
# floor count (ADR 0066); fulfillment-execution turns COUNT releases into COUNT
# tasks (ADR 0081); wes-work-planning consumes CountTaskRaised (ADR 0063). No
# site has a count policy unless a scenario declares one, so nothing automatic
# happens in the other journeys.
INVENTORY_COUNT_SHORTFALL_MODE="${INVENTORY_COUNT_SHORTFALL_MODE:-exact}"
INVENTORY_COUNT_BOOKING_MODE="${INVENTORY_COUNT_BOOKING_MODE:-on}"
FULFILLMENT_COUNT_TASKS_MODE="${FULFILLMENT_COUNT_TASKS_MODE:-on}"
WES_COUNT_MODE="${WES_COUNT_MODE:-kafka}"
WES_COUNT_CONSUMER_GROUP="wes-work-planning-count-${E2E_CONSUMER_GROUP_SUFFIX}"

# ---- network tier consumer groups and databases --------------------
NODE_TOPOLOGY_DB_URL="postgres://node_topology@localhost:5461/node_topology?sslmode=disable"
LINEHAUL_DB_URL="postgres://linehaul@localhost:5462/linehaul?sslmode=disable"
SHIPPING_TRACKING_DB_URL="postgres://shipping_tracking@localhost:5463/shipping_tracking?sslmode=disable"
LAST_MILE_DB_URL="postgres://last_mile@localhost:5464/last_mile?sslmode=disable"
LINEHAUL_NODE_TOPOLOGY_CONSUMER_GROUP="linehaul-transportation-node-topology-${E2E_CONSUMER_GROUP_SUFFIX}"
LINEHAUL_ORDER_SOURCING_CONSUMER_GROUP="linehaul-transportation-order-sourcing-${E2E_CONSUMER_GROUP_SUFFIX}"
LINEHAUL_SHIPPING_CONSUMER_GROUP="linehaul-transportation-shipping-${E2E_CONSUMER_GROUP_SUFFIX}"
ST_VENDOR_CONSUMER_GROUP="shipping-and-tracking-vendor-${E2E_CONSUMER_GROUP_SUFFIX}"
ST_LINEHAUL_CONSUMER_GROUP="shipping-and-tracking-linehaul-${E2E_CONSUMER_GROUP_SUFFIX}"
ST_LASTMILE_CONSUMER_GROUP="shipping-and-tracking-last-mile-${E2E_CONSUMER_GROUP_SUFFIX}"
ST_CATALOG_CONSUMER_GROUP="shipping-and-tracking-catalog-${E2E_CONSUMER_GROUP_SUFFIX}"
ST_AREAS_GROUP="shipping-and-tracking-areas-${E2E_CONSUMER_GROUP_SUFFIX}"
LAST_MILE_LINEHAUL_CONSUMER_GROUP="last-mile-delivery-linehaul-${E2E_CONSUMER_GROUP_SUFFIX}"
LAST_MILE_NODE_TOPOLOGY_CONSUMER_GROUP="last-mile-delivery-node-topology-${E2E_CONSUMER_GROUP_SUFFIX}"
LAST_MILE_SHIPPING_CONSUMER_GROUP="last-mile-delivery-shipping-${E2E_CONSUMER_GROUP_SUFFIX}"
LAST_MILE_CUSTOMER_ORDERING_CONSUMER_GROUP="last-mile-delivery-customer-ordering-${E2E_CONSUMER_GROUP_SUFFIX}"

# retail order chain: DSNs and per-run consumer groups.
OFFER_AVAILABILITY_DB_URL="postgres://offer_availability@localhost:5471/offer_availability?sslmode=disable"
VENDOR_CONNECTIVITY_DB_URL="postgres://vendor_connectivity@localhost:5472/vendor_connectivity?sslmode=disable"
DELIVERY_PROMISE_DB_URL="postgres://delivery_promise@localhost:5473/delivery_promise?sslmode=disable"
ORDER_SOURCING_DB_URL="postgres://order_sourcing@localhost:5474/order_sourcing?sslmode=disable"
CUSTOMER_ORDERING_DB_URL="postgres://customer_ordering@localhost:5475/customer_ordering?sslmode=disable"
OA_NODE_TOPOLOGY_GROUP="offer-availability-node-topology-${E2E_CONSUMER_GROUP_SUFFIX}"
OA_SELLER_INBOUND_GROUP="offer-availability-seller-inbound-${E2E_CONSUMER_GROUP_SUFFIX}"
OA_CUSTOMER_RETURNS_GROUP="offer-availability-customer-returns-${E2E_CONSUMER_GROUP_SUFFIX}"
VC_NODE_GROUP="vendor-connectivity-node-${E2E_CONSUMER_GROUP_SUFFIX}"
VC_LISTING_GROUP="vendor-connectivity-listing-${E2E_CONSUMER_GROUP_SUFFIX}"
VC_SOURCING_GROUP="vendor-connectivity-sourcing-${E2E_CONSUMER_GROUP_SUFFIX}"
VC_INBOUND_GROUP="vendor-connectivity-inbound-${E2E_CONSUMER_GROUP_SUFFIX}"
VC_PACKAGING_GROUP="vendor-connectivity-packaging-${E2E_CONSUMER_GROUP_SUFFIX}"
VC_CUSTOMER_RETURNS_GROUP="vendor-connectivity-customer-returns-${E2E_CONSUMER_GROUP_SUFFIX}"
VC_APPLICATION_GROUP="vendor-connectivity-application-${E2E_CONSUMER_GROUP_SUFFIX}"
DP_GROUP="delivery-promise-${E2E_CONSUMER_GROUP_SUFFIX}"
OS_CUSTOMER_ORDERING_GROUP="order-sourcing-customer-ordering-${E2E_CONSUMER_GROUP_SUFFIX}"
OS_DELIVERY_PROMISE_GROUP="order-sourcing-delivery-promise-${E2E_CONSUMER_GROUP_SUFFIX}"
OS_LAST_MILE_DELIVERY_GROUP="order-sourcing-last-mile-delivery-${E2E_CONSUMER_GROUP_SUFFIX}"
OS_LINEHAUL_TRANSPORTATION_GROUP="order-sourcing-linehaul-transportation-${E2E_CONSUMER_GROUP_SUFFIX}"
OS_NODE_PERFORMANCE_GROUP="order-sourcing-node-performance-${E2E_CONSUMER_GROUP_SUFFIX}"
OS_NODE_TOPOLOGY_GROUP="order-sourcing-node-topology-${E2E_CONSUMER_GROUP_SUFFIX}"
OS_OFFER_AVAILABILITY_GROUP="order-sourcing-offer-availability-${E2E_CONSUMER_GROUP_SUFFIX}"
OS_SHIPPING_AND_TRACKING_GROUP="order-sourcing-shipping-and-tracking-${E2E_CONSUMER_GROUP_SUFFIX}"
OS_VENDOR_CONNECTIVITY_GROUP="order-sourcing-vendor-connectivity-${E2E_CONSUMER_GROUP_SUFFIX}"
CO_DELIVERY_PROMISE_GROUP="customer-ordering-delivery-promise-${E2E_CONSUMER_GROUP_SUFFIX}"
CO_ORDER_SOURCING_GROUP="customer-ordering-order-sourcing-${E2E_CONSUMER_GROUP_SUFFIX}"
CO_SHIPPING_GROUP="customer-ordering-shipping-${E2E_CONSUMER_GROUP_SUFFIX}"
CO_LAST_MILE_GROUP="customer-ordering-last-mile-${E2E_CONSUMER_GROUP_SUFFIX}"

# ---- inter-warehouse transfer saga configuration --------------------
# The pick leg's path is `pick-transfer` (inside the existing PICK family,
# matchPrefix `pick`); the dispatch leg's is `dispatch-transfer` (the
# DISPATCH family this harness's catalogue fixture adds). NIP has no
# default for the pick path: unset, POST /v1/transfer-approvals answers 503.
# fulfillment-execution's equipment rule (its ADR 0072): `on` derives the equipment a task needs from
# facility-layout's aisle access profiles when the task is created, and a claim then matches those needs against
# the registered capabilities plus the grants of the equipment the station's occupant signed on to
# (equipment-management). The rule is global here, with no site allow-list, and the other journeys stay
# unchanged because a need exists only where an aisle declared an access profile, which only the equipment
# journey does (on a run-scoped site): no profile, no derived need, and a claim answers as before. Set it to
# `off` to run the harness with the rule unplugged (the equipment journey then fails at its first step).
# EQUIPMENT_WAIT_GRACE is 1s so the wait sweep can report a stalled task inside a scenario's bounded wait
# (its default is five minutes). Both consumer groups are per run, like every other group.
FULFILLMENT_EQUIPMENT_REQUIREMENTS="${FULFILLMENT_EQUIPMENT_REQUIREMENTS:-on}"
FULFILLMENT_EQUIPMENT_WAIT_GRACE="${FULFILLMENT_EQUIPMENT_WAIT_GRACE:-1s}"
FULFILLMENT_FACILITY_LAYOUT_CONSUMER_GROUP="fulfillment-execution-facility-layout-${E2E_CONSUMER_GROUP_SUFFIX}"
FULFILLMENT_EQUIPMENT_CONSUMER_GROUP="fulfillment-execution-equipment-${E2E_CONSUMER_GROUP_SUFFIX}"

NIP_TRANSFER_PICK_PATH_ID="pick-transfer"
NIP_TRANSFER_DISPATCH_PATH_ID="dispatch-transfer"
# NIP refuses to plan from a single stale fact, anywhere in its read models
# (ADR 0002), and this harness's Postgres volumes persist across runs, so a
# row published by an earlier run would otherwise poison the next. A wide
# budget keeps the suite re-runnable; production uses the 10m default.
NIP_PLANNING_MAX_STALENESS="${NIP_PLANNING_MAX_STALENESS:-720h}"

# ---- workforce-scheduling (features/scheduling_journey.feature) -----------------------------------------
# Its two consumers are off unless their group is set (before-first-release rows 22 and 32): the labour plan
# copy feeds the coverage, the attendance copy feeds the adherence AND is the switch of the no-show judgement
# (a service with no group judges no absence). Per-run groups, like every other.
WORKFORCE_SCHEDULING_LABOUR_PLAN_CONSUMER_GROUP="workforce-scheduling-labour-plan-${E2E_CONSUMER_GROUP_SUFFIX}"
WORKFORCE_SCHEDULING_ATTENDANCE_CONSUMER_GROUP="workforce-scheduling-attendance-${E2E_CONSUMER_GROUP_SUFFIX}"
# The adherence tolerances (ADR 0016 decision 12) are time: the production defaults (10m grace, 60m to a no
# show) would make the journey wait an hour for its second associate to be declared absent. Minutes, not hours;
# the no-show limit may equal the grace but not undercut it. The sweeper runs every 2s (bounds 1s to 24h).
WORKFORCE_SCHEDULING_ATTENDANCE_LATE_GRACE="${WORKFORCE_SCHEDULING_ATTENDANCE_LATE_GRACE:-1m}"
WORKFORCE_SCHEDULING_ATTENDANCE_NO_SHOW_AFTER="${WORKFORCE_SCHEDULING_ATTENDANCE_NO_SHOW_AFTER:-1m}"
WORKFORCE_SCHEDULING_ATTENDANCE_SWEEP_INTERVAL="${WORKFORCE_SCHEDULING_ATTENDANCE_SWEEP_INTERVAL:-2s}"

# ---- shift projection (features/shift_projection.feature) ----------------
# Off by default in every service (wes ADR 0060, workforce ADR 0049,
# warehouse-planning ADR 0031); the harness switches it on with second-scale
# intervals. Inputs older than 3x their interval read STALE, hence 5s. The
# plan-rate fallback is on because an observed rate needs real shift time.
PATH_BACKLOG_INTERVAL="1s"
PATH_HEADCOUNT_INTERVAL="1s"
MOVE_RECOMMENDATIONS_ENABLED="true"
SHIFT_PROJECTION_INTERVAL="2s"
SHIFT_PROJECTION_BACKLOG_INTERVAL="5s"
SHIFT_PROJECTION_HEADCOUNT_INTERVAL="5s"
WAREHOUSE_PLANNING_PATH_BACKLOG_CONSUMER_GROUP="warehouse-planning-path-backlog-${E2E_CONSUMER_GROUP_SUFFIX}"
WAREHOUSE_PLANNING_PATH_HEADCOUNT_CONSUMER_GROUP="warehouse-planning-path-headcount-${E2E_CONSUMER_GROUP_SUFFIX}"

# ---- misc -----------------------------------------------------------
HEALTH_TIMEOUT_SECS=60

# ---- network-fulfillment fixtures ------------------------------------
# The ACL dictionary (network product id -> SKU) and the stub demand this
# harness feeds network-fulfillment's poller. Both live in THIS repo
# (fixtures/network-fulfillment/), not in network-fulfillment's own repo:
# they are e2e-test data this harness owns, the same way
# PATH_CATALOGUE_FILE above is warehouse-infra's fixture, not a sibling
# service's. NETWORK_SEED_FILE's networkRef/site/SKU values are picked to
# match the fixed SKUs this file's own PRODUCT_TRANSLATION_FILE maps, and
# the network-fulfillment.feature scenario receives/stows those same SKUs
# in inventory-storage before asserting on the resulting NetworkOrder.
NETWORK_PRODUCT_TRANSLATION_FILE="${WORKSPACE_ROOT}/fixtures/network-fulfillment/product-translation.json"
NETWORK_SEED_FILE="${WORKSPACE_ROOT}/fixtures/network-fulfillment/seed-demand.json"
