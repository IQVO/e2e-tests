#!/usr/bin/env bash
# e2e-tests/scripts/05-down-services.sh
#
# Stops only the processes started by this harness (the 21 HTTP processes,
# their 7 MCP servers, and warehouse-ops-agent), via lib.sh's PID-file
# based stop_service — never a blind pkill.
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1091
source "${SCRIPT_DIR}/lib.sh"

for service in customer-ordering order-sourcing delivery-promise vendor-connectivity offer-availability equipment-management last-mile shipping-tracking linehaul node-topology outbound-shipping yard-relay yard-management dock-scheduling ops-agent workforce-mcp execution-mcp wes-mcp inventory-mcp facility-mcp labor-mcp order-mcp nip workforce-scheduling planning network order workforce labor execution wes inventory slotting-optimization inbound-receiving product-master facility process-path exceptions returns; do
  stop_service "${service}"
done
rm -f "${RUN_DIR}/consumer-group-suffix"
ok "e2e service processes stopped"
