#!/usr/bin/env bash
set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"
CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
COMMAND="${1:-status}"

connectors=(
  retailsync-debezium-reference
  retailsync-debezium-transactions
  retailsync-jdbc-sink-categories
  retailsync-jdbc-sink-stores
  retailsync-jdbc-sink-customers
  retailsync-jdbc-sink-products
  retailsync-jdbc-sink-sales-orders
  retailsync-jdbc-sink-sales-order-items
  retailsync-jdbc-sink-sales-returns
  retailsync-jdbc-sink-sales-return-items
  retailsync-jdbc-sink-inventory-balances
  retailsync-jdbc-sink-restocks
  retailsync-jdbc-sink-stock-transfers
)
topics=(
  retailsync.cdc.categories retailsync.cdc.products retailsync.cdc.stores
  retailsync.cdc.customers retailsync.cdc.inventory_balances
  retailsync.cdc.restocks retailsync.cdc.stock_transfers retailsync.cdc.sales_orders
  retailsync.cdc.sales_order_items retailsync.cdc.sales_returns
  retailsync.cdc.sales_return_items
)

status() {
  command -v curl >/dev/null 2>&1 || { echo "Missing required command: curl" >&2; return 1; }
  command -v jq >/dev/null 2>&1 || { echo "Missing required command: jq" >&2; return 1; }
  local result=0 name response state
  for name in "${connectors[@]}"; do
    if ! response="$(curl -fsS "${CONNECT_URL}/connectors/${name}/status" 2>/dev/null)"; then
      printf '%-52s MISSING\n' "${name}"
      result=1
      continue
    fi
    state="$(jq -r '
      [.connector.state, (.tasks[]?.state)] |
      if any(. == "FAILED") then "FAILED"
      elif length > 1 and all(. == "RUNNING") then "RUNNING"
      elif any(. == "PAUSED") then "PAUSED"
      else "UNKNOWN" end
    ' <<<"${response}")"
    printf '%-52s %s\n' "${name}" "${state}"
    [[ "${state}" == "RUNNING" ]] || result=1
  done
  return "${result}"
}

cleanup() {
  [[ "${2:-}" == "--execute" ]] || {
    echo "Dry run: would delete only the ${#connectors[@]} named RetailSync CDC connectors."
    echo "Re-run: $0 cleanup --execute [--topics --confirm-topics=delete-retailsync-cdc-topics]"
    return 0
  }
  local name remove_topics=false confirmation=""
  for arg in "${@:3}"; do
    case "${arg}" in
      --topics) remove_topics=true ;;
      --confirm-topics=*) confirmation="${arg#*=}" ;;
      *) echo "Unknown cleanup option: ${arg}" >&2; return 2 ;;
    esac
  done
  for name in "${connectors[@]}"; do
    curl -fsS -X DELETE "${CONNECT_URL}/connectors/${name}" >/dev/null 2>&1 || true
    echo "Deleted connector if present: ${name}"
  done
  if [[ "${remove_topics}" == true ]]; then
    [[ "${confirmation}" == "delete-retailsync-cdc-topics" ]] || {
      echo "Topic deletion requires --confirm-topics=delete-retailsync-cdc-topics." >&2
      return 1
    }
    for name in "${topics[@]}"; do
      docker exec retail-kafka kafka-topics --bootstrap-server kafka:29092 --delete --if-exists --topic "${name}"
    done
  fi
}

case "${COMMAND}" in
  deploy) bash "${SCRIPT_DIR}/register_connectors.sh"; status ;;
  status) status ;;
  converge) bash "${SCRIPT_DIR}/verify_cdc_convergence.sh" "${@:2}" ;;
  cleanup) cleanup "$@" ;;
  *) echo "Usage: $0 {deploy|status|converge|cleanup}" >&2; exit 2 ;;
esac
