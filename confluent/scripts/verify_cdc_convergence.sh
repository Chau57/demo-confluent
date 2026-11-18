#!/usr/bin/env bash
set -Eeuo pipefail

TIMEOUT="${1:-60}"
SOURCE_CONTAINER="${SOURCE_CONTAINER:-retail-source-db}"
TARGET_CONTAINER="${TARGET_CONTAINER:-retail-confluent-target-db}"
deadline=$((SECONDS + TIMEOUT))

tables=(
  categories products stores customers inventory_balances restocks stock_transfers
  sales_orders sales_order_items sales_returns sales_return_items
)
keys=(
  category_id product_id store_id customer_id "store_id, product_id" restock_id transfer_id
  order_id order_item_id return_id return_item_id
)

fingerprint() {
  local container="$1" database="$2" table="$3" order_by="$4"
  docker exec "${container}" psql -U retail_user -d "${database}" -At -v ON_ERROR_STOP=1 -c     "SELECT count(*) || '|' || coalesce(md5(string_agg((to_jsonb(t) - 'replicated_at')::text, '|' ORDER BY ${order_by})), '') FROM ${table} AS t;"
}

while (( SECONDS <= deadline )); do
  mismatches=0
  for index in "${!tables[@]}"; do
    table="${tables[$index]}"
    source="$(fingerprint "${SOURCE_CONTAINER}" retail_source "${table}" "${keys[$index]}")"
    target="$(fingerprint "${TARGET_CONTAINER}" retail_confluent_target "${table}" "${keys[$index]}")"
    if [[ "${source}" == "${target}" ]]; then
      printf '%-28s MATCH %s\n' "${table}" "${source%%|*}"
    else
      printf '%-28s WAIT source=%s target=%s\n' "${table}" "${source}" "${target}"
      mismatches=$((mismatches + 1))
    fi
  done
  (( mismatches == 0 )) && { echo "All CDC replica tables converged."; exit 0; }
  sleep 2
done

echo "CDC replica did not converge within ${TIMEOUT}s." >&2
exit 1
