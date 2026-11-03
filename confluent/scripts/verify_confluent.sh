#!/usr/bin/env bash
set -Eeuo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

echo "== RetailSync CDC connector status =="
bash "${SCRIPT_DIR}/cdc_lifecycle.sh" status
echo
echo "== RetailSync CDC source/replica convergence =="
bash "${SCRIPT_DIR}/verify_cdc_convergence.sh" "${1:-60}"
