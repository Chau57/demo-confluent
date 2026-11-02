#!/usr/bin/env bash
set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"
COMPOSE_FILE="${ROOT_DIR}/infrastructure/docker-compose.yml"
EXECUTE=false
REMOVE_VOLUMES=false
ASSUME_YES=false
VOLUME_CONFIRMATION=""

compose() {
  docker compose -f "${COMPOSE_FILE}" "$@"
}

for arg in "$@"; do
  case "${arg}" in
    --execute) EXECUTE=true ;;
    --volumes) REMOVE_VOLUMES=true ;;
    --yes) ASSUME_YES=true ;;
    --confirm-volumes=*) VOLUME_CONFIRMATION="${arg#*=}" ;;
    --dry-run) EXECUTE=false ;;
    *) echo "Usage: $0 [--dry-run|--execute] [--volumes] [--yes] [--confirm-volumes=delete-retailsync-volumes]" >&2; exit 2 ;;
  esac
done

echo "RetailSync cleanup plan:"
echo "- Stop and remove containers/networks from Compose project 'retailsync'."
if [[ "${REMOVE_VOLUMES}" == true ]]; then
  echo "- DELETE project named volumes and their persistent database/Kafka data."
else
  echo "- Preserve all named volumes and persistent data."
fi
echo "- No cloud, non-Compose, or unrelated resources will be touched."
compose ps -a || true

if [[ "${EXECUTE}" != true ]]; then
  echo "Dry run only. Re-run with --execute to apply this plan."
  exit 0
fi

if [[ "${REMOVE_VOLUMES}" == true && "${VOLUME_CONFIRMATION}" != "delete-retailsync-volumes" ]]; then
  echo "Volume deletion requires --volumes and --confirm-volumes=delete-retailsync-volumes." >&2
  exit 1
fi

if [[ "${ASSUME_YES}" != true ]]; then
  [[ -t 0 ]] || { echo "Interactive confirmation required, or pass --yes." >&2; exit 1; }
  read -r -p "Type 'destroy retailsync' to continue: " confirmation
  [[ "${confirmation}" == "destroy retailsync" ]] || { echo "Cleanup cancelled."; exit 1; }
fi

args=(down --remove-orphans)
[[ "${REMOVE_VOLUMES}" == true ]] && args+=(--volumes)
compose "${args[@]}"

remaining="$(compose ps -a --quiet 2>/dev/null || true)"
if [[ -n "${remaining}" ]]; then
  echo "Cleanup incomplete; project containers remain:" >&2
  compose ps -a >&2
  exit 1
fi

echo "Local Compose resources were removed successfully."
if [[ "${REMOVE_VOLUMES}" != true ]]; then
  echo "Named volumes were preserved and remain recoverable on the next provision."
fi
echo "This command does not inspect or change cloud resources or cloud billing."
