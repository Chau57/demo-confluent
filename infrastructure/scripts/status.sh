#!/usr/bin/env bash
set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"
COMPOSE_FILE="${ROOT_DIR}/infrastructure/docker-compose.yml"

compose() {
  docker compose -f "${COMPOSE_FILE}" "$@"
}

command -v docker >/dev/null 2>&1 || { echo "Docker: UNKNOWN (command missing)"; exit 1; }
docker info >/dev/null 2>&1 || { echo "Docker: STOPPED"; exit 1; }
result=0

echo "== Compose services =="
declare -A observed=()
while IFS='|' read -r service state health; do
  [[ -n "${service}" ]] || continue
  observed["${service}"]=1
  if [[ "${state}" == "running" && "${health}" != "unhealthy" ]]; then
    label=RUNNING
  elif [[ "${state}" == "dead" || "${health}" == "unhealthy" ]]; then
    label=FAILED
    result=1
  elif [[ "${state}" == "exited" || "${state}" == "created" ]]; then
    label=STOPPED
  else
    label=UNKNOWN
    result=1
  fi
  printf '%-30s %s (state=%s health=%s)\n' "${service}" "${label}" "${state:-none}" "${health:-none}"
done < <(compose ps -a --format '{{.Service}}|{{.State}}|{{.Health}}' 2>/dev/null || true)

while read -r service; do
  [[ -n "${observed[${service}]:-}" ]] || printf '%-30s STOPPED\n' "${service}"
done < <(compose config --services)

echo "== Kafka Connect =="
if ! command -v curl >/dev/null 2>&1 || ! curl -fsS http://localhost:8083/connectors >/dev/null 2>&1; then
  echo "Kafka Connect API: STOPPED"
  result=1
elif ! command -v jq >/dev/null 2>&1; then
  echo "Kafka Connect API: RUNNING (connector states UNKNOWN; jq missing)"
  result=1
else
  while read -r connector; do
    state="$(curl -fsS "http://localhost:8083/connectors/${connector}/status" | jq -r '
      [.connector.state, (.tasks[]?.state)] |
      if any(. == "FAILED") then "FAILED"
      elif length > 0 and all(. == "RUNNING") then "RUNNING"
      elif any(. == "PAUSED") then "STOPPED"
      else "UNKNOWN"
      end
    ')"
    printf '%-40s %s\n' "${connector}" "${state}"
    [[ "${state}" == "RUNNING" ]] || result=1
  done < <(curl -fsS http://localhost:8083/connectors | jq -r '.[]')
fi

echo "== Flink =="
if ! command -v curl >/dev/null 2>&1 || ! curl -fsS http://localhost:8082/jobs/overview >/dev/null 2>&1; then
  echo "Flink REST API: STOPPED"
  result=1
elif command -v jq >/dev/null 2>&1; then
  count="$(curl -fsS http://localhost:8082/jobs/overview | jq '.jobs | length')"
  echo "Flink REST API: RUNNING (${count} jobs)"
  curl -fsS http://localhost:8082/jobs/overview | jq -r '.jobs[]? | "\(.name): \(.state)"'
else
  echo "Flink REST API: RUNNING (job states UNKNOWN; jq missing)"
  result=1
fi

echo "== PostgreSQL =="
if compose exec -T postgres-source pg_isready -U retail_user -d retail_source >/dev/null 2>&1; then
  echo "Source database: RUNNING"
else
  echo "Source database: STOPPED"
  result=1
fi
if compose exec -T postgres-confluent-target pg_isready -U retail_user -d retail_confluent_target >/dev/null 2>&1; then
  echo "Target database: RUNNING"
else
  echo "Target database: STOPPED"
  result=1
fi

exit "${result}"
