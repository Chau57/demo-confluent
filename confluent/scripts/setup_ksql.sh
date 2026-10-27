#!/usr/bin/env bash
set -e

KSQL_URL="${1:-http://localhost:8088}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
KSQL_FILE="$SCRIPT_DIR/../ksql/01_retail_streams.sql"

echo "Checking ksqlDB Server at $KSQL_URL..."
for i in {1..30}; do
  if curl -s "$KSQL_URL/info" > /dev/null 2>&1; then
    echo "ksqlDB Server is ready."
    break
  fi
  echo "Waiting for ksqlDB ($i/30)..."
  sleep 3
done

if [ ! -f "$KSQL_FILE" ]; then
  echo "ksql file not found: $KSQL_FILE"
  exit 1
fi

echo "Deploying ksqlDB statements from $KSQL_FILE..."

# Execute statements via ksql REST endpoint
while IFS=';' read -d ';' -r stmt || [ -n "$stmt" ]; do
  # clean leading/trailing whitespace and comments
  cleaned=$(echo "$stmt" | sed '/^\s*--/d' | sed '/^\s*$/d')
  if [ -z "$cleaned" ]; then continue; fi
  if [[ "$cleaned" =~ ^SET ]]; then continue; fi

  echo "Executing: $(echo "$cleaned" | head -n 1 | cut -c 1-60)..."
  payload=$(jq -n --arg ksql "$cleaned;" --arg reset "earliest" '{ksql: $ksql, streamsProperties: {"ksql.streams.auto.offset.reset": $reset}}')
  curl -s -X POST "$KSQL_URL/ksql" \
    -H "Content-Type: application/vnd.ksql.v1+json" \
    -d "$payload" > /dev/null || true
done < "$KSQL_FILE"

echo "ksqlDB topology deployed. Open Confluent Control Center at http://localhost:9021"
