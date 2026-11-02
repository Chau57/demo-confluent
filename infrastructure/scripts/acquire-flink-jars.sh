#!/usr/bin/env bash
set -Eeuo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"
FLINK_LIB="${ROOT_DIR}/confluent/flink/lib"
ARTIFACTS=(
  "ad001ada5a43aca44341790a1e28135c808034be2e6b6b47e0394ad8d4d2bf0b|https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.1.0-1.18/flink-sql-connector-kafka-3.1.0-1.18.jar|flink-sql-connector-kafka-3.1.0-1.18.jar"
  "86259359792b71d72c40e5d9b1b03d2ef5bc5b57d5775db90316e6fb611d144f|https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-avro-confluent-registry/1.18.1/flink-sql-avro-confluent-registry-1.18.1.jar|flink-sql-avro-confluent-registry-1.18.1.jar"
)
command -v curl >/dev/null 2>&1 || { echo "Missing required command: curl" >&2; exit 1; }
sha256() {
  if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1" | awk '{print tolower($1)}'
  elif command -v shasum >/dev/null 2>&1; then shasum -a 256 "$1" | awk '{print tolower($1)}'
  elif command -v openssl >/dev/null 2>&1; then openssl dgst -sha256 "$1" | awk '{print tolower($NF)}'
  else echo "A SHA-256 tool is required (sha256sum, shasum, or openssl)." >&2; return 1
  fi
}
mkdir -p "${FLINK_LIB}"
temporary_file=""
cleanup() { [[ -z "${temporary_file}" ]] || rm -f -- "${temporary_file}"; }
trap cleanup EXIT
for artifact in "${ARTIFACTS[@]}"; do
  IFS='|' read -r expected url filename <<< "${artifact}"
  destination="${FLINK_LIB}/${filename}"
  if [[ -f "${destination}" && "$(sha256 "${destination}")" == "${expected}" ]]; then
    echo "Verified Flink dependency: ${filename}"
    continue
  fi
  [[ ! -e "${destination}" ]] || echo "Replacing invalid Flink dependency: ${filename}" >&2
  temporary_file="$(mktemp "${FLINK_LIB}/.${filename}.tmp.XXXXXX")"
  curl --fail --location --silent --show-error --retry 3 --output "${temporary_file}" "${url}"
  actual="$(sha256 "${temporary_file}")"
  [[ "${actual}" == "${expected}" ]] || { echo "Checksum mismatch for ${filename}: expected ${expected}, got ${actual}" >&2; exit 1; }
  chmod 0644 "${temporary_file}"
  mv -f -- "${temporary_file}" "${destination}"
  temporary_file=""
  echo "Installed verified Flink dependency: ${filename}"
done
