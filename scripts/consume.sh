#!/usr/bin/env bash
# Terminal consumer helper for Nokia SR OS telemetry topics in Apache Kafka.
#
# Usage:
#   ./scripts/consume.sh                                      # Tail all sros.* topics
#   ./scripts/consume.sh sros.bgp-state                       # Tail a single topic
#   ./scripts/consume.sh sros.bgp-state --from-beginning      # Replay from earliest offset
#   ./scripts/consume.sh --from-beginning --max-messages 5    # Replay 5 events across all topics

set -euo pipefail

usage() {
  cat <<'EOF'
Usage: ./scripts/consume.sh [TOPIC] [KAFKA_CONSUMER_FLAGS...]

Consume and pretty-print JSON telemetry messages from the lab Kafka broker.

Arguments:
  TOPIC                 Optional Kafka topic name (e.g., sros.port-state, sros.bgp-state).
                        Omit to consume all telemetry topics matching 'sros\..*'.
  KAFKA_CONSUMER_FLAGS  Extra flags forwarded to kafka-console-consumer.sh
                        (e.g., --from-beginning, --max-messages 5).
EOF
}

if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
  usage
  exit 0
fi

TOPIC=""
if [[ $# -gt 0 && "${1}" != -* ]]; then
  TOPIC="$1"
  shift
fi

CONSUMER_ARGS=(
  --bootstrap-server kafka:29092
  --formatter-property print.key=true
  --formatter-property "key.separator=	"
)

if [[ -n "${TOPIC}" ]]; then
  CONSUMER_ARGS+=(--topic "${TOPIC}")
else
  CONSUMER_ARGS+=(--include 'sros\..*')
fi

if [[ $# -gt 0 ]]; then
  CONSUMER_ARGS+=("$@")
fi

if ! docker inspect -f '{{.State.Running}}' kafka 2>/dev/null | grep -qx true; then
  echo "ERROR: container 'kafka' is not running. Start the lab with 'make up'." >&2
  exit 1
fi

HAS_JQ=false
if command -v jq >/dev/null 2>&1; then
  HAS_JQ=true
fi

docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh "${CONSUMER_ARGS[@]}" | \
  while IFS= read -r line; do
    [[ -z "${line}" ]] && continue

    if [[ "${line}" == *$'\t'* ]]; then
      key="${line%%$'\t'*}"
      payload="${line#*$'\t'}"
    else
      key=""
      payload="${line}"
    fi

    if [[ "${HAS_JQ}" == true ]]; then
      if topic_from_msg="$(printf '%s\n' "${payload}" | jq -er 'if type == "object" and has("name") then "sros." + .name else empty end' 2>/dev/null)"; then
        display_topic="${TOPIC:-${topic_from_msg}}"
      else
        display_topic="${TOPIC:-unknown}"
      fi

      if [[ -n "${key}" && "${key}" != "null" ]]; then
        printf '=== topic: %s | key: %s ===\n' "${display_topic}" "${key}"
      else
        printf '=== topic: %s ===\n' "${display_topic}"
      fi

      if ! printf '%s\n' "${payload}" | jq . 2>/dev/null; then
        printf '%s\n' "${payload}"
      fi
    else
      if [[ -n "${TOPIC}" ]]; then
        printf '[%s] %s\n' "${TOPIC}" "${line}"
      else
        printf '%s\n' "${line}"
      fi
    fi
  done
