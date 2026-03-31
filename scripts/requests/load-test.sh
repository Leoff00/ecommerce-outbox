#!/usr/bin/env bash

set -euo pipefail

API_URL="${API_URL:-http://localhost:8080/orders}"
TOTAL_REQUESTS="${TOTAL_REQUESTS:-10000}"
CONCURRENCY="${CONCURRENCY:-1000}" 
AMOUNT_MIN="${AMOUNT_MIN:-20}" 
AMOUNT_MAX="${AMOUNT_MAX:-500}"

if ! command -v curl >/dev/null 2>&1; then
  echo "curl nao encontrado"
  exit 1
fi

if ! command -v uuidgen >/dev/null 2>&1; then
  echo "uuidgen nao encontrado"
  exit 1
fi

run_request() {
  local request_number="$1"
  local customer_id="customer-$(uuidgen)"
  local cents=$(( RANDOM % ((AMOUNT_MAX - AMOUNT_MIN + 1) * 100) + (AMOUNT_MIN * 100) ))
  local amount
  amount="$(printf '%d.%02d' $(( cents / 100 )) $(( cents % 100 )))"
  local key
  key="$(uuidgen)"

  curl --silent --show-error --output /tmp/outbox-load-"${request_number}".json \
    --write-out "%{http_code}\n" \
    --request POST "${API_URL}" \
    --header "Content-Type: application/json" \
    --header "Idempotency-Key: ${key}" \
    --data "{\"customer_id\":\"${customer_id}\",\"amount\":${amount}}"
}

export -f run_request
export API_URL AMOUNT_MIN AMOUNT_MAX

echo "Executando ${TOTAL_REQUESTS} requisicoes com concorrencia ${CONCURRENCY}"

seq 1 "${TOTAL_REQUESTS}" | xargs -I{} -P "${CONCURRENCY}" bash -c 'run_request "$@"' _ {} \
  | awk '
      { total += 1; codes[$1] += 1 }
      END {
        print "Resumo:"
        print "Total:", total
        for (code in codes) {
          print "HTTP " code ":", codes[code]
        }
      }
    '
