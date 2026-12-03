#!/usr/bin/env bash
#
# smoke-test.sh
# Core routing pipeline smoke test. Verifies router liveness, decision routing,
# and valid execution response without external observability dependencies.

set -Eeuo pipefail

ROUTER_URL="${ROUTER_URL:-http://127.0.0.1:8080/v1/decisions}"
CONNECT_TIMEOUT_SECONDS="${CONNECT_TIMEOUT_SECONDS:-3}"
HTTP_TIMEOUT_SECONDS="${HTTP_TIMEOUT_SECONDS:-30}"

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

fail() {
    printf '\n================================================================\n'
    printf '  [SUMMARY] STATUS: [FAIL] Smoke test failed\n'
    printf '================================================================\n'
    printf -- '[FAIL] %s\n' "$*" >&2
    exit 1
}

pass() { printf '[PASS] %s\n' "$*"; }
info() { printf '[INFO] %s\n' "$*"; }
section() {
    printf '\n================================================================\n  %s\n================================================================\n' "$1"
}

for cmd in curl jq; do
    command -v "$cmd" >/dev/null 2>&1 || fail "Required command not found: $cmd"
done

UNIQUE_KEY="smoke-$(uuidgen 2>/dev/null | tr '[:upper:]' '[:lower:]' || date +%s)"
PROMPT="What is 18% of 450? [${UNIQUE_KEY}]"

section 'SMOKE TEST CONFIGURATION'
info "Router URL: ${ROUTER_URL}"
info "Prompt:     ${PROMPT}"

REQUEST_BODY="$(jq -cn --arg prompt "$PROMPT" '{ prompt: $prompt }')"

section 'ROUTER REQUEST'
printf '%s\n' "$REQUEST_BODY" | jq .

RESPONSE_FILE="${TMP_DIR}/response.json"
HTTP_STATUS="$(curl -sS \
    --connect-timeout "$CONNECT_TIMEOUT_SECONDS" \
    --max-time "$HTTP_TIMEOUT_SECONDS" \
    --output "$RESPONSE_FILE" \
    --write-out '%{http_code}' \
    --header 'Content-Type: application/json' \
    --data-binary "$REQUEST_BODY" \
    "$ROUTER_URL")" || fail "Failed to reach router at ${ROUTER_URL}"

section 'ROUTER RESPONSE'
if jq -e . "$RESPONSE_FILE" >/dev/null 2>&1; then
    jq . "$RESPONSE_FILE"
else
    cat "$RESPONSE_FILE"
    fail "Router returned non-JSON output."
fi

[[ "$HTTP_STATUS" == '200' ]] || fail "Router returned HTTP ${HTTP_STATUS}"
pass "Router returned HTTP 200"

# Verify response contains expected answer (81) and done=true
DONE_FLAG="$(jq -r '.done // false' "$RESPONSE_FILE")"
RESPONSE_TEXT="$(jq -r '.response // empty' "$RESPONSE_FILE")"

if [[ "$DONE_FLAG" == "true" && "$RESPONSE_TEXT" == *"81"* ]]; then
    pass "Response validation passed (done=true, contains '81')"
    printf '\n================================================================\n'
    printf '  [SUMMARY] STATUS: [PASS] Core routing pipeline is operational.\n'
    printf '================================================================\n'
else
    fail "Response validation failed: done=${DONE_FLAG}, response did not contain expected result '81'"
fi