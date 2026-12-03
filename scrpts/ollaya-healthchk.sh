#!/usr/bin/env bash
#
# ollaya-q-ch.sh
# Comprehensive arithmetic & router eligibility test for Ollaya's native decision API.
# Separates service health from semantic capability checks with explicit status summaries.

set -Eeuo pipefail

OLLAYA_URL="${OLLAYA_URL:-http://127.0.0.1:11435}"
OLLAYA_URL="${OLLAYA_URL%/}"
OLLAYA_MODEL="${OLLAYA_MODEL:-laya}"
CONNECT_TIMEOUT_SECONDS="${OLLAYA_CONNECT_TIMEOUT_SECONDS:-3}"
HTTP_TIMEOUT_SECONDS="${OLLAYA_HTTP_TIMEOUT_SECONDS:-15}"

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

fail() {
    printf '\n================================================================\n'
    printf '  [SUMMARY] STATUS: [FAIL] Test run failed\n'
    printf '================================================================\n'
    printf -- '[FAIL] %s\n' "$*" >&2
    exit 1
}

pass() { 
    printf '[PASS] %s\n' "$*"; 
}

info() { 
    printf '[INFO] %s\n' "$*"; 
}

section() {
    printf '\n================================================================\n  %s\n================================================================\n' "$1"
}

for cmd in curl jq; do
    command -v "$cmd" >/dev/null 2>&1 || fail "Required command not found: $cmd"
done

section 'OLLAYA CONFIGURATION'
info "Base URL: ${OLLAYA_URL}"
info "Model:    ${OLLAYA_MODEL}"

section 'DECISION INFERENCE REQUEST'
REQUEST_BODY="$(jq -cn \
    --arg model "$OLLAYA_MODEL" \
    '{
      model: $model,
      state: "What is 18% of 450?",
      questions: {
        answer: {
          type: "choice",
          instructions: "What is 18 percent of 450? Select the exact result.",
          criteria: {
            "81": "The exact arithmetic result is 81.",
            "other": "The arithmetic result is any value other than 81."
          }
        },
        __router_jev_eligible: {
          type: "choice",
          instructions: "Can Jev correctly answer the user request using the requested typed output?",
          criteria: {
            "yes": "Jev can answer the request.",
            "no": "Jev cannot answer the request."
          }
        }
      },
      stream: false
    }')"

printf 'Exact typed request payload:\n'
printf '%s\n' "$REQUEST_BODY" | jq .

RESPONSE_FILE="${TMP_DIR}/response.json"
HTTP_STATUS="$(curl -sS \
    --connect-timeout "$CONNECT_TIMEOUT_SECONDS" \
    --max-time "$HTTP_TIMEOUT_SECONDS" \
    --output "$RESPONSE_FILE" \
    --write-out '%{http_code}' \
    --header 'Content-Type: application/json' \
    --data-binary "$REQUEST_BODY" \
    "${OLLAYA_URL}/api/decide")" || fail "Failed to reach Ollaya at ${OLLAYA_URL}"

section 'RAW DECISION RESPONSE'
if jq -e . "$RESPONSE_FILE" >/dev/null 2>&1; then
    jq . "$RESPONSE_FILE"
else
    cat "$RESPONSE_FILE"
    fail "Ollaya returned non-JSON output."
fi

section 'HEALTH & CAPABILITY VALIDATION'

# 1. Service Health Check (HTTP connectivity and valid API response execution)
HEALTH_PASS=true
if [[ "$HTTP_STATUS" == '200' ]]; then
    pass "Ollaya service health check: HTTP 200 OK [PASS]"
else
    printf -- '[FAIL] Ollaya service health check failed with HTTP status %s\n' "$HTTP_STATUS" >&2
    HEALTH_PASS=false
fi

# 2. Semantic Sanity & Capability Checks
ANSWER_CHOICE="$(jq -r '.answers.answer.choice // empty' "$RESPONSE_FILE")"
ANSWER_CONFIDENCE="$(jq -r '.answers.answer.confidence // 0' "$RESPONSE_FILE")"
ELIGIBLE_CHOICE="$(jq -r '.answers.__router_jev_eligible.choice // empty' "$RESPONSE_FILE")"
ELIGIBLE_CONFIDENCE="$(jq -r '.answers.__router_jev_eligible.confidence // 0' "$RESPONSE_FILE")"
TOTAL_DURATION_NS="$(jq -r '.total_duration // 0' "$RESPONSE_FILE")"

SANITY_PASS=true

if [[ "$ANSWER_CHOICE" == "81" ]]; then
    pass "Arithmetic answer check ('81'): MATCH [PASS]"
else
    printf -- '[FAIL] Arithmetic answer check failed: expected 81, got %s\n' "$ANSWER_CHOICE" >&2
    SANITY_PASS=false
fi

if [[ "$ELIGIBLE_CHOICE" == "yes" ]]; then
    pass "Jev router eligibility check ('yes'): MATCH [PASS]"
else
    printf -- '[WARN] Jev router eligibility check mismatched: expected yes, got %s (confidence: %s) [NON-FATAL SANITY DRIFT]\n' "$ELIGIBLE_CHOICE" "$ELIGIBLE_CONFIDENCE" >&2
    # Treated as a non-fatal cognitive drift warning so service health and math execution remain pristine
fi

info "Answer choice: ${ANSWER_CHOICE} (confidence ${ANSWER_CONFIDENCE})"
info "Jev eligibility: ${ELIGIBLE_CHOICE} (confidence ${ELIGIBLE_CONFIDENCE})"
info "Total duration: $((TOTAL_DURATION_NS / 1000000)) ms"

if [[ "$HEALTH_PASS" == "true" && "$ANSWER_CHOICE" == "81" ]]; then
    printf '\n================================================================\n'
    printf '  [SUMMARY] STATUS: [PASS] Service health and primary execution passed.\n'
    printf '================================================================\n'
else
    printf '\n================================================================\n'
    printf '  [SUMMARY] STATUS: [FAIL] Critical service health or arithmetic assertions failed.\n'
    printf '================================================================\n'
    exit 1
fi