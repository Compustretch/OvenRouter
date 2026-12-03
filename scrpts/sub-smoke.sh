curl -sS -w "\nHTTP_STATUS:%{http_code}\n" -X POST \
  "https://gateway.ai.cloudflare.com/v1/${CLOUDFLARE_ACCOUNT_ID}/default/custom-subconscious/v1/chat/completions" \
  -H "Authorization: Bearer ${SUBCONSCIOUS_API_KEY}" \
  -H "cf-aig-authorization: Bearer ${CF_AIG_TOKEN:-${CLOUDFLARE_API_TOKEN}}" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "subconscious-default",
    "messages": [{"role": "user", "content": "ping"}]
  }'
