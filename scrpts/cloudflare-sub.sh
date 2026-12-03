curl -sS -X POST \
  "https://api.cloudflare.com/client/v4/accounts/${CLOUDFLARE_ACCOUNT_ID}/ai/v1/chat/completions" \
  -H "Authorization: Bearer ${CLOUDFLARE_API_TOKEN}" \
  -H "Content-Type: application/json" \
  -H "cf-aig-gateway-id: default" \
  -H "cf-aig-allowed-providers: subconscious" \
  -d '{
    "model": "deepseek-ai/deepseek-v4.1-flash-1017",
    "messages": [
      {"role": "user", "content": "Reply with exactly: OvenRouter is connected."}
    ],
    "max_tokens": 32,
    "temperature": 0
  }'
