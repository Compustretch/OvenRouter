curl -i --connect-timeout 10 --max-time 15 -X POST \
  "https://api.cloudflare.com/client/v4/accounts/${CLOUDFLARE_ACCOUNT_ID}/ai-gateway/custom-providers" \
  -H "Authorization: Bearer ${CLOUDFLARE_API_TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "Subconscious",
    "slug": "subconscious",
    "base_url": "https://api.subconscious.dev",
    "description": "Subconscious OpenAI-compatible inference",
    "enable": true
  }'
