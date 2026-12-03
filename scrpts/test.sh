set -a && source .env && set +a
echo "${#CF_AIG_TOKEN} ${#SUBCONSCIOUS_API_KEY}"

curl -sS -i \
  "https://gateway.ai.cloudflare.com/v1/${CLOUDFLARE_ACCOUNT_ID}/default/custom-subconscious/v1/chat/completions" \
  -H "cf-aig-authorization: Bearer ${CF_AIG_TOKEN}" \
  -H "Authorization: Bearer ${SUBCONSCIOUS_API_KEY}" \
  -H "Content-Type: application/json" \
  -d '{"model":"subconscious/glm-5.3","messages":[{"role":"user","content":"ping"}]}' \
  | grep -vi '^set-cookie'
