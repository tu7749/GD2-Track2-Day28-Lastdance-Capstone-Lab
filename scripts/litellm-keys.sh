#!/usr/bin/env bash
# Tạo virtual key riêng cho từng service (có ngân sách). Idempotent: key đã tồn tại thì cập nhật ngân sách.
set -euo pipefail
cd "$(dirname "$0")/.."
source scripts/lib.sh
MK=$(envval LITELLM_MASTER_KEY)
U=http://127.0.0.1:28108
mk() {  # alias key budget models [mcp_servers_json]
  local perm=""
  [ -n "${5:-}" ] && perm=",\"object_permission\":{\"mcp_servers\":$5}"
  local body="{\"key\":\"$2\",\"key_alias\":\"$1\",\"max_budget\":$3,\"models\":$4,\"metadata\":{\"service\":\"$1\"}$perm}"
  code=$(curl -s -o .work/key.out -w '%{http_code}' -X POST "$U/key/generate" -H "Authorization: Bearer $MK" -H 'Content-Type: application/json' -d "$body")
  if [ "$code" != 200 ]; then
    code=$(curl -s -o .work/key.out -w '%{http_code}' -X POST "$U/key/update" -H "Authorization: Bearer $MK" -H 'Content-Type: application/json' \
      -d "{\"key\":\"$2\",\"max_budget\":$3,\"models\":$4$perm}")
  fi
  printf '  key %-15s budget=%-4s -> HTTP %s\n' "$1" "$3" "$code"
  rm -f .work/key.out
}
mk agent-api      "$(envval AGENT_LLM_KEY)"     1.0 '["llm","embed"]' '["mcp_data","mcp_knowledge","mcp_actions"]'
mk research-agent "$(envval RESEARCH_LLM_KEY)"  0.5 '["llm"]'
mk pipeline       "$(envval PIPELINE_LLM_KEY)"  0.1 '["embed"]'
mk mcp-knowledge  "$(envval KNOWLEDGE_LLM_KEY)" 0.1 '["embed"]'
