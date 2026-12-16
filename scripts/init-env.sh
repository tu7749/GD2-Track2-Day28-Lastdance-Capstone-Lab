#!/usr/bin/env bash
# Sinh .env với secret ngẫu nhiên (chỉ tạo nếu chưa có; idempotent). Không bao giờ in giá trị ra màn hình.
set -euo pipefail
cd "$(dirname "$0")/.."
rand() { python3 -c "import secrets;print(secrets.token_hex($1))" 2>/dev/null || openssl rand -hex "$1"; }
if [ ! -f .env ]; then
  umask 077
  {
    echo "# Sinh tự động bởi scripts/init-env.sh — KHÔNG commit"
    for v in PG_ADMIN_PASSWORD CDC_PASSWORD INGEST_DB_PASSWORD APP_DB_PASSWORD AIRFLOW_DB_PASSWORD \
             LITELLM_DB_PASSWORD LANGFUSE_DB_PASSWORD AGENT_DB_PASSWORD MINIO_ROOT_PASSWORD QDRANT_API_KEY \
             JWT_SECRET PIPELINE_TOKEN SANDBOX_TOKEN A2A_TOKEN ANALYST_PASSWORD VIEWER_PASSWORD ADMIN_PASSWORD \
             CLICKHOUSE_PASSWORD REDIS_PASSWORD LANGFUSE_SALT NEXTAUTH_SECRET GRAFANA_ADMIN_PASSWORD \
             LANGFUSE_ADMIN_PASSWORD AIRFLOW_ADMIN_PASSWORD AIRFLOW_SECRET_KEY; do
      echo "$v=$(rand 16)"
    done
    echo "LITELLM_MASTER_KEY=sk-master-$(rand 16)"
    echo "AGENT_LLM_KEY=sk-agent-$(rand 16)"
    echo "RESEARCH_LLM_KEY=sk-research-$(rand 16)"
    echo "PIPELINE_LLM_KEY=sk-pipeline-$(rand 16)"
    echo "KNOWLEDGE_LLM_KEY=sk-knowledge-$(rand 16)"
    echo "LANGFUSE_ENCRYPTION_KEY=$(rand 32)"
    echo "LANGFUSE_PUBLIC_KEY=pk-lf-$(rand 12)"
    echo "LANGFUSE_SECRET_KEY=sk-lf-$(rand 16)"
  } > .env
  chmod 600 .env
  echo "[init-env] đã tạo .env (quyền 600)"
else
  echo "[init-env] .env đã tồn tại, giữ nguyên"
fi
if [ ! -f .llm.env ]; then
  if [ -n "${LLM_API_KEY:-}" ] || [ -n "${ANTHROPIC_API_KEY:-}" ]; then
    umask 077
    printf 'LLM_API_KEY=%s\nLLM_MODEL=%s\n' "${LLM_API_KEY:-$ANTHROPIC_API_KEY}" "${LLM_MODEL:-anthropic/claude-haiku-5-5}" > .llm.env
    chmod 600 .llm.env
    echo "[init-env] đã tạo .llm.env từ biến môi trường"
  else
    echo "[init-env] THIẾU .llm.env: tạo file với LLM_API_KEY=... và LLM_MODEL=anthropic/claude-haiku-5-5 (hoặc openrouter/..., openai/...)" >&2
    exit 1
  fi
fi
grep -q '^LLM_MODEL=' .llm.env || echo "LLM_MODEL=anthropic/claude-haiku-5-5" >> .llm.env
