#!/usr/bin/env bash
# make up: dựng toàn bộ hệ từ máy trống, idempotent (chạy lại trên hệ đang chạy không hỏng gì).
set -euo pipefail
cd "$(dirname "$0")/.."
source scripts/lib.sh

bash scripts/init-env.sh
[ -f models/paraphrase-multilingual-MiniLM-L12-v2/config.json ] || { echo "Chưa có mô hình embedding: chạy 'make models' trước" >&2; exit 1; }
mkdir -p .work/secrets && umask 077
envval QDRANT_API_KEY | tr -d '\n' > .work/secrets/qdrant_api_key
chmod 644 .work/secrets/qdrant_api_key   # prometheus (user nobody) cần đọc; thư mục .work bị gitignore

log "build image tự viết"
dc build --quiet pipeline mcp-data research-agent sandbox-runner agent-api

log "khởi động lớp lõi: postgres, kafka, minio, qdrant"
dc up -d postgres kafka minio minio-init qdrant
wait_healthy postgres kafka minio qdrant

seed=$(dc exec -T postgres psql -U postgres -d capstone -tAc "SELECT count(*) FROM crm.accounts" | tr -d '[:space:]')
if [ "${seed:-0}" = "0" ]; then
  log "nạp dữ liệu mẫu xác định (seed=${SEED:-28})"
  dc run --rm --no-deps -T --entrypoint python pipeline /app/datagen/generate.py --seed "${SEED:-28}" \
    | dc exec -T postgres psql -U postgres -d capstone -q -v ON_ERROR_STOP=1 >/dev/null
else
  log "dữ liệu nguồn đã có ($seed khách) -> bỏ qua seed"
fi

log "khởi động toàn bộ service"
dc up -d
wait_healthy connect vllm-embedding litellm pipeline mcp-data mcp-knowledge mcp-actions research-agent \
  sandbox-runner agent-api clickhouse redis langfuse-web langfuse-worker prometheus grafana airflow airflow-scheduler
wait_exit0 register-cdc minio-init
bash scripts/litellm-keys.sh
wait_http "qdrant (HTTP có api-key)" "http://127.0.0.1:28107/collections" -H "api-key: $(envval QDRANT_API_KEY)"

log "chờ Gold được công bố lần đầu và tài liệu được index"
PT=$(envval PIPELINE_TOKEN)
for i in $(seq 1 60); do
  if curl -fsS -H "Authorization: Bearer $PT" http://127.0.0.1:28116/publication >/dev/null 2>&1; then ok=1; break; fi
  # không đợi lịch: kích hoạt DAG ngay (idempotent)
  [ $((i % 6)) = 1 ] && trigger_dag day28_cdc_pipeline
  sleep 10
done
[ "${ok:-}" = 1 ] && log "Gold: $(curl -fsS -H "Authorization: Bearer $PT" http://127.0.0.1:28116/publication | head -c 200)" \
  || echo "CẢNH BÁO: chưa thấy Gold publish (xem Airflow http://127.0.0.1:28102)"
docs=$(curl -fsS -H "api-key: $(envval QDRANT_API_KEY)" http://127.0.0.1:28107/collections/docs 2>/dev/null | grep -o '"points_count":[0-9]*' || true)
if [ -z "$docs" ] || [ "$docs" = '"points_count":0' ]; then
  trigger_dag day28_docs_pipeline
  for i in $(seq 1 30); do
    docs=$(curl -fsS -H "api-key: $(envval QDRANT_API_KEY)" http://127.0.0.1:28107/collections/docs 2>/dev/null | grep -o '"points_count":[0-9]*' || true)
    [ -n "$docs" ] && [ "$docs" != '"points_count":0' ] && break
    sleep 10
  done
fi
log "Qdrant docs: ${docs:-chưa có}"
bash scripts/status.sh
log "XONG. agent-api http://127.0.0.1:28101  airflow :28102  grafana :28105  prometheus :28106  langfuse :28109"
