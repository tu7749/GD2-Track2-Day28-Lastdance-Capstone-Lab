# Capstone Day 28 · Trợ lý dữ liệu nội bộ — bản triển khai

Nền tảng "trợ lý dữ liệu nội bộ" chạy hoàn toàn bằng Docker Compose (project `vin-day28`, 22 container chạy lâu + 2 container khởi tạo một lần):
CRM/ERP (Postgres) → Debezium → Kafka → Bronze/Silver/contract/Gold/publish (Delta trên MinIO, Airflow) → agent tiếng Việt
(FastAPI + LangChain/LangGraph) gọi công cụ qua LiteLLM `/mcp` → 3 MCP server; tài liệu chính sách → embedding cục bộ (vLLM) → Qdrant
lọc theo vai trò; sandbox chạy Python không mạng; research-agent qua A2A; Prometheus/Grafana/Langfuse.

Đặc tả gốc của bài: [docs/](docs/), [guides/](guides/), [tests/ACCEPTANCE.md](tests/ACCEPTANCE.md). Báo cáo: [submission/REPORT.md](submission/REPORT.md).

## Chạy từ máy trống (≤ 10 lệnh)

Yêu cầu: Docker Desktop/Engine (Compose v2) cấp ≥ 12 GiB RAM (nên tắt các dự án Docker khác), Git Bash (Windows) hoặc bash, GNU make (không có make thì gọi thẳng lệnh trong ngoặc), Python 3.10+.

```bash
git clone <repo> day28 && cd day28
printf 'LLM_API_KEY=%s\nLLM_MODEL=anthropic/claude-haiku-5-5\n' "<khóa-của-bạn>" > .llm.env && chmod 600 .llm.env
make up        # tải MiniLM khi thiếu, build, dựng, seed, đăng ký CDC, tạo virtual key, chờ Gold + Qdrant
make test      # (python tests/acceptance/run.py) — 10 case chấp nhận, ghi evidence/test-runs/<thời điểm>.json
VERIFY_EVIDENCE_DIR=evidence/recheck make verify  # ghi log kiểm lại, CP3 thay đổi dữ liệu mẫu
make status    # (bash scripts/status.sh)
make stop      # dừng, giữ dữ liệu; `make clean-volumes` để về máy trống
```

Đổi nhà cung cấp/model: chỉ sửa `LLM_MODEL` trong `.llm.env` theo cú pháp LiteLLM (`openrouter/...`, `openai/gpt-4o-mini`, ...) rồi
`docker compose --env-file .env --env-file .llm.env up -d litellm agent-api research-agent`. Tiền tố model phải khớp với khóa: khóa OpenRouter đi với
`LLM_MODEL=openrouter/anthropic/claude-haiku-5.5` (cấu hình đã chạy 10/10 ×3, ≈ $0.019 mỗi lần `make test`). `make up` chạy lại nhiều lần không hỏng (idempotent).

## Bảng cổng (chỉ bind 127.0.0.1)

| Cổng | Service | Ghi chú |
|---|---|---|
| 28101 | agent-api | `/auth/login`, `/chat`, `/chat/resume`, `/threads/{id}`, `/tools/call`, `/metrics` |
| 28102 | airflow (webserver) | DAG `day28_cdc_pipeline` (mỗi phút), `day28_docs_pipeline` |
| 28103 / 28104 | minio API / console | bucket `lake`, `artifacts`, `langfuse` |
| 28105 | grafana | dashboard "Day28 platform" (22 panel) |
| 28106 | prometheus | 10 target, SLO rule + alert |
| 28107 | qdrant | bắt buộc `api-key` |
| 28108 | litellm | alias `llm`, `embed`; `/mcp/`; virtual key có ngân sách |
| 28109 | langfuse-web | trace `agent-chat` + LiteLLM |
| 28111 | research-agent | A2A: card công khai, gửi task cần Bearer |
| 28112 / 28113 / 28114 | mcp-data / mcp-knowledge / mcp-actions | Streamable HTTP `/mcp`, bắt buộc JWT |
| 28115 | connect (Debezium) | connector `day28-cdc` |
| 28116 | pipeline API | `/steps/*`, `/publication`, `/facts/{id}`, `/lineage/events` (Bearer) |

Không publish cổng: postgres, kafka, vllm-embedding (mạng `models` internal), sandbox-runner (mạng `sandbox-net` internal), clickhouse, redis, langfuse-worker, airflow-scheduler.

## Bố cục mã

```
docker-compose.yml          toàn bộ service, mem_limit, healthcheck, 5 mạng
Makefile, scripts/          init-env, up, litellm-keys, status, verify.py, gen_dashboard.py, screenshots.py (ảnh Grafana/Langfuse, cần `pip install websockets`)
infra/                      postgres init SQL, debezium connector, litellm config, prometheus (+SLO), grafana, clickhouse
datagen/                    sinh dữ liệu CRM/ERP xác định theo seed + 45 tài liệu chính sách (có 1 tài liệu "độc" để thử injection)
contracts/silver.yaml       data contract (28 check)
airflow/dags/               2 DAG
services/pipeline           Bronze/Silver/contract/Gold/publish/docs embed (deltalake + DuckDB), OpenLineage
services/mcp                mcp-data / mcp-knowledge / mcp-actions (1 image, chọn module bằng MCP_MODULE)
services/agent              agent-api (LangChain create_agent + LangGraph Postgres checkpoint + HITL)
services/research           research-agent A2A
services/sandbox            sandbox-runner (Docker SDK, container dùng một lần, không mạng)
tests/acceptance/run.py     10 case chấp nhận (chỉ thư viện chuẩn)
evidence/                   đầu ra thật CP1..CP7 (lần đầu), evidence/recheck/ (kiểm lại 16/12), các lần make test
submission/                 REPORT.md + screenshots/ (Grafana, Langfuse)
```

## Vai trò

Nhóm 2 người: Nguyễn Đăng Doanh (2A202603597) làm bản triển khai ban đầu và kiểm lại trên Windows; Đoàn Văn Tú (2A202603595) phụ trách hoàn thiện tích hợp và bàn giao. Chi tiết ở [TEAM.md](TEAM.md). Báo cáo ghi rõ môi trường, kết quả đo và việc sử dụng AI. [submission/REPORT.md](submission/REPORT.md)

## An toàn

`.env`, `.llm.env`, `.work/` (khóa Qdrant cho Prometheus), `volumes/`, `models/` đều nằm trong `.gitignore`. Không có khóa nào trong image,
log hay trace (logger có bộ lọc che khóa; Langfuse SDK bật `mask`). Trước khi đẩy repo: `git status --ignored` và
`grep -rIE "sk-|BEGIN (RSA|PRIVATE)" --exclude-dir=.git .` phải không ra khóa thật.
