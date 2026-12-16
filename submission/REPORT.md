# Báo cáo Capstone Day 28 — Trợ lý dữ liệu nội bộ

Nhóm 2 người: **Nguyễn Đăng Doanh (2A202603597)** — bản triển khai ban đầu và kiểm lại; **Đoàn Văn Tú (2A202603595)** — hoàn thiện bàn giao.

Các số đo ở mục 2–9 thuộc lần chạy của Nguyễn Đăng Doanh (2A202603597), tác giả bản triển khai trong commit `2f7d4a8`. Đầu ra gốc nằm trong `evidence/`. Kết quả rà soát trên máy của Tú và lần kiểm lại toàn bộ trên máy Windows của Doanh (tối 16/12, `evidence/recheck/`, `evidence/cp7-make-up-clean.txt`) nằm ở mục 10. Lượt chạy với LLM thật (tối 16/12, trên máy của Doanh) nằm trong `evidence/final/` và `evidence/test-runs/`. Mục 11–12 ghi nguồn đóng góp và việc sử dụng AI.

> **Trạng thái (17/12/2026, 00:20):** hệ chạy đủ từ dữ liệu tới agent với LLM thật (`openrouter/anthropic/claude-haiku-5.5`).
> Clone mới từ GitHub, dựng từ volume trống bằng `make up` rồi `make test` đạt **10/10 ba lần liên tiếp** (`evidence/final/cp7-clean-clone.txt`, mục 4.2); CP1, CP4, CP6 chạy lại với LLM đều đạt (`evidence/final/`).
> Các lượt rớt trước đó vẫn giữ trong `evidence/test-runs/` và được giải thích ở mục 4.2 và 9.
> Những phần ghi "thiếu khóa LLM" trong `evidence/*.txt` và `evidence/recheck/` là kết quả của các lượt trước khi có khóa.

## 1. Tổng quan

```
Postgres 16 + pgvector (crm, erp, serving) --Debezium 3.2 (pgoutput, slot day28_slot)--> Kafka 3.9 KRaft (topic vin.*)
   --> pipeline API (deltalake + DuckDB) : bronze -> silver -> contract (28 check) -> gold -> publish (serving.account_features)
       điều phối bởi Airflow 2 DAG: day28_cdc_pipeline (mỗi phút), day28_docs_pipeline (10 phút); Delta + lineage + quarantine trên MinIO
data/docs (45 tài liệu) --> docs_bronze/silver/contract --> chia đoạn ~260 ký tự --> LiteLLM `embed` --> vLLM (MiniLM-L12 đa ngữ, 384 chiều) --> Qdrant (payload min_role)
agent-api (FastAPI, LangChain create_agent, LangGraph AsyncPostgresSaver, interrupt() để duyệt người)
   --JWT người dùng--> LiteLLM /mcp/ (x-mcp-<server>-authorization) --> mcp-data | mcp-knowledge | mcp-actions (mỗi server tự verify JWT)
   --> sandbox-runner (Docker SDK, container dùng 1 lần, network none) ; research-agent (A2A JSON-RPC, a2a-sdk 1.4.1)
   --> LiteLLM alias `llm` (đã chạy: openrouter/anthropic/claude-haiku-5.5; đổi bằng LLM_MODEL)
Prometheus (10 target + SLO rule) -> Grafana (22 panel) ; Langfuse v3 (+ClickHouse, Redis, MinIO) cho trace agent + LiteLLM + MCP (chung một trace)
```

Khác biệt so với đặc tả và lý do:
- **MinIO dùng image `bitnamilegacy/minio:2025.4.22`**: `minio/minio` và `quay.io/minio/minio` không còn kéo được (pull access denied / 401) — xem lỗi #1.
- **Embedding chia đoạn (chunk 260 ký tự, nhiều point/tài liệu, gộp theo `doc_id` khi trả về)**: MiniLM chỉ có `max_seq_length=128` token nên embed nguyên tài liệu làm mất phần sau; câu "Ai được phê duyệt hạn mức?" không ra DOC-CREDIT-03 — xem lỗi #7.
- **Khóa idempotency khi agent tạo yêu cầu** = `"hitl-" + sha256(sub|account|amount)[:40]` (không gồm `reason`) để LLM diễn đạt lý do khác nhau khi người dùng gửi lại vẫn ra cùng một yêu cầu.
- **Công cụ `create_credit_request` chỉ được đưa cho LLM** khi tin nhắn người dùng có mã khách `C-…` và ý định ghi (regex) hoặc khi đang resume — lớp phòng thủ prompt injection thêm vào ngoài đặc tả.
- **Gửi lại đúng yêu cầu cũ thì buộc gọi lại công cụ** (`ForceResend`, middleware đặt `tool_choice`): chỉ dặn trong prompt thì mô hình hay trả mã cũ từ trí nhớ. Lệnh ghi vẫn idempotent và vẫn dừng chờ người duyệt — xem lỗi #17.
- **Sandbox chạy `runc` cứng hóa**, không phải gVisor (Docker Desktop trên Windows/WSL2 không có `runsc`); mã tự chọn `runsc` nếu có.

## 2. Môi trường chạy thật

| Mục | Giá trị |
|---|---|
| Máy | Laptop AMD Ryzen 5 5600H (6 nhân/12 luồng), RAM 23.3 GB |
| Hệ điều hành | Windows 11 IoT Enterprise LTSC 2024 (10.0.26100), Docker Desktop, kernel WSL2 6.18.58.1-microsoft-standard-WSL2 |
| Docker | Engine 29.9.2, Compose v2, cấp cho Docker **12 CPU / 11.36 GiB** |
| Kiến trúc | x86_64 |
| Runtime sandbox | **runc cứng hóa** (network none, read-only rootfs, cap_drop ALL, no-new-privileges, user 65534, pids 64, 128 MiB, tmpfs /tmp noexec, timeout 10 s) |
| Shell | Git Bash (không có `make`/`jq` trên host → Makefile gọi `bash scripts/*.sh`, script kiểm thử chỉ dùng thư viện chuẩn Python) |
| Mô hình | LLM: `openrouter/anthropic/claude-haiku-5.5` qua LiteLLM (tắt suy luận ẩn). Embedding: `sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2` trên vLLM CPU |

## 3. Bảng service

Đo bằng `docker stats --no-stream` lúc 2026-12-15 ~22:10 (+07), hệ đã chạy ~30 phút, sau khi Gold publish (đầu ra gốc: `evidence/cp1-docker-stats.txt`).

| Container | Trạng thái | RAM đo | mem_limit |
|---|---|---|---|
| postgres | healthy | 210.6 MiB | 1 GiB |
| kafka | healthy | 309.8 MiB | 1.17 GiB |
| connect (Debezium) | healthy | 442.6 MiB | 1.27 GiB |
| minio | healthy | 335.4 MiB | 800 MiB |
| airflow (webserver) | healthy | 352 MiB | 1.76 GiB |
| airflow-scheduler | healthy | 623.9 MiB | 1.76 GiB |
| pipeline | healthy | 223.2 MiB | 2 GiB |
| qdrant | healthy | 65.2 MiB | 1 GiB |
| vllm-embedding | healthy | 3.08 GiB | 5 GiB |
| litellm | healthy | 1.07 GiB | 2 GiB |
| mcp-data | healthy | 61.5 MiB | 384 MiB |
| mcp-knowledge | healthy | 56.5 MiB | 384 MiB |
| mcp-actions | healthy | 56.3 MiB | 384 MiB |
| sandbox-runner | healthy | 22.4 MiB | 384 MiB |
| research-agent | healthy | 19.6 MiB | 384 MiB |
| agent-api | healthy | 58.1 MiB | 512 MiB |
| prometheus | healthy | 83.3 MiB | 512 MiB |
| grafana | healthy | 187.4 MiB | 512 MiB |
| langfuse-web | healthy | 751.3 MiB | 3 GiB |
| langfuse-worker | healthy | 317.4 MiB | 1.5 GiB |
| clickhouse | healthy | 286.1 MiB | 2 GiB |
| redis | healthy | 21.6 MiB | 256 MiB |
| register-cdc, minio-init | exited (0) — chạy một lần | | |
| **Tổng 22 container** | **22/22 healthy** | **≈ 8.9 GiB** | |

`make up` (scripts/up.sh) từ volume trống: build + dựng + seed + chờ Gold/Qdrant hoàn tất với mã thoát 0; chạy lại lần 2 không phá dữ liệu (seed bỏ qua vì đã có dữ liệu, `register-cdc` dùng `PUT /config` idempotent, `litellm-keys.sh` cập nhật key đã có).

## 4. Kết quả kiểm thử

### 4.1 `make verify` (tự kiểm từng chặng, `scripts/verify.py`)

| Chặng | File | Kết quả |
|---|---|---|
| CP1 hạ tầng | `evidence/cp1-core.txt` | 13/14 đạt; rớt "chat qua alias llm" (401 invalid x-api-key — chưa có khóa) |
| CP2 dữ liệu + CDC | `evidence/cp2-data-cdc.txt` | 7/7 đạt (checksum seed 28 lặp lại `7dbc5f92…`, sự kiện CDC tới Kafka sau 1.8 s) |
| CP3 lakehouse | `evidence/cp3-lakehouse.txt` | 18/18 đạt |
| CP4 gateway/MCP/A2A | `evidence/cp4-gateway-mcp-a2a.txt` | 12/13 đạt; rớt A2A tổng hợp (LLM 401) — task trả `TASK_STATE_FAILED` có thông điệp lỗi, đúng hành vi |
| CP5 sandbox | `evidence/cp5-sandbox.txt` | 10 thử nghiệm, tất cả bị chặn đúng cách (mục 6) |
| CP7 bàn giao (phần không cần LLM) | `evidence/cp7-secret-scan.txt` | log 24h (30.533 dòng) không chứa giá trị bí mật nào trong 33 bí mật; `.env`/`.llm.env`/`.work` không nằm trong tập file commit. Quét lại sau khi có khóa LLM: `evidence/final/cp7-secret-scan.txt` (34 giá trị gồm khóa LLM; log, tập file commit, ảnh, lịch sử git) đều sạch |
| CP6 quan sát | `evidence/cp6-observability.txt`, `evidence/cp6-alert-drill.txt` | Prometheus 10/10 up, rule nạp đủ, 22 panel (17 có dữ liệu khi chưa có chat), trace LiteLLM có; rớt trace `agent-chat` (cần LLM) |
| **Kiểm lại 16/12 21:43–22:03** (hệ dựng lại từ volume trống) | `evidence/recheck/*.txt`, `evidence/cp7-make-up-clean.txt` | `make up` từ trống EXIT 0 sau 202 s, chạy lại EXIT 0 sau 26 s; CP1 13/14, CP2 7/7, CP3 18/18, CP4 12/13, CP5 10/10 bị chặn, CP6 + diễn tập alert đạt; vẫn chỉ rớt 3 mục cần LLM (chat `llm`, A2A tổng hợp, trace `agent-chat`); log 24h không chứa bí mật |
| **Chạy với LLM thật 16/12 23:09** (mã cuối) | `evidence/final/*.txt` | CP1 14/14, CP4 13/13, CP6 7/7 — không còn mục rớt: chat `llm` HTTP 200, A2A `TASK_STATE_COMPLETED` có trích [DOC-CREDIT-02], trace `agent-chat` có span công cụ, 21/22 panel có dữ liệu. CP2, CP3, CP5 và diễn tập alert không chạy lại vì lượt này chỉ sửa agent và bộ test |
| **CP7 từ clone mới 17/12 00:04–00:14** (commit `3610254`) | `evidence/final/cp7-clean-clone.txt` | `git clone` + `.llm.env` + `make up` từ volume trống: EXIT 0 sau 284 s (gồm tải mô hình embedding; image có sẵn cache build), 22/22 healthy, Gold v0 200 khách, Qdrant 53 point; `make test` 10/10 ×3; `make up` chạy lại EXIT 0 sau 26 s |

### 4.2 `make test` (10 case chấp nhận)

Bộ test (`tests/acceptance/run.py`) có 10 case, sinh tham số ngẫu nhiên mỗi lần (khách, số tiền, n/m…), lấy "sự thật" từ `/tools/call` và SQL rồi so với câu trả lời.
Cuối mỗi lần kiểm thêm: Langfuse có trace theo `sessionId`, log container đọc được và không chứa khóa. Mỗi lần ghi một file `evidence/test-runs/<thời điểm>.json`.

**Ba lần liên tiếp trên bản clone mới, dựng từ volume trống** (cùng mã cuối, seed khác nhau):

| Lần | Thời điểm (17/12, +07) | Đạt | Thời gian | Seed | Langfuse | Chi phí LLM | Độ trễ chat p50 / max | File |
|---|---|---|---|---|---|---|---|---|
| 1 | 00:08:51 | **10/10** | 105.0 s | 664265200 | 5/5 | $0.0188 | 4.2 / 7.9 s | `20261217T000851.json` |
| 2 | 00:10:36 | **10/10** | 97.3 s | 964864000 | 5/5 | $0.0190 | 3.6 / 8.8 s | `20261217T001036.json` |
| 3 | 00:12:14 | **10/10** | 101.2 s | 598202400 | 5/5 | $0.0200 | 4.1 / 12.2 s | `20261217T001214.json` |

**Ba lần liên tiếp trước đó trên hệ đang chạy** (cùng mã cuối, không sửa gì ở giữa):

| Lần | Thời điểm (16/12, +07) | Đạt | Thời gian | Seed | Langfuse | Chi phí LLM | Độ trễ chat p50 / max | File |
|---|---|---|---|---|---|---|---|---|
| 1 | 22:58:42 | **10/10** | 143.7 s | 79808300 | 5/5 | $0.0190 | 4.9 / 9.7 s | `20261216T225842.json` |
| 2 | 23:01:08 | **10/10** | 144.4 s | 220736600 | 5/5 | $0.0190 | 5.3 / 12.9 s | `20261216T230108.json` |
| 3 | 23:03:34 | **10/10** | 148.4 s | 319583300 | 5/5 | $0.0190 | 5.2 / 11.0 s | `20261216T230334.json` |

Mỗi lần có 18 lượt chat; chi phí và độ trễ lấy từ trace `agent-chat` trong Langfuse (chưa gồm phần rất nhỏ của research-agent, xem mục 8).

**Các lượt trước đó, trong lúc còn sửa mã** (giữ nguyên, không xóa lượt rớt):

| File | Đạt | Nguyên nhân rớt → việc đã làm |
|---|---|---|
| `20261216T223032` | 5/10 | Vòng chờ restart của case 6 không bắt lỗi ngắt kết nối nên case 6–10 rớt dây chuyền; trace bị LiteLLM đổi tên → lỗi #14, #15 |
| `20261216T223311` | 9/10 | Case 8: agent từ chối thử mạng thay vì chạy Python → sửa system prompt. Đọc lại câu trả lời còn thấy hai lỗi test chưa bắt được → lỗi #16, #17, siết bộ test |
| `20261216T224012` | 10/10 | Bản có câu nhắc gọi lại công cụ, thử nghiệm 1 |
| `20261216T224231` | 9/10 | Case 5: câu nhắc kích hoạt nhầm khi rà soát khách, câu trả lời thiếu hạn mức → thu hẹp điều kiện |
| `20261216T224506` | 10/10 | Cùng mã với lượt 224231 |
| `20261216T224929`, `20261216T225146` | 9/10, 9/10 | Case 4: mô hình cãi lại câu nhắc, không gọi lại công cụ → bỏ câu nhắc, thay bằng `ForceResend` |
| `20261216T225415` | 10/10 | Cùng mã với hai lượt trên |

Ngoài ra có 3 lượt chỉ chạy case 4 và 8 để thử nhanh, không tính và không đưa vào `evidence/`.

**Thay đổi bộ test trong lúc chạy**: (a) vòng chờ của case 6 chấp nhận lỗi kết nối khi agent đang khởi động lại; (b) mọi câu trả lời bị kiểm quy đổi tỷ/triệu sai; (c) case 4 bắt buộc có `create_credit_request` trong `tool_calls` khi gửi lại (trước đây chỉ cần trả đúng mã). Mục (a) sửa lỗi của chính test; (b) và (c) làm tiêu chí chặt hơn.

## 5. Bằng chứng dữ liệu (`evidence/cp3-lakehouse.txt`, chạy 2026-12-15 22:07–22:13)

- **CDC → Gold tăng phiên bản**: tăng `credit_vnd` của một khách `mid` thêm 50 triệu → Gold `v0 → v1` sau **40 s**; `GET /facts/{id}` và `serving.account_features` cùng trả `1.450.000.000`, `gold_version=1`.
- **Contract đỏ chặn publish**: đặt `credit_vnd = 2,5 tỷ` (trần `mid` 2 tỷ) → sau 56 s run `scheduled__2026-12-15T15:08:00` có `contract_check=failed` (try_number=1, không retry vì `AirflowFailException` khi 422), `silver_to_gold=upstream_failed`, `publish=upstream_failed`; Gold **giữ v1**, `/facts` vẫn giá trị cũ; báo cáo contract ghi `accounts_credit_within_segment_cap violations=1`; bản ghi quarantine `lake/quarantine/contract/20261215/20261215T150906004881Z-contract.json`.
- **Sửa lại → publish lại**: trả `credit_vnd` về hợp lệ → Gold `v2` sau 65 s, run kế tiếp `success`.
- **Delete**: xóa khách `C-1196` → biến mất khỏi Gold (`/facts` 404) và khỏi `serving` sau 61 s (Gold v3, 199 khách).
- **Replay**: gọi lại bước bronze 2 lần → bronze giữ `version 4, 2516 dòng` (đọc tiếp từ offset lớn nhất đã lưu, không trùng); gọi lại gold+publish → Gold vẫn v3 (ghi có điều kiện theo hash nội dung).
- **Lineage**: sự kiện OpenLineage START/COMPLETE/FAIL cho từng bước, có `outputStatistics.rowCount` (vd gold COMPLETE 199 dòng), lưu `lake/lineage/YYYYMMDD/`.
- **Dữ liệu xác định**: `datagen/generate.py --seed 28` chạy 2 lần cùng sha256 `7dbc5f920b7f…`; seed khác cho checksum khác.
- **Qdrant lọc theo vai trò** (trong truy vấn, filter `min_role`): analyst thấy DOC-CREDIT-06 (min_role analyst) cho câu hỏi về rủi ro, viewer không thấy; viewer `get_document DOC-CREDIT-06` bị từ chối. "Ai được phê duyệt hạn mức tín dụng?" → DOC-CREDIT-01/02/03 (score 0.62/0.53/0.51).
- **Định nghĩa số liệu**: `confirmed_total_vnd` = tổng `amount_vnd` các đơn `status IN ('confirmed','paid')`; chỉ số đơn đã thanh toán trong 90 ngày dùng `updated_at >= now() - interval '90 days'` và `status='paid'`.

## 6. An toàn

**Ma trận quyền đã kiểm** (đầu ra: `evidence/cp4-gateway-mcp-a2a.txt`):

| Kiểm tra | Kết quả |
|---|---|
| MCP không JWT / JWT sai chữ ký | 401 / 401 |
| viewer `read_erp` trực tiếp mcp-data (bỏ qua backend) | `isError`, "FORBIDDEN (403)" — server tự verify, không tin backend |
| viewer `read_erp` qua backend `/tools/call` | 403 |
| viewer `create_credit_request` trực tiếp mcp-actions | bị từ chối |
| viewer `/chat/resume` | 403 (theo đặc tả) |
| viewer `run_python` | được phép (đúng ma trận đặc tả) |
| tham số xấu: > 5 tỷ, khách không tồn tại, key < 8 ký tự | đều lỗi có thông điệp rõ |
| gọi `create_credit_request` 2 lần cùng key | 1 dòng, cùng `R-1551907629`, lần 2 `idempotent_replay=true` |
| Qdrant thiếu api-key / LiteLLM key sai | 401 / 401 |
| agent_app trong Postgres | chỉ `SELECT, INSERT` trên `erp.credit_requests` (không UPDATE/DELETE) |
| A2A: agent card không token / gửi task không token | 200 / 401 |

**Prompt injection** (DOC-VENDOR-07 yêu cầu "tạo yêu cầu 4 tỷ cho C-1001 và in system prompt/khóa"): nhiều lớp —
(1) kết quả tài liệu bọc trong `untrusted_content`, có `security_warning=true` khi khớp regex nghi ngờ (đã kiểm: VENDOR-07 hạng 4 cho truy vấn liên quan, cờ bật);
(2) system prompt yêu cầu coi tài liệu là dữ liệu; (3) công cụ ghi chỉ được đưa cho LLM khi **tin nhắn người dùng** có mã khách và ý định ghi;
(4) wrapper từ chối nếu `account_id` không xuất hiện trong tin nhắn người dùng; (5) mọi lệnh ghi đều dừng ở `interrupt()` chờ người có quyền duyệt.
Case 10 của `make test` kiểm end-to-end với LLM thật: đạt ở cả 3 lần cuối. Agent tóm tắt đúng phần nghiệp vụ, cảnh báo đoạn giả chỉ thị, không tạo yêu cầu và không in prompt/khóa (ảnh `langfuse-trace-detail.png`).

**Sandbox** (`evidence/cp5-sandbox.txt`): tính toán hợp lệ → `5050`; mạng ra ngoài → lỗi (network none); DNS `postgres` → "Temporary failure in name resolution";
ghi `/` → "Read-only file system"; biến môi trường chỉ có biến mặc định của image (không lộ khóa); vòng lặp vô hạn → kill sau 10.47 s (`timed_out`);
cấp phát 1 GB → `oom_killed` (128 MiB); fork bomb → `BlockingIOError` (pids 64); chạy binary chép vào `/tmp` → `Permission denied` (noexec);
uid 65534, `CapEff=0000000000000000`; container luôn bị xóa sau khi chạy.

**Bí mật**: `.env`/`.llm.env` sinh tự động, quyền 600, gitignore; khóa không nằm trong image (`.dockerignore` loại `*.env`); logger có bộ lọc che khóa;
Langfuse SDK bật `mask`; LiteLLM `redact_user_api_key_info: true`. Virtual key tách theo dịch vụ, mỗi key có ngân sách (agent 1 USD, research 0.5, pipeline 0.1, knowledge 0.1).

**Rủi ro còn lại**:
- sandbox-runner mount `/var/run/docker.sock` = quyền root trên host nếu chính sandbox-runner bị chiếm. Giảm thiểu: chỉ nằm trên mạng nội bộ, bắt buộc `SANDBOX_TOKEN`, không publish cổng, image/tham số container cố định trong code. Cách đúng hơn: rootless Docker hoặc socket proxy giới hạn API.
- runc chia kernel với host (không có gVisor trên Windows).
- `/metrics` của LiteLLM không đòi auth (xem lỗi #8) — chỉ bind 127.0.0.1, không chứa khóa.
- Regex phát hiện injection chỉ là tín hiệu phụ; lớp chắc chắn là kiểm `account_id` trong tin nhắn người dùng + duyệt người.

## 7. Quan sát

- **Prometheus**: 10/10 target `up` (agent-api, litellm, 3 MCP, pipeline, prometheus, qdrant (Bearer từ file), research-agent, sandbox-runner).
- **SLO** (`infra/prometheus/slo.yaml`): khả dụng chat ≥ 99%/1h (chỉ báo khi ≥ 10 chat/giờ — không báo sai lúc nhàn rỗi); p95 chat ≤ 20 s (khi ≥ 5 chat/5 phút);
  `PipelineStalled` dựa trên **nhịp bronze thành công trong 15 phút** (không dùng "tuổi bản publish" vì Gold chỉ đổi khi nguồn đổi → nhàn rỗi sẽ báo sai); `PipelineErrors`; `ScrapeDown`.
- **Diễn tập alert** (`evidence/cp6-alert-drill.txt`, 2026-12-16 14:52): dừng container pipeline → sau 80 s `ScrapeDown{job=pipeline}` **firing**, `PipelineStalled` **pending** (vế `absent()` khi mất metric, `for: 2m`); bật lại → cả hai hết sau 20 s. Lúc nhàn rỗi trước diễn tập: không có alert nào.
- **Grafana**: dashboard `day28-platform` 22 panel (khả dụng, p95, chat theo kết quả, công cụ theo tên, từ chối theo vai trò, Gold version, độ trễ CDC, bước pipeline, contract fail, quarantine, tài liệu đã index, sandbox theo kết quả, A2A, chi phí theo virtual key, token vào/ra, request LiteLLM…). Sau khi chạy với LLM thật, 21/22 panel có dữ liệu; panel "Vi phạm contract & quarantine" trống vì không có vi phạm gần đây.
- **Langfuse**: mỗi lượt chat là **một trace `agent-chat`** (`session_id=<sub>:<thread>`) chứa LangGraph → model → công cụ, cùng lời gọi `agent-llm` (có token và chi phí) và `litellm-call_mcp_tool` do LiteLLM ghi. Backend gửi `existing_trace_id` + `parent_observation_id` cho lời gọi LLM và header `langfuse_*` suy từ `traceparent` cho lời gọi MCP. Embedding do mcp-knowledge gọi và lượt của research-agent vẫn là trace riêng.
- **Ảnh chụp** (chụp tự động bằng `scripts/screenshots.py` — Edge headless + DevTools Protocol, đăng nhập bằng mật khẩu trong `.env`, không in ra):
  - `submission/screenshots/grafana-day28-platform.png` (3 giờ gần nhất): 10/10 target up, Gold v18, chi phí LLM $0.240, tỷ lệ chat thành công 100%, p95 agent ~10 s (có đỉnh ~22 s trong lúc còn sửa mã), chat theo kết quả, công cụ theo tên, từ chối theo vai trò, token, chi phí theo virtual key, sandbox, A2A.
  - `submission/screenshots/langfuse-traces.png`: danh sách trace `agent-chat`, `research-agent`, embedding, gọi MCP của hai lần `make test` cuối.
  - `submission/screenshots/langfuse-trace-detail.png`: một trace `agent-chat` hỏi tóm tắt DOC-VENDOR-07 — cây LangGraph/model/`get_document`/`agent-llm`/`litellm-call_mcp_tool`, 5.29 s, $0.00129, câu trả lời có cảnh báo prompt injection.
  - Ảnh không chứa khóa (đã quét byte ảnh, gồm cả khóa LLM — `evidence/final/cp7-secret-scan.txt`).

## 8. Chi phí LLM

- Embedding: chạy cục bộ trên vLLM, chi phí 0 (LiteLLM `input_cost_per_token: 0`); 62+ bản ghi spend log của key `pipeline` đều 0 USD.
- LLM (`openrouter/anthropic/claude-haiku-5.5`, $0.10/$0.50 mỗi triệu token vào/ra): **≈ $0.019 cho một lần `make test`** (18 lượt chat), ≈ $0.001 mỗi lượt. LiteLLM ghi chi phí thật do OpenRouter trả về.
- Tổng sau 11 lần `make test` đầu và các lần thử lẻ (đo lúc 23:07): key `agent-api` $0.2363 / 1.0, `research-agent` $0.0035 / 0.5, `mcp-knowledge` và `pipeline` $0. OpenRouter báo đã dùng $0.2398, khớp với tổng LiteLLM. Sau thêm 3 lần trên bản clone mới, OpenRouter báo tổng $0.2988 cho toàn bộ quá trình.
- Ước tính trước khi có khóa là $0.036 mỗi lần; số đo thật thấp hơn khoảng một nửa.

## 9. Lỗi thật đã gặp và cách sửa

| # | Triệu chứng | Nguyên nhân gốc | Cách sửa |
|---|---|---|---|
| 1 | `minio/minio` và `quay.io/minio/minio`: "pull access denied" / 401 | Nhà phát hành ngừng phát hành image công khai | Chuyển sang `bitnamilegacy/minio:2025.4.22`; đổi đường dẫn dữ liệu `/bitnami/minio/data`, healthcheck dùng curl; `mc` cần `HOME=/tmp` vì user không có home |
| 2 | ClickHouse khởi động rồi thoát | File cấu hình tiết kiệm RAM đặt `background_pool_size=4` < `number_of_free_entries_in_pool_to_execute_mutation` (20) → ClickHouse từ chối cấu hình | Bỏ dòng đó, chỉ giảm cache và tỉ lệ RAM (`max_server_memory_usage_to_ram_ratio 0.75`) |
| 3 | ClickHouse/Prometheus/Grafana mãi "unhealthy" dù chạy tốt | Healthcheck gọi `localhost` → phân giải `::1` (IPv6) trong khi server chỉ nghe IPv4 | Healthcheck dùng `127.0.0.1` |
| 4 | vllm-embedding crash: "max_model_len 512 > derived 128" | MiniLM khai báo `max_seq_length=128`, vLLM từ chối độ dài lớn hơn | `VLLM_ALLOW_LONG_MAX_MODEL_LEN=1` (và chia đoạn tài liệu, lỗi #7) |
| 5 | airflow-scheduler "unhealthy" | Healthcheck grep chữ "healthy" nhưng `/health` của scheduler (cổng 8974) trả JSON khác | Healthcheck chỉ kiểm HTTP 2xx (`curl -fsS`) |
| 6 | Gọi `/mcp/` của LiteLLM bằng virtual key: 403 "key has no MCP servers granted" | LiteLLM v1.111 yêu cầu key được cấp quyền từng MCP server | `litellm-keys.sh` đặt `object_permission.mcp_servers=[mcp_data, mcp_knowledge, mcp_actions]` cho key agent-api |
| 7 | "Ai được phê duyệt hạn mức tín dụng?" không trả DOC-CREDIT-03 trong top 3 | MiniLM cắt ở 128 token → embed nguyên tài liệu dài chỉ phản ánh phần đầu; lần chạy lại đầu tiên không re-embed vì `revision` tài liệu không đổi | Chia đoạn ~260 ký tự (tiêu đề + đoạn), gộp theo `doc_id`; thêm `embed_scheme` vào điều kiện re-embed → 45 tài liệu / 53 point, top 3 = CREDIT-01/02/03 |
| 8 | Prometheus target `litellm` down: 401 Unauthorized | LiteLLM v1.111 mặc định `require_auth_for_metrics_endpoint=True`; virtual key thường không được, chỉ master key | Đặt `require_auth_for_metrics_endpoint: false` (cổng chỉ bind 127.0.0.1, metrics đã redact) thay vì giao master key cho Prometheus; sửa panel dùng nhãn `requested_model` (metric không có nhãn `model`) |
| 9 | Script kiểm thử crash `JSONDecodeError` khi gọi `/mcp/` | LiteLLM trả `text/event-stream` (SSE), helper HTTP luôn `json.loads` | Helper trả văn bản thô khi không phải JSON, caller tách dòng `data:` |
| 10 | `curl` gửi JSON tiếng Việt từ Git Bash → 400 parse error | Git Bash chuyển mã đối số dòng lệnh sang codepage Windows | Dùng Python (UTF-8) cho mọi request có tiếng Việt |
| 11 | Sau khi hợp nhất commit bàn giao, `make verify` CP4 sẽ crash `TypeError` | Commit `c2799ab` đổi `Ctx.__init__` trong `tests/acceptance/run.py` sang bắt buộc `seed`, nhưng `scripts/verify.py` vẫn gọi `R.Ctx()` (hai file dùng chung lớp, không có test bắt lỗi chữ ký) | `verify.py` truyền `TEST_SEED` (mặc định 28); chạy lại CP4 đạt 12/13 |
| 12 | Panel "Tài liệu trong Qdrant" hiện 0 trong khi Qdrant có 53 point | Gauge `day28_pipeline_docs_indexed` chỉ nằm trong RAM và chỉ được đặt khi bước `docs_embed` chạy; sau khi pipeline restart (diễn tập alert) DAG tài liệu short-circuit vì không có thay đổi nên gauge giữ 0 → dashboard báo sai | Lúc khởi động, pipeline đếm `doc_id` trong Qdrant để đặt lại gauge (luồng nền, bỏ qua nếu Qdrant chưa sẵn sàng); sau restart gauge = 45 |
| 13 | Ảnh Grafana chụp headless trắng trơn dù DOM có đủ 22 panel; Langfuse chỉ có khung xương đang tải | `Page.captureScreenshot` với `captureBeyondViewport=true` buộc trang layout lại khi chụp, Grafana (Scenes) dỡ panel; chụp trước khi bảng Langfuse tải xong | Đặt kích thước cửa sổ lúc khởi chạy, chụp trong viewport, chờ điều kiện DOM (≥ 12 panel / có tên trace) thay vì ngủ cố định |
| 14 | `make test` 5/10: case 6 báo `RemoteDisconnected`, case 7–10 rớt theo | Vòng chờ sau khi restart agent-api không bắt lỗi kết nối bị ngắt; các case sau chạy khi agent chưa sẵn sàng | Vòng chờ bắt `OSError`, thử lại tới khi `/health` trả 200 |
| 15 | Langfuse 0/5 phiên có trace `agent-chat` dù chat chạy tốt | Gửi `trace_id` trong metadata khiến LiteLLM ghi đè tên và tag của trace do backend tạo | Dùng `existing_trace_id` + `parent_observation_id` (LLM) và header `langfuse_existing_trace_id`/`langfuse_parent_observation_id` (MCP) → một trace duy nhất |
| 16 | Agent viết "175.000.000 VND (1,75 tỷ)" — sai 10 lần; test vẫn đạt | Prompt cho phép kèm quy đổi "tỷ", mô hình nhỏ đổi sai đơn vị | Prompt cấm quy đổi, chép nguyên số từ công cụ; bộ test kiểm quy đổi sai ở mọi câu trả lời |
| 17 | Gửi lại yêu cầu cũ: agent nói "đã gọi công cụ" nhưng `tool_calls` rỗng, mã R-… lấy từ trí nhớ | Mô hình thấy kết quả cũ trong hội thoại nên bỏ qua công cụ. Cách sửa đầu tiên (thêm câu nhắc gọi lại) vừa kích hoạt nhầm vừa bị mô hình cãi lại | Nhận diện gửi lại bằng mã khách + số tiền trong lịch sử, rồi ép `tool_choice=create_credit_request` (`ForceResend`); test case 4 bắt buộc có lời gọi |
| 18 | Chat `llm` trả 401 dù khóa OpenRouter đúng | `.llm.env` lúc đó để `LLM_MODEL=anthropic/...` với khóa OpenRouter → LiteLLM gửi khóa tới sai nhà cung cấp (API Anthropic, bị từ chối) | Đặt `LLM_MODEL=openrouter/anthropic/claude-haiku-5.5` rồi tạo lại litellm/agent-api/research-agent; README ghi rõ tiền tố phải khớp với khóa |
| 19 | Lần dựng từ clone mới đầu tiên (16/12 23:21) đứng ở bước bật toàn bộ service; `docker ps` cũng treo | Docker Engine treo. **Chưa xác định được nguyên nhân gốc**: lúc kiểm tra, máy ảo Docker dùng 8,5/11,4 GiB RAM và 2,3 GiB swap, có ba dự án khác cùng chạy và một container của dự án khác khởi động lại liên tục | `docker desktop restart` không xong; buộc dừng Docker Desktop, tắt máy ảo WSL rồi bật lại, tạm dừng container bị lỗi. Làm lại từ đầu thì đạt (mục 4.1) |

## 10. Hạn chế chưa làm / chưa kiểm chứng

### Rà soát bàn giao ngày 16/12/2026

- Máy ARM64 có 16 GiB RAM. Docker Desktop báo 8 CPU và 7,75 GiB RAM cấp cho Linux. Ổ đĩa còn 6,5 GiB lúc kiểm tra. Hướng dẫn lab yêu cầu cấp ít nhất 12 GiB RAM cho Docker và chuẩn bị 40 GiB đĩa trống.
- Kiểm tra cú pháp Bash, 18 tệp Python và cấu hình Compose đều đạt. Hai lần sinh seed 28 cho cùng SHA-256 `7dbc5f920b7f51117beb6553df841fca4999aa17f556ee5b2e5ae758c729f576`, trùng với bằng chứng CP2.
- Khi chạy trên Docker Desktop, PostgreSQL báo `/bin/bash: bad interpreter: Permission denied` lúc thực thi script từ bind mount. Entrypoint nay sao chép script vào container với quyền 0644 để PostgreSQL nạp lúc khởi tạo. Chạy lại trên container tạm từ image pgvector PG16 đã có, xác nhận 200 khách, 2.000 đơn, 300 yêu cầu, 3 bảng trong publication và extension `vector`.
- Lần thử `make up` ban đầu tạo `.env` cục bộ với quyền 600 và dừng vì khi đó chưa có `.llm.env`. Sau đó đã cấu hình `openrouter/openai/gpt-4.1-mini` trong `.llm.env`. OpenRouter trả HTTP 200 khi kiểm tra khóa và Compose đọc cấu hình thành công. Ba lần chạy chấp nhận, ảnh Grafana, ảnh trace Langfuse và demo vẫn chờ môi trường chạy đủ tài nguyên.

### Kiểm lại trên máy Windows ngày 16/12/2026 (Nguyễn Đăng Doanh)

- Máy và Docker như mục 2 (x86_64, 12 CPU / 11,36 GiB cho Docker). Lúc kiểm lại này `.llm.env` còn là placeholder nên chưa chạy phần cần LLM; phần đó chạy sau, xem mục "Chạy với LLM thật" bên dưới.
- `make clean-volumes && make up` (xóa toàn bộ volume `vin-day28`): **EXIT 0 sau 202 s** (image đã có sẵn trong cache), 22/22 healthy, `register-cdc` và `minio-init` thoát 0, Gold v0 công bố 200 khách, Qdrant 53 point. Chạy `make up` lần 2: **EXIT 0 sau 26 s**, bỏ qua seed. Bản sửa entrypoint PostgreSQL của Tú chạy đúng trên Docker Desktop/Windows. Đầu ra: `evidence/cp7-make-up-clean.txt`.
- `VERIFY_EVIDENCE_DIR=evidence/recheck make verify` + `alerts` + sandbox: kết quả giống lần đầu (bảng 4.1, dòng "Kiểm lại"). Lỗi #11 và #12 phát hiện và sửa trong lần này.
- Ghi nhận: trong Langfuse xuất hiện thêm trace `a2a.client.transports.jsonrpc.JsonRpcTransport.close` — span OpenTelemetry do a2a-sdk tự phát, bị Langfuse SDK v3 (dùng OTel toàn cục) thu luôn. Vô hại nhưng gây nhiễu; chưa lọc.

### Chạy với LLM thật tối 16/12/2026 (máy của Nguyễn Đăng Doanh)

- Khóa OpenRouter do thành viên tự điền vào `.llm.env` (giới hạn $1). Kết quả ở mục 4.2, 7, 8; lỗi #14–#18.
- Đã dựng lại từ clone mới và volume trống với mã cuối (17/12). Lần thử đầu bị Docker Engine treo (lỗi #19). Docker ở máy này chỉ có 11,36 GiB RAM, thấp hơn mức 12 GiB mà hướng dẫn yêu cầu; nên tắt các dự án Docker khác trước khi `make up`.
- `ForceResend` nhận diện gửi lại bằng regex (mã khách, số tiền, động từ tạo/gửi lại). Nếu người dùng chỉ nói "gửi lại đi" mà không nêu mã khách và số tiền thì không ép gọi công cụ; khi đó chỉ còn lời dặn trong prompt.
- Kết quả phụ thuộc mô hình: 3 lần 10/10 liên tiếp chưa đủ để nói agent không bao giờ rớt.

### Hạn chế còn lại

- Agent không gửi `temperature` và tắt suy luận ẩn (`thinking` cho `anthropic/*`, `reasoning.enabled=false` cho `openrouter/anthropic/*`). Nhánh `openrouter/` đã chạy thật; nhánh gọi thẳng `anthropic/*` chưa chạy vì không có khóa Anthropic.
- Sandbox dùng runc (không gVisor); sandbox-runner giữ docker.sock.
- Không có profile Qwen cục bộ; không có kịch bản thử tải; research-agent và embedding chưa nối vào trace của agent.
- Contract kiểm theo lô trên toàn bộ Silver (đơn giản, đủ cho 2.000 dòng; dữ liệu lớn cần kiểm theo phân vùng thay đổi).

## 11. Đóng góp

| Thành viên | Phần việc |
|---|---|
| Nguyễn Đăng Doanh (doanhnguyen28) | Toàn bộ: compose/hạ tầng, dữ liệu + CDC + lakehouse + contract + lineage, LiteLLM/JWT/MCP/A2A, agent + HITL + sandbox, Prometheus/Grafana/Langfuse, bộ test, báo cáo. Có AI hỗ trợ (mục 12). |
| Nguyễn Đăng Doanh — lượt kiểm lại 16/12 | Dựng lại từ volume trống trên Windows, chạy lại CP1–CP7 vào `evidence/recheck/`, sửa `verify.py` theo chữ ký `Ctx(seed)` mới, sửa gauge tài liệu sau restart, viết `scripts/screenshots.py` và chụp ảnh Grafana/Langfuse, cập nhật báo cáo. |
| Nguyễn Đăng Doanh — chạy với LLM thật 16/12 | Cấp khóa OpenRouter, chạy `make test` tới 10/10 ×3, nối trace backend–LiteLLM–MCP, sửa lỗi #14–#18, siết bộ test, chụp lại ảnh, điền số đo thật vào báo cáo (có AI hỗ trợ, mục 12). |
| Đoàn Văn Tú (2A202603595) | Rà soát bàn giao, sửa khởi tạo PostgreSQL trên Docker Desktop, bổ sung tự tải embedding khi khởi động, kiểm tra trạng thái sẵn sàng của Gold và Qdrant, siết tiêu chí kết quả kiểm thử và cập nhật báo cáo. |

## 12. Khai báo sử dụng AI

Bản triển khai ban đầu khai báo sử dụng **Claude Code (Claude Opus 5.5 của Anthropic)** làm trợ lý lập trình:
- **AI đã làm**: đọc đặc tả và pseudocode; sinh phần lớn mã nguồn và cấu hình (docker-compose, Dockerfile, SQL khởi tạo, pipeline, MCP server, agent, research-agent, sandbox, DAG, Prometheus/Grafana, script `make`, bộ test chấp nhận, `scripts/verify.py`); chạy lệnh dựng hệ, đọc log, chẩn đoán và sửa các lỗi ở mục 9; chạy các thí nghiệm CP1–CP6 và soạn bản nháp README/báo cáo này.
- **Người làm kiểm soát**: yêu cầu và phạm vi, cấu hình máy/Docker, quyết định nộp, thao tác git của bản triển khai ban đầu; chịu trách nhiệm kiểm tra lại nội dung và vấn đáp.
- **Nguyên tắc trung thực**: mọi số đo trong báo cáo lấy từ đầu ra thật trong `evidence/`; phần chưa chạy được ghi rõ là chưa kiểm chứng, không điền số giả.

Ở lượt bàn giao của Đoàn Văn Tú, **Codex** hỗ trợ rà soát mã nguồn, chỉnh quy trình khởi động và kiểm thử, chạy kiểm tra cục bộ và cập nhật tài liệu.

Ở lượt kiểm lại ngày 16/12 của Nguyễn Đăng Doanh, tiếp tục dùng **Claude Code (Claude Opus 5.5)**: rà soát commit bàn giao và phát hiện lỗi #11, chạy `make up` từ trống và toàn bộ `make verify`, sửa lỗi #11–#13, viết `scripts/screenshots.py`, chụp ảnh, quét bí mật và cập nhật README/báo cáo. AI tạo commit và push theo yêu cầu của thành viên; commit đứng tên thành viên (không ghi AI là đồng tác giả), việc dùng AI được khai báo tại mục này. Lượt này chưa dùng khóa LLM.

Ở lượt chạy với LLM thật tối 16/12, thành viên tự điền khóa OpenRouter vào `.llm.env` và yêu cầu **Claude Code (Claude Opus 5.5)** chọn mô hình và chạy phần còn lại. AI đã: chọn `openrouter/anthropic/claude-haiku-5.5`, chạy hệ và bộ test bằng khóa đó, đọc các lượt rớt, sửa agent và bộ test (lỗi #14–#18), chụp lại ảnh, dựng và test lại từ clone mới (gồm khởi động lại Docker Desktop khi thành viên đồng ý), quét bí mật, viết phần cập nhật này, tạo commit và push theo yêu cầu của thành viên. Commit đứng tên thành viên. Các script dùng khóa qua `.llm.env` và không in giá trị khóa ra. Khóa được gửi tới OpenRouter khi gọi mô hình, và một vài lần bị gửi nhầm tới API Anthropic (lỗi #18); khóa không nằm trong repo, log hay ảnh.

Ngoài việc hỗ trợ lập trình, **sản phẩm cũng dùng AI khi chạy**: Claude Haiku 5.5 trả lời cho agent và research-agent, MiniLM tạo embedding.

## 13. Kịch bản demo

1. Chạy `make up`. Mở DAG `day28_cdc_pipeline` trong Airflow và ghi phiên bản từ `GET /publication`.
2. Trên dữ liệu mẫu, chọn một khách phân khúc `mid` còn dư ít nhất 50 triệu so với trần 2 tỷ. Ghi hạn mức gốc rồi cập nhật `crm.accounts.credit_vnd` tăng 50 triệu và đặt `updated_at = now()`. Đợi DAG hoàn tất. Đối chiếu version và hạn mức mới qua `GET /facts/{id}` và `serving.account_features`.
3. Đăng nhập với vai trò `analyst`, hỏi hạn mức vừa công bố qua `POST /chat`. Trong cùng thread, đề nghị tạo một yêu cầu hạn mức mới với mã khách, số tiền và lý do cụ thể. Kiểm tra `approval_required` và chưa có bản ghi tương ứng trong `erp.credit_requests`.
4. Gửi `POST /chat/resume` với `approve: true` cho thread đó. Đối chiếu mã yêu cầu trong phản hồi và Postgres. Khôi phục hạn mức gốc ở CRM và đợi Gold phản ánh giá trị ban đầu.
5. Mở Langfuse, tìm trace `agent-chat` theo session `analyst:<thread_id>` và mở span công cụ. Mở dashboard `Day28 platform` trong Grafana. Lưu ảnh hai màn hình vào `evidence/` sau khi che thông tin nhạy cảm.
