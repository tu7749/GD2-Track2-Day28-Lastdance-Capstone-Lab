# Trên Windows: chạy trong Git Bash (cần GNU make) hoặc gọi trực tiếp `bash scripts/<tên>.sh`.
SHELL := bash
PY ?= $(shell command -v python3 >/dev/null 2>&1 && python3 -c "import sys" 2>/dev/null && echo python3 || echo python)
.PHONY: models up test verify stop status down clean-volumes dashboard screenshots

models:        ## tải mô hình embedding vào ./models (chỉ một lần)
	bash scripts/init-env.sh
	docker compose --env-file .env --env-file .llm.env --profile tools run --rm model-fetch

up:            ## dựng toàn bộ hệ, idempotent, chờ sẵn sàng
	bash scripts/up.sh

test:          ## bộ chấp nhận 10 case (thoát mã khác 0 nếu rớt)
	$(PY) tests/acceptance/run.py

verify:        ## kiểm từng chặng CP1..CP6, ghi evidence/cp*.txt (chọn chặng: make verify CP="cp3 cp4")
	$(PY) scripts/verify.py $(CP)

status:
	bash scripts/status.sh

stop:
	docker compose --env-file .env --env-file .llm.env stop

down:          ## dừng và xóa container (giữ volume)
	docker compose --env-file .env --env-file .llm.env down

clean-volumes: ## xóa sạch dữ liệu (máy trống)
	docker compose --env-file .env --env-file .llm.env down -v --remove-orphans

dashboard:
	$(PY) scripts/gen_dashboard.py

screenshots:   ## chụp Grafana + Langfuse vào submission/screenshots (cần: pip install websockets, Edge/Chrome)
	$(PY) scripts/screenshots.py
