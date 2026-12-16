FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
RUN apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY services/sandbox/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY services/common/day28_common.py services/sandbox/app.py ./
# chạy root trong container runner để truy cập docker.sock (rủi ro đã ghi trong báo cáo); sandbox con chạy user 65534
EXPOSE 8000
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000", "--log-level", "warning"]
