FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
RUN apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY services/pipeline/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY services/common/day28_common.py services/pipeline/app.py services/pipeline/lake.py ./
COPY datagen/ /app/datagen/
RUN useradd -u 10001 -m app
USER 10001
EXPOSE 8000
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000", "--log-level", "warning"]
