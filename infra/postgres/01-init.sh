#!/bin/bash
# Chạy 1 lần khi volume rỗng. Tạo DB, vai trò tối thiểu quyền, schema nguồn, publication CDC.
# PostgreSQL source script 0644. Giữ shell options và biến cục bộ trong subshell.
(
set -euo pipefail
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres <<SQL
CREATE ROLE cdc WITH LOGIN REPLICATION PASSWORD '${CDC_PASSWORD}';
CREATE ROLE ingest WITH LOGIN PASSWORD '${INGEST_DB_PASSWORD}';
CREATE ROLE agent_app WITH LOGIN PASSWORD '${APP_DB_PASSWORD}';
CREATE ROLE airflow WITH LOGIN PASSWORD '${AIRFLOW_DB_PASSWORD}';
CREATE ROLE litellm WITH LOGIN PASSWORD '${LITELLM_DB_PASSWORD}';
CREATE ROLE langfuse WITH LOGIN PASSWORD '${LANGFUSE_DB_PASSWORD}';
CREATE ROLE agent_state WITH LOGIN PASSWORD '${AGENT_DB_PASSWORD}';
CREATE DATABASE capstone;
CREATE DATABASE airflow OWNER airflow;
CREATE DATABASE litellm OWNER litellm;
CREATE DATABASE langfuse OWNER langfuse;
CREATE DATABASE agent OWNER agent_state;
SQL

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname capstone <<'SQL'
CREATE EXTENSION IF NOT EXISTS vector;
CREATE SCHEMA crm; CREATE SCHEMA erp; CREATE SCHEMA serving;

CREATE TABLE crm.accounts (
  id text PRIMARY KEY CHECK (id ~ '^C-[0-9]+$'),
  display_name text NOT NULL,
  region text NOT NULL,
  segment text NOT NULL CHECK (segment IN ('sme','mid','enterprise')),
  status text NOT NULL CHECK (status IN ('active','paused','pending')),
  credit_vnd bigint NOT NULL CHECK (credit_vnd >= 0),
  updated_at timestamptz NOT NULL DEFAULT now()
);
-- Lưu ý: trần hạn mức theo phân khúc KHÔNG đặt CHECK ở nguồn — data contract trên Silver mới là nơi chặn
-- (để thử được kịch bản "một dòng vượt trần" làm DAG đỏ).
CREATE TABLE erp.orders (
  id text PRIMARY KEY CHECK (id ~ '^O-[0-9]+$'),
  account_id text NOT NULL REFERENCES crm.accounts(id) ON DELETE CASCADE,
  amount_vnd bigint NOT NULL CHECK (amount_vnd >= 0),
  status text NOT NULL CHECK (status IN ('draft','confirmed','paid')),
  updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE erp.credit_requests (
  id text PRIMARY KEY CHECK (id ~ '^R-[0-9]+$'),
  account_id text NOT NULL REFERENCES crm.accounts(id) ON DELETE CASCADE,
  requested_vnd bigint NOT NULL CHECK (requested_vnd > 0),
  reason text NOT NULL,
  status text NOT NULL CHECK (status IN ('submitted','approved','rejected')),
  idempotency_key text NOT NULL UNIQUE,
  updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX ON erp.orders(account_id);
CREATE INDEX ON erp.credit_requests(account_id);
-- REPLICA IDENTITY FULL để sự kiện delete mang đủ khóa
ALTER TABLE crm.accounts REPLICA IDENTITY FULL;
ALTER TABLE erp.orders REPLICA IDENTITY FULL;
ALTER TABLE erp.credit_requests REPLICA IDENTITY FULL;

CREATE TABLE serving.account_features (
  account_id text PRIMARY KEY,
  display_name text, region text, segment text, status text,
  credit_vnd bigint, confirmed_orders int, confirmed_total_vnd bigint, open_requests int,
  gold_version bigint NOT NULL,
  published_at timestamptz NOT NULL
);

CREATE PUBLICATION day28_publication FOR TABLE crm.accounts, erp.orders, erp.credit_requests;

-- Quyền tối thiểu
GRANT CONNECT ON DATABASE capstone TO cdc, ingest, agent_app;
GRANT USAGE ON SCHEMA crm, erp TO cdc, agent_app;
GRANT SELECT ON ALL TABLES IN SCHEMA crm, erp TO cdc, agent_app;
GRANT USAGE ON SCHEMA serving TO ingest, agent_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON serving.account_features TO ingest;
GRANT SELECT ON serving.account_features TO agent_app;
GRANT INSERT ON erp.credit_requests TO agent_app;   -- chỉ INSERT, không UPDATE/DELETE
SQL

for db in airflow litellm langfuse agent; do
  owner=$db; [ "$db" = agent ] && owner=agent_state
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$db" -c "GRANT ALL ON SCHEMA public TO $owner;"
done
echo "init done"
)
