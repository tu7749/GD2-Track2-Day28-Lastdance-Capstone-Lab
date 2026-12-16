"""DAG điều phối pipeline. Dữ liệu KHÔNG đi qua Airflow: mỗi task là một lời gọi HTTP idempotent tới service pipeline.

- day28_cdc_pipeline (mỗi phút): cdc_to_bronze (ShortCircuit: changed?) -> bronze_to_silver -> contract_check -> silver_to_gold -> publish
- day28_docs_pipeline (mỗi 10 phút): docs_bronze -> docs_silver -> docs_contract -> docs_embed
HTTP 422 (vi phạm contract) -> AirflowFailException: task đỏ, KHÔNG retry, downstream upstream_failed -> Gold không công bố.
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta

import requests
from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator, ShortCircuitOperator

PIPELINE_URL = os.environ.get("PIPELINE_URL", "http://pipeline:8000")
TOKEN = os.environ.get("PIPELINE_TOKEN", "")


def call_step(step: str, **context) -> dict:
    run_id = context["run_id"]
    r = requests.post(f"{PIPELINE_URL}/steps/{step}", json={"airflow_run_id": run_id},
                      headers={"Authorization": f"Bearer {TOKEN}"}, timeout=300)
    if r.status_code == 422:
        # vi phạm data contract: lỗi dữ liệu, chạy lại không giúp gì -> fail ngay, không retry
        raise AirflowFailException(f"{step}: contract violated: {r.text[:2000]}")
    if r.status_code >= 400:
        raise RuntimeError(f"{step}: HTTP {r.status_code}: {r.text[:1000]}")
    body = r.json()
    print(f"{step} -> {body}")
    return body


def bronze_changed(**context) -> bool:
    return bool(call_step("bronze", **context).get("changed"))


default_args = {"owner": "data", "retries": 2, "retry_delay": timedelta(seconds=10),
                "execution_timeout": timedelta(minutes=5)}

with DAG(
    dag_id="day28_cdc_pipeline",
    description="CDC -> Bronze -> Silver -> contract -> Gold -> publish",
    schedule="* * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    dagrun_timeout=timedelta(minutes=10),
    tags=["day28", "lakehouse"],
) as dag:
    cdc_to_bronze = ShortCircuitOperator(task_id="cdc_to_bronze", python_callable=bronze_changed)
    bronze_to_silver = PythonOperator(task_id="bronze_to_silver", python_callable=call_step, op_args=["silver"])
    contract_check = PythonOperator(task_id="contract_check", python_callable=call_step, op_args=["contract"])
    silver_to_gold = PythonOperator(task_id="silver_to_gold", python_callable=call_step, op_args=["gold"])
    publish = PythonOperator(task_id="publish", python_callable=call_step, op_args=["publish"])
    cdc_to_bronze >> bronze_to_silver >> contract_check >> silver_to_gold >> publish

with DAG(
    dag_id="day28_docs_pipeline",
    description="Tài liệu JSON -> Bronze -> Silver -> contract -> embed (LiteLLM alias embed) -> Qdrant",
    schedule="*/10 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    dagrun_timeout=timedelta(minutes=15),
    tags=["day28", "documents"],
) as docs_dag:
    docs_bronze = PythonOperator(task_id="docs_bronze", python_callable=call_step, op_args=["docs_bronze"])
    docs_silver = PythonOperator(task_id="docs_silver", python_callable=call_step, op_args=["docs_silver"])
    docs_contract = PythonOperator(task_id="docs_contract", python_callable=call_step, op_args=["docs_contract"])
    docs_embed = PythonOperator(task_id="docs_embed", python_callable=call_step, op_args=["docs_embed"])
    docs_bronze >> docs_silver >> docs_contract >> docs_embed
