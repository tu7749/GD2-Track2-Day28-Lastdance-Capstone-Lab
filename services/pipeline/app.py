"""Pipeline service: CDC (Kafka) -> Bronze -> Silver -> contract -> Gold -> publish; tài liệu -> Qdrant.

Mọi bước idempotent, trạng thái chỉ nằm trong Delta/MinIO (+ serving.account_features ở Postgres).
Airflow chỉ gọi HTTP từng bước; dữ liệu không đi qua Airflow.
"""
from __future__ import annotations

import glob
import hashlib
import json
import os
import threading
import time

import anyio
import duckdb
import httpx
import psycopg
import pyarrow as pa
import yaml
from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaError, KafkaException, TopicPartition
from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse, PlainTextResponse
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

import lake
from day28_common import bearer, const_eq, setup_logging

log = setup_logging("pipeline")
TOKEN = os.environ.get("PIPELINE_TOKEN", "")
KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
TOPICS = {"accounts": "vin.crm.accounts", "orders": "vin.erp.orders", "credit_requests": "vin.erp.credit_requests"}
DOCS_DIR = os.environ.get("DOCS_DIR", "/data/docs")
CONTRACT_FILE = os.environ.get("CONTRACT_FILE", "/app/contracts/silver.yaml")
PG_DSN = os.environ.get("SERVING_DSN", "")
LITELLM = os.environ.get("LITELLM_URL", "http://litellm:4000")
LLM_KEY = os.environ.get("PIPELINE_LLM_KEY", "")
QDRANT = os.environ.get("QDRANT_URL", "http://qdrant:6333")
QDRANT_KEY = os.environ.get("QDRANT_API_KEY", "")
EMBED_DIM = 384
COLLECTION = "docs"

STEPS = Counter("day28_pipeline_steps_total", "Số lần chạy bước pipeline", ["step", "outcome"])
STEP_SECONDS = Histogram("day28_pipeline_step_seconds", "Thời gian mỗi bước", ["step"])
GOLD_VERSION = Gauge("day28_pipeline_gold_version", "Phiên bản Gold đã công bố")
PUBLISHED = Gauge("day28_pipeline_published_seconds", "Unix time lần publish gần nhất")
CDC_DELAY = Gauge("day28_pipeline_cdc_delay_seconds", "Độ trễ CDC (ingest - source ts) của lô bronze gần nhất")
CONTRACT_FAIL = Counter("day28_pipeline_contract_failures_total", "Số kiểm tra contract vi phạm", ["check"])
QUARANTINED = Counter("day28_pipeline_quarantined_total", "Số bản ghi bị quarantine", ["stage"])
BRONZE_ROWS = Gauge("day28_pipeline_bronze_rows", "Số dòng bronze/cdc")
DOCS_INDEXED = Gauge("day28_pipeline_docs_indexed", "Số tài liệu trong Qdrant")

app = FastAPI(title="day28-pipeline")
LOCK = threading.Lock()

BRONZE_SCHEMA = pa.schema([("topic", pa.string()), ("offset_id", pa.int64()), ("key_id", pa.string()),
                           ("op", pa.string()), ("after_json", pa.string()), ("source_ms", pa.int64()),
                           ("ingested_ms", pa.int64())])
QUAR_SCHEMA = pa.schema([("stage", pa.string()), ("topic", pa.string()), ("offset_id", pa.int64()),
                         ("reason", pa.string()), ("payload", pa.string()), ("run_id", pa.string()),
                         ("ingested_ms", pa.int64())])
DOC_BRONZE_SCHEMA = pa.schema([("doc_id", pa.string()), ("revision", pa.string()), ("op", pa.string()),
                               ("doc_json", pa.string()), ("ingested_ms", pa.int64())])
ID_PREFIX = {"accounts": "C", "orders": "O", "credit_requests": "R"}

SILVER_SQL = {
    "accounts": """SELECT json_extract_string(after_json,'$.id') AS id,
        json_extract_string(after_json,'$.display_name') AS display_name,
        json_extract_string(after_json,'$.region') AS region,
        json_extract_string(after_json,'$.segment') AS segment,
        json_extract_string(after_json,'$.status') AS status,
        CAST(json_extract(after_json,'$.credit_vnd') AS BIGINT) AS credit_vnd,
        json_extract_string(after_json,'$.updated_at') AS updated_at""",
    "orders": """SELECT json_extract_string(after_json,'$.id') AS id,
        json_extract_string(after_json,'$.account_id') AS account_id,
        CAST(json_extract(after_json,'$.amount_vnd') AS BIGINT) AS amount_vnd,
        json_extract_string(after_json,'$.status') AS status,
        json_extract_string(after_json,'$.updated_at') AS updated_at""",
    "credit_requests": """SELECT json_extract_string(after_json,'$.id') AS id,
        json_extract_string(after_json,'$.account_id') AS account_id,
        CAST(json_extract(after_json,'$.requested_vnd') AS BIGINT) AS requested_vnd,
        json_extract_string(after_json,'$.reason') AS reason,
        json_extract_string(after_json,'$.status') AS status,
        json_extract_string(after_json,'$.idempotency_key') AS idempotency_key,
        json_extract_string(after_json,'$.updated_at') AS updated_at""",
}


def auth(request: Request):
    if not TOKEN or not const_eq(bearer(request.headers.get("authorization")), TOKEN):
        raise HTTPException(401, "unauthorized")


def run_step(step: str, fn, run_id: str):
    t0 = time.time()
    with LOCK:
        try:
            res = fn(run_id)
            STEPS.labels(step, "ok").inc()
            return res
        except HTTPException as e:
            STEPS.labels(step, "failed" if e.status_code == 422 else "error").inc()
            raise
        except Exception as e:
            log.exception("step %s lỗi", step)
            STEPS.labels(step, "error").inc()
            try:
                lake.lineage(run_id, step, "FAIL", [], [], error=str(e))
            except Exception:
                pass
            raise HTTPException(500, f"{step} lỗi: {type(e).__name__}: {e}")
        finally:
            STEP_SECONDS.labels(step).observe(time.time() - t0)


def con_with(**tables) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    for name, t in tables.items():
        con.register(name, t)
    return con


# ======================= CDC -> BRONZE =======================
def _processed_offsets() -> dict[str, int]:
    """Nguồn sự thật cho 'đã đọc tới đâu': offset lớn nhất trong bronze (và quarantine) theo topic."""
    out: dict[str, int] = {}
    for path in ("bronze/cdc", "quarantine/cdc"):
        t = lake.read(path)
        if t is None or t.num_rows == 0:
            continue
        for topic, mx in con_with(t=t).execute("SELECT topic, max(offset_id) FROM t GROUP BY topic").fetchall():
            out[topic] = max(out.get(topic, -1), mx)
    return out


def step_bronze(run_id: str):
    lake.lineage(run_id, "bronze", "START", [f"kafka://{t}" for t in TOPICS.values()], ["bronze/cdc"])
    done = _processed_offsets()
    consumer = Consumer({"bootstrap.servers": KAFKA, "group.id": "day28-pipeline", "enable.auto.commit": False,
                         "auto.offset.reset": "earliest", "enable.partition.eof": True})
    rows, bad = [], []
    try:
        meta = consumer.list_topics(timeout=10)
        for table, topic in TOPICS.items():
            if topic not in meta.topics:
                continue
            for p in meta.topics[topic].partitions:
                lo, hi = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
                start = max(done.get(topic, -1) + 1, lo)
                if start >= hi:
                    continue
                consumer.assign([TopicPartition(topic, p, start if start > 0 else OFFSET_BEGINNING)])
                deadline = time.time() + 25
                finished = False
                while time.time() < deadline and not finished:
                    msgs = consumer.consume(num_messages=2000, timeout=2)
                    if not msgs:
                        break
                    for m in msgs:
                        if m.error():
                            if m.error().code() == KafkaError._PARTITION_EOF:
                                finished = True
                                continue
                            raise KafkaException(m.error())
                        if m.offset() > done.get(topic, -1):
                            _envelope(table, topic, m, rows, bad, run_id)
                        if m.offset() >= hi - 1:
                            finished = True
                consumer.unassign()
    finally:
        consumer.close()
    now_ms = int(time.time() * 1000)
    if bad:
        lake.append("quarantine/cdc", pa.Table.from_pylist(bad, QUAR_SCHEMA))
        QUARANTINED.labels("bronze").inc(len(bad))
        CONTRACT_FAIL.labels("bronze_envelope").inc(len(bad))
    if not rows:
        lake.lineage(run_id, "bronze", "COMPLETE", [], ["bronze/cdc"], row_count=0)
        # Lô trước đã vào bronze nhưng chưa đi hết tới publish/contract (vd bước sau lỗi tạm thời) -> vẫn chạy tiếp
        st = lake.get_json("manifests/pipeline_state.json", {}) or {}
        bv = lake.version("bronze/cdc")
        pending = bv is not None and bv not in (st.get("published_bronze_version"), st.get("rejected_bronze_version"))
        return {"changed": pending, "rows": 0, "quarantined": len(bad), "pending_bronze_version": bv if pending else None}
    for r in rows:
        r["ingested_ms"] = now_ms
    lake.append("bronze/cdc", pa.Table.from_pylist(rows, BRONZE_SCHEMA))
    delay = max(0.0, (now_ms - max(r["source_ms"] for r in rows)) / 1000)
    CDC_DELAY.set(delay)
    lake.put_json("manifests/cdc_state.json", {"last_batch_rows": len(rows), "cdc_delay_seconds": delay,
                                               "ingested_at": lake.now().isoformat(), "run_id": run_id})
    lake.lineage(run_id, "bronze", "COMPLETE", [], ["bronze/cdc"], row_count=len(rows))
    return {"changed": True, "rows": len(rows), "quarantined": len(bad), "cdc_delay_seconds": round(delay, 3)}


def _envelope(table, topic, m, rows, bad, run_id):
    raw = m.value()
    text = raw.decode("utf-8", "replace") if isinstance(raw, bytes) else str(raw)

    def reject(reason):
        bad.append({"stage": "bronze", "topic": topic, "offset_id": m.offset(), "reason": reason,
                    "payload": text[:2000], "run_id": run_id, "ingested_ms": int(time.time() * 1000)})

    if raw is None:   # tombstone: bỏ qua (Debezium đã tắt tombstone, phòng hờ)
        return
    try:
        key = json.loads(m.key()) if m.key() else None
        val = json.loads(raw)
    except Exception:
        return reject("json_invalid")
    payload = val.get("payload", val) if isinstance(val, dict) else None
    if not isinstance(payload, dict):
        return reject("envelope_invalid")
    op = payload.get("op")
    if op not in ("c", "u", "d", "r"):
        return reject("op_invalid")
    rec = payload.get("before") if op == "d" else payload.get("after")
    if isinstance(key, dict) and "payload" in key and isinstance(key["payload"], dict):
        key = key["payload"]
    key_id = key.get("id") if isinstance(key, dict) else None
    key_id = key_id or (rec or {}).get("id")
    prefix = ID_PREFIX[table] + "-"
    if not isinstance(key_id, str) or not key_id.startswith(prefix) or not key_id[len(prefix):].isdigit():
        return reject("key_invalid")
    if op != "d" and not isinstance(payload.get("after"), dict):
        return reject("after_missing")
    src_ms = int((payload.get("source") or {}).get("ts_ms") or payload.get("ts_ms") or time.time() * 1000)
    rows.append({"topic": topic, "offset_id": m.offset(), "key_id": key_id, "op": op,
                 "after_json": json.dumps(payload.get("after"), ensure_ascii=False) if op != "d" else None,
                 "source_ms": src_ms})


# ======================= SILVER =======================
def step_silver(run_id: str):
    lake.lineage(run_id, "silver", "START", ["bronze/cdc"], [f"silver/{t}" for t in TOPICS])
    bronze = lake.read("bronze/cdc")
    if bronze is None:
        raise HTTPException(409, "bronze/cdc chưa có dữ liệu")
    BRONZE_ROWS.set(bronze.num_rows)
    con = con_with(bronze=bronze)
    res = {}
    for table, topic in TOPICS.items():
        sql = f"""
        WITH ranked AS (SELECT *, row_number() OVER (PARTITION BY key_id ORDER BY offset_id DESC) rn
                        FROM bronze WHERE topic = ?)
        {SILVER_SQL[table]} FROM ranked WHERE rn = 1 AND op <> 'd' AND after_json IS NOT NULL ORDER BY id"""
        t = con.execute(sql, [topic]).arrow()
        changed, ver = lake.overwrite_if_changed(f"silver/{table}", t, "id")
        res[table] = {"rows": t.num_rows, "version": ver, "changed": changed}
    _state(silver_bronze_version=lake.version("bronze/cdc"))
    lake.lineage(run_id, "silver", "COMPLETE", ["bronze/cdc"], [f"silver/{t}" for t in TOPICS],
                 row_count=sum(v["rows"] for v in res.values()))
    return {"changed": any(v["changed"] for v in res.values()), "tables": res}


# ======================= CONTRACT =======================
def load_contract() -> dict:
    with open(CONTRACT_FILE, encoding="utf-8") as f:
        return yaml.safe_load(f)


def run_contract(datasets: list[str], run_id: str, step: str, report_key: str):
    contract = load_contract()
    tables, versions = {}, {}
    for ds in contract["schema"]:
        if ds["name"] in datasets:
            t = lake.read(ds["physicalName"])
            if t is None:
                raise HTTPException(409, f"{ds['physicalName']} chưa tồn tại")
            tables[ds["name"]] = t
            versions[ds["name"]] = lake.version(ds["physicalName"])
    con = con_with(**tables)
    results, failed = [], []
    for ds in contract["schema"]:
        if ds["name"] not in datasets:
            continue
        for chk in ds.get("quality", []):
            n = int(con.execute(chk["query"]).fetchone()[0])
            ok = n == chk.get("mustBe", 0)
            item = {"dataset": ds["name"], "check": chk["name"], "violations": n, "ok": ok}
            if not ok:
                CONTRACT_FAIL.labels(chk["name"]).inc()
                if chk.get("sample"):
                    cur = con.execute(chk["sample"] + " LIMIT 20")
                    cols = [c[0] for c in cur.description]
                    item["sample"] = [dict(zip(cols, r)) for r in cur.fetchall()]
                failed.append(item)
            results.append(item)
    report = {"contract": contract.get("id"), "version": contract.get("version"), "run_id": run_id,
              "checked_at": lake.now().isoformat(), "silver_versions": versions, "ok": not failed,
              "checks": len(results), "failed": failed, "results": results}
    lake.put_json(f"contracts/{lake.now():%Y%m%d}/{lake.stamp()}-{step}.json", report)
    lake.put_json(report_key, report)
    if failed:
        qkey = f"quarantine/contract/{lake.now():%Y%m%d}/{lake.stamp()}-{step}.json"
        lake.put_json(qkey, {"run_id": run_id, "step": step, "failed": failed})
        QUARANTINED.labels("contract").inc(sum(f["violations"] for f in failed))
        lake.lineage(run_id, step, "FAIL", [f"silver/{d}" for d in datasets], [], error=f"{len(failed)} check vi phạm")
        raise HTTPException(422, {"message": "Silver vi phạm data contract; Gold không được công bố",
                                  "failed": [{k: v for k, v in f.items() if k != "sample"} for f in failed],
                                  "quarantine": qkey})
    lake.lineage(run_id, step, "COMPLETE", [f"silver/{d}" for d in datasets], [report_key], row_count=len(results))
    return {"ok": True, "changed": True, "checks": len(results), "silver_versions": versions}


def _state(**kw) -> dict:
    st = lake.get_json("manifests/pipeline_state.json", {}) or {}
    st.update(kw)
    lake.put_json("manifests/pipeline_state.json", st)
    return st


def step_contract(run_id: str):
    lake.lineage(run_id, "contract", "START", [f"silver/{t}" for t in TOPICS], [])
    try:
        return run_contract(list(TOPICS), run_id, "contract", "contracts/latest.json")
    except HTTPException as e:
        if e.status_code == 422:   # đánh dấu lô bronze này đã bị từ chối -> không chạy lại mỗi phút cho tới khi nguồn đổi
            st = lake.get_json("manifests/pipeline_state.json", {}) or {}
            _state(rejected_bronze_version=st.get("silver_bronze_version"))
        raise


# ======================= GOLD / PUBLISH =======================
GOLD_FACTS_SQL = """
SELECT a.id AS account_id, a.display_name, a.region, a.segment, a.status, a.credit_vnd,
       CAST(coalesce(o.cnt, 0) AS INTEGER) AS confirmed_orders,
       CAST(coalesce(o.total, 0) AS BIGINT) AS confirmed_total_vnd,
       CAST(coalesce(r.open_cnt, 0) AS INTEGER) AS open_requests
FROM accounts a
LEFT JOIN (SELECT account_id, count(*) cnt, sum(amount_vnd) total FROM orders
           WHERE status IN ('confirmed','paid') GROUP BY account_id) o ON o.account_id = a.id
LEFT JOIN (SELECT account_id, count(*) open_cnt FROM credit_requests WHERE status = 'submitted'
           GROUP BY account_id) r ON r.account_id = a.id
ORDER BY a.id"""
GOLD_REGION_SQL = """
SELECT region, CAST(count(*) AS INTEGER) AS accounts, CAST(sum(credit_vnd) AS BIGINT) AS total_credit_vnd,
       CAST(sum(confirmed_orders) AS INTEGER) AS confirmed_orders,
       CAST(sum(confirmed_total_vnd) AS BIGINT) AS confirmed_total_vnd,
       CAST(sum(open_requests) AS INTEGER) AS open_requests
FROM facts GROUP BY region ORDER BY region"""


def step_gold(run_id: str):
    lake.lineage(run_id, "gold", "START", [f"silver/{t}" for t in TOPICS], ["gold/account_facts", "gold/region_summary"])
    rep = lake.get_json("contracts/latest.json", {}) or {}
    cur = {t: lake.version(f"silver/{t}") for t in TOPICS}
    if not rep.get("ok") or rep.get("silver_versions") != cur:
        raise HTTPException(409, "Silver hiện tại chưa qua contract (hoặc đã đổi sau contract) -> không dựng Gold")
    con = con_with(**{t: lake.read(f"silver/{t}") for t in TOPICS})
    facts = con.execute(GOLD_FACTS_SQL).arrow()
    con.register("facts", facts)
    region = con.execute(GOLD_REGION_SQL).arrow()
    c1, v1 = lake.overwrite_if_changed("gold/account_facts", facts, "account_id")
    c2, v2 = lake.overwrite_if_changed("gold/region_summary", region, "region")
    lake.lineage(run_id, "gold", "COMPLETE", [f"silver/{t}" for t in TOPICS],
                 ["gold/account_facts", "gold/region_summary"], row_count=facts.num_rows)
    return {"changed": c1 or c2, "account_facts": {"version": v1, "rows": facts.num_rows},
            "region_summary": {"version": v2, "rows": region.num_rows}}


def step_publish(run_id: str):
    lake.lineage(run_id, "publish", "START", ["gold/account_facts"], ["serving.account_features", "manifests/latest.json"])
    v = lake.version("gold/account_facts")
    if v is None:
        raise HTTPException(409, "gold chưa có")
    man = lake.get_json("manifests/latest.json", {}) or {}
    st = lake.get_json("manifests/pipeline_state.json", {}) or {}
    if man.get("gold_version") == v:
        _state(published_bronze_version=st.get("silver_bronze_version"))
        lake.lineage(run_id, "publish", "COMPLETE", ["gold/account_facts"], ["serving.account_features"], row_count=0)
        return {"changed": False, "gold_version": v}
    facts = lake.read("gold/account_facts", v).to_pylist()
    published = lake.now()
    with psycopg.connect(PG_DSN) as conn:   # MỘT transaction: xóa + chèn lại toàn bộ
        with conn.cursor() as cur:
            cur.execute("DELETE FROM serving.account_features")
            cur.executemany(
                """INSERT INTO serving.account_features (account_id, display_name, region, segment, status, credit_vnd,
                   confirmed_orders, confirmed_total_vnd, open_requests, gold_version, published_at)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                [(f["account_id"], f["display_name"], f["region"], f["segment"], f["status"], f["credit_vnd"],
                  f["confirmed_orders"], f["confirmed_total_vnd"], f["open_requests"], v, published) for f in facts])
    cdc = lake.get_json("manifests/cdc_state.json", {}) or {}
    manifest = {"gold_version": v, "region_summary_version": lake.version("gold/region_summary"),
                "published_at": published.isoformat(), "published_ts": published.timestamp(),
                "cdc_delay_seconds": cdc.get("cdc_delay_seconds"), "rows": len(facts), "run_id": run_id,
                "definition": {"confirmed_total_vnd": "tổng amount_vnd của đơn status IN (confirmed, paid)"}}
    lake.put_json("manifests/latest.json", manifest)
    _state(published_bronze_version=st.get("silver_bronze_version"))
    _set_gauges(manifest)
    lake.lineage(run_id, "publish", "COMPLETE", ["gold/account_facts"], ["serving.account_features", "manifests/latest.json"],
                 row_count=len(facts))
    return {"changed": True, **manifest}


def _set_gauges(man: dict):
    if man.get("gold_version") is not None:
        GOLD_VERSION.set(man["gold_version"])
        PUBLISHED.set(man.get("published_ts") or 0)
    if man.get("cdc_delay_seconds") is not None:
        CDC_DELAY.set(man["cdc_delay_seconds"])


# ======================= DOCUMENTS =======================
def _read_doc_files() -> dict[str, dict]:
    docs = {}
    for fp in sorted(glob.glob(os.path.join(DOCS_DIR, "*.json"))):
        with open(fp, encoding="utf-8") as f:
            data = json.load(f)
        for d in data if isinstance(data, list) else [data]:
            if isinstance(d, dict) and d.get("id"):
                docs[str(d["id"])] = d
    return docs


def step_docs_bronze(run_id: str):
    lake.lineage(run_id, "docs_bronze", "START", [f"file://{DOCS_DIR}"], ["bronze/documents"])
    files = _read_doc_files()
    old = lake.read("bronze/documents")
    latest = {}
    if old is not None and old.num_rows:
        q = """SELECT doc_id, revision, op FROM (SELECT *, row_number() OVER (PARTITION BY doc_id ORDER BY ingested_ms DESC) rn
               FROM t) WHERE rn = 1"""
        latest = {r[0]: (r[1], r[2]) for r in con_with(t=old).execute(q).fetchall()}
    now_ms, rows = int(time.time() * 1000), []
    for did, d in files.items():
        canon = json.dumps(d, sort_keys=True, ensure_ascii=False)
        rev = hashlib.sha256(canon.encode()).hexdigest()[:16]
        if latest.get(did) != (rev, "u"):
            rows.append({"doc_id": did, "revision": rev, "op": "u", "doc_json": canon, "ingested_ms": now_ms})
    for did, (rev, op) in latest.items():
        if op != "d" and did not in files:
            rows.append({"doc_id": did, "revision": rev, "op": "d", "doc_json": None, "ingested_ms": now_ms})
    if rows:
        lake.append("bronze/documents", pa.Table.from_pylist(rows, DOC_BRONZE_SCHEMA))
    lake.lineage(run_id, "docs_bronze", "COMPLETE", [f"file://{DOCS_DIR}"], ["bronze/documents"], row_count=len(rows))
    return {"changed": bool(rows), "rows": len(rows), "files": len(files)}


def step_docs_silver(run_id: str):
    b = lake.read("bronze/documents")
    if b is None:
        raise HTTPException(409, "bronze/documents chưa có")
    q = """WITH r AS (SELECT *, row_number() OVER (PARTITION BY doc_id ORDER BY ingested_ms DESC) rn FROM b)
           SELECT doc_id AS id, revision,
                  json_extract_string(doc_json,'$.title') AS title,
                  json_extract_string(doc_json,'$.category') AS category,
                  json_extract_string(doc_json,'$.min_role') AS min_role,
                  json_extract_string(doc_json,'$.content') AS content
           FROM r WHERE rn = 1 AND op <> 'd' ORDER BY id"""
    t = con_with(b=b).execute(q).arrow()
    changed, ver = lake.overwrite_if_changed("silver/documents", t, "id")
    lake.lineage(run_id, "docs_silver", "COMPLETE", ["bronze/documents"], ["silver/documents"], row_count=t.num_rows)
    return {"changed": changed, "rows": t.num_rows, "version": ver}


def step_docs_contract(run_id: str):
    return run_contract(["documents"], run_id, "docs_contract", "contracts/docs_latest.json")


def _qdrant(method: str, path: str, **kw):
    r = httpx.request(method, QDRANT + path, headers={"api-key": QDRANT_KEY}, timeout=30, **kw)
    if r.status_code >= 400 and not (method == "GET" and r.status_code == 404):
        raise RuntimeError(f"qdrant {method} {path} -> {r.status_code} {r.text[:200]}")
    return r


def embed(texts: list[str]) -> list[list[float]]:
    out = []
    for i in range(0, len(texts), 16):
        r = httpx.post(f"{LITELLM}/v1/embeddings", headers={"Authorization": f"Bearer {LLM_KEY}"},
                       json={"model": "embed", "input": texts[i:i + 16]}, timeout=120)
        r.raise_for_status()
        for d in sorted(r.json()["data"], key=lambda d: d["index"]):
            if len(d["embedding"]) != EMBED_DIM:
                raise RuntimeError(f"số chiều embedding {len(d['embedding'])} != {EMBED_DIM}")
            out.append(d["embedding"])
    return out


def point_id(key: str) -> int:
    return int(hashlib.sha256(key.encode()).hexdigest()[:15], 16)


CHUNK_CHARS = 260
EMBED_SCHEME = "chunk260-v1"   # đổi cách chia/embed -> tăng để embed lại toàn bộ


def chunks(d: dict) -> list[str]:
    """Chia tài liệu thành đoạn ~260 ký tự theo câu: MiniLM huấn luyện ở 128 token, văn bản dài làm loãng vector."""
    import re as _re
    sents = [x.strip() for x in _re.split(r"(?<=[.;:?!])\s+", d["content"] or "") if x.strip()]
    out, cur = [], ""
    for snt in sents:
        if cur and len(cur) + len(snt) > CHUNK_CHARS:
            out.append(cur)
            cur = snt
        else:
            cur = f"{cur} {snt}".strip()
    if cur:
        out.append(cur)
    return [f"{d['title']}\n{c}" for c in (out or [""])]


def ensure_collection():
    if _qdrant("GET", f"/collections/{COLLECTION}").status_code == 404:
        _qdrant("PUT", f"/collections/{COLLECTION}", json={"vectors": {"size": EMBED_DIM, "distance": "Cosine"}})
        for field in ("doc_id", "category", "min_role"):
            _qdrant("PUT", f"/collections/{COLLECTION}/index?wait=true", json={"field_name": field, "field_schema": "keyword"})


def refresh_docs_gauge() -> None:
    """Đặt lại gauge từ Qdrant (số doc_id khác nhau). Gauge chỉ nằm trong RAM nên sau restart phải tính lại,
    nếu không panel 'Tài liệu trong Qdrant' về 0 khi DAG tài liệu short-circuit (không có thay đổi)."""
    try:
        ids, offset = set(), None
        while True:
            body = {"limit": 512, "with_payload": ["doc_id"], "with_vector": False}
            if offset is not None:
                body["offset"] = offset
            r = _qdrant("POST", f"/collections/{COLLECTION}/points/scroll", json=body)
            if r.status_code != 200:
                return
            res = r.json()["result"]
            ids.update(p["payload"].get("doc_id") for p in res["points"])
            offset = res.get("next_page_offset")
            if offset is None:
                break
        DOCS_INDEXED.set(len(ids))
    except Exception:   # Qdrant chưa sẵn sàng: giữ nguyên, bước docs_embed sẽ đặt lại
        pass


@app.on_event("startup")
def _startup_docs_gauge():
    threading.Thread(target=refresh_docs_gauge, daemon=True).start()


def step_docs_embed(run_id: str):
    rep = lake.get_json("contracts/docs_latest.json", {}) or {}
    if not rep.get("ok") or rep.get("silver_versions", {}).get("documents") != lake.version("silver/documents"):
        raise HTTPException(409, "silver/documents chưa qua contract")
    lake.lineage(run_id, "docs_embed", "START", ["silver/documents"], [f"qdrant://{COLLECTION}"])
    ensure_collection()
    docs = lake.read("silver/documents").to_pylist()
    existing, offset = {}, None          # doc_id -> {revision}
    while True:
        body = {"limit": 512, "with_payload": ["doc_id", "revision", "embed_scheme"], "with_vector": False}
        if offset is not None:
            body["offset"] = offset
        r = _qdrant("POST", f"/collections/{COLLECTION}/points/scroll", json=body).json()["result"]
        for p in r["points"]:
            existing.setdefault(p["payload"].get("doc_id"), set()).add(f'{p["payload"].get("revision")}|{p["payload"].get("embed_scheme")}')
        offset = r.get("next_page_offset")
        if offset is None:
            break
    todo = [d for d in docs if existing.get(d["id"]) != {f"{d['revision']}|{EMBED_SCHEME}"}]
    n_points = 0
    for d in todo:
        texts = chunks(d)
        vecs = embed(texts)
        _qdrant("POST", f"/collections/{COLLECTION}/points/delete?wait=true",
                json={"filter": {"must": [{"key": "doc_id", "match": {"value": d["id"]}}]}})
        points = [{"id": point_id(f"{d['id']}#{i}"), "vector": v,
                   "payload": {**d, "doc_id": d["id"], "chunk": i, "chunk_text": t, "embed_scheme": EMBED_SCHEME}}
                  for i, (t, v) in enumerate(zip(texts, vecs))]
        _qdrant("PUT", f"/collections/{COLLECTION}/points?wait=true", json={"points": points})
        n_points += len(points)
    keep = {d["id"] for d in docs}
    stale = [did for did in existing if did not in keep]
    if stale:
        _qdrant("POST", f"/collections/{COLLECTION}/points/delete?wait=true",
                json={"filter": {"must": [{"key": "doc_id", "match": {"any": stale}}]}})
    DOCS_INDEXED.set(len(docs))
    lake.lineage(run_id, "docs_embed", "COMPLETE", ["silver/documents"], [f"qdrant://{COLLECTION}"], row_count=len(todo))
    return {"changed": bool(todo or stale), "embedded_docs": len(todo), "points": n_points, "deleted_docs": len(stale),
            "total_docs": len(docs)}


STEP_FUNCS = {"bronze": step_bronze, "silver": step_silver, "contract": step_contract, "gold": step_gold,
              "publish": step_publish, "docs_bronze": step_docs_bronze, "docs_silver": step_docs_silver,
              "docs_contract": step_docs_contract, "docs_embed": step_docs_embed}


# ======================= HTTP =======================
@app.on_event("startup")
def _startup():
    try:
        _set_gauges(lake.get_json("manifests/latest.json", {}) or {})
    except Exception as e:
        log.warning("chưa đọc được manifest lúc khởi động: %s", e)


@app.exception_handler(HTTPException)
async def _http_exc(_, exc: HTTPException):
    body = exc.detail if isinstance(exc.detail, dict) else {"message": exc.detail}
    return JSONResponse(status_code=exc.status_code, content={"ok": False, **body})


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/metrics")
def metrics():
    return PlainTextResponse(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/steps/{step}", dependencies=[Depends(auth)])
async def steps(step: str, request: Request):
    if step not in STEP_FUNCS:
        raise HTTPException(404, "bước không tồn tại")
    try:
        body = await request.json()
    except Exception:
        body = {}
    run_id = str((body or {}).get("airflow_run_id") or f"manual-{lake.stamp()}")
    res = await anyio.to_thread.run_sync(run_step, step, STEP_FUNCS[step], run_id)
    return {"step": step, "run_id": run_id, **res}


def _published() -> dict:
    man = lake.get_json("manifests/latest.json", None)
    if not man:
        raise HTTPException(404, "chưa có phiên bản Gold nào được công bố")
    return man


@app.get("/publication", dependencies=[Depends(auth)])
def publication():
    return _published()


@app.get("/facts/{account_id}", dependencies=[Depends(auth)])
def facts(account_id: str):
    man = _published()
    t = lake.read("gold/account_facts", man["gold_version"])
    rows = con_with(t=t).execute("SELECT * FROM t WHERE account_id = ?", [account_id]).arrow().to_pylist()
    if not rows:
        raise HTTPException(404, f"không có {account_id} trong Gold v{man['gold_version']}")
    return {**rows[0], "gold_version": man["gold_version"], "published_at": man["published_at"]}


@app.get("/gold/account_facts", dependencies=[Depends(auth)])
def all_facts(limit: int = 50):
    man = _published()
    t = lake.read("gold/account_facts", man["gold_version"])
    return {"gold_version": man["gold_version"], "rows": t.slice(0, max(1, min(limit, 500))).to_pylist(),
            "total_rows": t.num_rows}


@app.get("/gold/region_summary", dependencies=[Depends(auth)])
def region_summary():
    man = _published()
    t = lake.read("gold/region_summary", man.get("region_summary_version"))
    return {"gold_version": man["gold_version"], "region_summary_version": man.get("region_summary_version"),
            "rows": t.to_pylist()}


@app.get("/silver/{table}", dependencies=[Depends(auth)])
def silver(table: str):
    """Đọc Silver hiện tại (để bộ test đối chiếu độc lập với Gold)."""
    if table not in ("accounts", "orders", "credit_requests", "documents"):
        raise HTTPException(404, "bảng không tồn tại")
    t = lake.read(f"silver/{table}")
    if t is None:
        raise HTTPException(404, "chưa có")
    return {"version": lake.version(f"silver/{table}"), "rows": t.to_pylist()}


@app.get("/tables", dependencies=[Depends(auth)])
def tables():
    out = {}
    for p in ["bronze/cdc", "bronze/documents", "quarantine/cdc", "silver/accounts", "silver/orders",
              "silver/credit_requests", "silver/documents", "gold/account_facts", "gold/region_summary"]:
        t = lake.read(p)
        out[p] = None if t is None else {"version": lake.version(p), "rows": t.num_rows}
    return out


@app.get("/lineage/events", dependencies=[Depends(auth)])
def lineage_events(limit: int = 20):
    limit = max(1, min(limit, 200))
    keys = []
    for day in sorted(lake.list_dirs("lineage/"), reverse=True):   # chỉ liệt kê ngày mới nhất trước
        keys += sorted(lake.list_keys(day), reverse=True)
        if len(keys) >= limit:
            break
    keys = keys[:limit]
    return {"events": [lake.get_json(k) for k in keys]}


@app.get("/contracts/latest", dependencies=[Depends(auth)])
def contracts_latest():
    return {"data": lake.get_json("contracts/latest.json"), "documents": lake.get_json("contracts/docs_latest.json")}
