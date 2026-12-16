"""Tiện ích lakehouse: Delta trên MinIO (deltalake) + đối tượng JSON (boto3) + lineage OpenLineage."""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import uuid

import boto3
import pyarrow as pa
from botocore.config import Config
from botocore.exceptions import ClientError
from deltalake import DeltaTable, write_deltalake

BUCKET = os.environ.get("LAKE_BUCKET", "lake")
ENDPOINT = os.environ.get("S3_ENDPOINT", "http://minio:9000")
STORAGE = {
    "AWS_ENDPOINT_URL": ENDPOINT,
    "AWS_ACCESS_KEY_ID": os.environ.get("S3_ACCESS_KEY", ""),
    "AWS_SECRET_ACCESS_KEY": os.environ.get("S3_SECRET_KEY", ""),
    "AWS_REGION": "us-east-1",
    "AWS_ALLOW_HTTP": "true",
    # chỉ 1 writer (pipeline có khóa tiến trình, DAG max_active_runs=1) nên không cần DynamoDB lock
    "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
}
_s3 = boto3.client("s3", endpoint_url=ENDPOINT, aws_access_key_id=STORAGE["AWS_ACCESS_KEY_ID"],
                   aws_secret_access_key=STORAGE["AWS_SECRET_ACCESS_KEY"], region_name="us-east-1",
                   config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 3}))


def uri(path: str) -> str:
    return f"s3://{BUCKET}/{path}"


def exists(path: str) -> bool:
    return DeltaTable.is_deltatable(uri(path), storage_options=STORAGE)


def read(path: str, version: int | None = None) -> pa.Table | None:
    if not exists(path):
        return None
    return DeltaTable(uri(path), storage_options=STORAGE, version=version).to_pyarrow_table()


def version(path: str) -> int | None:
    if not exists(path):
        return None
    return DeltaTable(uri(path), storage_options=STORAGE).version()


def table_hash(t: pa.Table, sort_key: str) -> str:
    """Băm nội dung bảng (sắp theo khóa) để chỉ ghi phiên bản mới khi dữ liệu thật sự đổi."""
    if t.num_rows:
        t = t.sort_by(sort_key)
    h = hashlib.sha256()
    for row in t.to_pylist():
        h.update(json.dumps(row, sort_keys=True, default=str, ensure_ascii=False).encode())
    return h.hexdigest()


def overwrite_if_changed(path: str, t: pa.Table, sort_key: str) -> tuple[bool, int | None]:
    old = read(path)
    if old is not None and old.schema.equals(t.schema) and table_hash(old, sort_key) == table_hash(t, sort_key):
        return False, version(path)
    write_deltalake(uri(path), t, mode="overwrite", schema_mode="overwrite", storage_options=STORAGE)
    return True, version(path)


def append(path: str, t: pa.Table) -> int | None:
    write_deltalake(uri(path), t, mode="append", storage_options=STORAGE)
    return version(path)


# ---------- đối tượng JSON ----------
def put_json(key: str, obj) -> None:
    _s3.put_object(Bucket=BUCKET, Key=key, ContentType="application/json",
                   Body=json.dumps(obj, ensure_ascii=False, indent=1, default=str).encode())


def get_json(key: str, default=None):
    try:
        return json.loads(_s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
    except ClientError as e:
        if e.response.get("Error", {}).get("Code") in ("NoSuchKey", "404"):
            return default
        raise


def list_keys(prefix: str, max_keys: int = 20000) -> list[str]:
    keys, token = [], None
    while True:
        kw = {"Bucket": BUCKET, "Prefix": prefix, "MaxKeys": 1000}
        if token:
            kw["ContinuationToken"] = token
        r = _s3.list_objects_v2(**kw)
        keys += [o["Key"] for o in r.get("Contents", [])]
        if not r.get("IsTruncated") or len(keys) >= max_keys:
            break
        token = r["NextContinuationToken"]
    return keys


def list_dirs(prefix: str) -> list[str]:
    r = _s3.list_objects_v2(Bucket=BUCKET, Prefix=prefix, Delimiter="/")
    return [p["Prefix"] for p in r.get("CommonPrefixes", [])]


def now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def stamp() -> str:
    return now().strftime("%Y%m%dT%H%M%S%fZ")


# ---------- OpenLineage ----------
PRODUCER = "https://github.com/vin-day28/pipeline"


def lineage(run_id: str, step: str, event: str, inputs: list[str], outputs: list[str],
            row_count: int | None = None, error: str | None = None) -> dict:
    rid = str(uuid.uuid5(uuid.NAMESPACE_URL, f"{run_id}/{step}"))
    outs = []
    for o in outputs:
        ds = {"namespace": f"s3://{BUCKET}", "name": o}
        if row_count is not None:
            ds["outputFacets"] = {"outputStatistics": {
                "_producer": PRODUCER,
                "_schemaURL": "https://openlineage.io/spec/facets/1-0-2/OutputStatisticsOutputDatasetFacet.json",
                "rowCount": int(row_count)}}
        outs.append(ds)
    ev = {
        "eventType": event, "eventTime": now().isoformat(), "producer": PRODUCER,
        "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent",
        "run": {"runId": rid, "facets": {"airflow": {"_producer": PRODUCER, "run_id": run_id}}},
        "job": {"namespace": "day28", "name": step},
        "inputs": [{"namespace": f"s3://{BUCKET}", "name": i} for i in inputs],
        "outputs": outs,
    }
    if error:
        ev["run"]["facets"]["errorMessage"] = {"_producer": PRODUCER, "message": error[:500],
                                               "programmingLanguage": "python"}
    put_json(f"lineage/{now():%Y%m%d}/{stamp()}-{step}-{event}.json", ev)
    return ev
