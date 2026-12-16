"""mcp-data: công cụ CHỈ ĐỌC trên CRM/ERP (Postgres, vai trò agent_app) và Gold (qua API pipeline)."""
from __future__ import annotations

import datetime as dt
import decimal
import os
import re
from typing import Literal

import httpx
import psycopg
from psycopg.rows import dict_row

from mcp_base import ToolError, build_app, caller, make_server, timed

DSN = os.environ.get("APP_DSN", "")
PIPELINE = os.environ.get("PIPELINE_URL", "http://pipeline:8000")
PIPELINE_TOKEN = os.environ.get("PIPELINE_TOKEN", "")
ACC_RE = re.compile(r"^C-\d{1,9}$")

srv = make_server("mcp-data", "Dữ liệu CRM/ERP/Gold chỉ đọc cho trợ lý tín dụng. Mọi số liệu Gold kèm gold_version.")

DATASETS = {
    "crm.accounts": {"source": "Postgres capstone (CRM)", "key": "id (C-<số>)",
                     "columns": ["id", "display_name", "region", "segment(sme|mid|enterprise)",
                                 "status(active|paused|pending)", "credit_vnd", "updated_at"],
                     "tool": "read_crm"},
    "erp.orders": {"source": "Postgres capstone (ERP)", "key": "id (O-<số>)",
                   "columns": ["id", "account_id", "amount_vnd", "status(draft|confirmed|paid)", "updated_at"],
                   "tool": "read_erp(kind=orders)", "min_role": "analyst"},
    "erp.credit_requests": {"source": "Postgres capstone (ERP)", "key": "id (R-<số>)",
                            "columns": ["id", "account_id", "requested_vnd", "reason",
                                        "status(submitted|approved|rejected)", "idempotency_key", "updated_at"],
                            "tool": "read_erp(kind=credit_requests)", "min_role": "analyst"},
    "gold.account_facts": {"source": "Delta s3://lake/gold/account_facts (công bố qua manifest)",
                           "columns": ["account_id", "display_name", "region", "segment", "status", "credit_vnd",
                                       "confirmed_orders", "confirmed_total_vnd", "open_requests"],
                           "definitions": {"confirmed_total_vnd": "tổng amount_vnd các đơn status IN (confirmed, paid)",
                                           "confirmed_orders": "số đơn confirmed + paid",
                                           "open_requests": "số yêu cầu hạn mức status = submitted"},
                           "tool": "query_gold(view=account_facts)"},
    "gold.region_summary": {"source": "Delta s3://lake/gold/region_summary",
                            "columns": ["region", "accounts", "total_credit_vnd", "confirmed_orders",
                                        "confirmed_total_vnd", "open_requests"],
                            "tool": "query_gold(view=region_summary)"},
}


def _json(v):
    if isinstance(v, (dt.datetime, dt.date)):
        return v.isoformat()
    if isinstance(v, decimal.Decimal):
        return int(v) if v == int(v) else float(v)
    return v


async def _query(sql: str, params: list) -> list[dict]:
    async with await psycopg.AsyncConnection.connect(DSN, row_factory=dict_row, autocommit=True) as conn:
        cur = await conn.execute(sql, params)
        return [{k: _json(v) for k, v in r.items()} for r in await cur.fetchall()]


async def _pipeline(path: str) -> dict:
    async with httpx.AsyncClient(timeout=20) as c:
        r = await c.get(PIPELINE + path, headers={"Authorization": f"Bearer {PIPELINE_TOKEN}"})
    if r.status_code == 404:
        raise ToolError(r.json().get("message", "không tìm thấy"))
    if r.status_code >= 400:
        raise ToolError(f"pipeline lỗi {r.status_code}")
    return r.json()


@srv.tool()
async def describe_dataset(name: str | None = None) -> dict:
    """Mô tả các bộ dữ liệu (cột, khóa, định nghĩa chỉ số, công cụ dùng để đọc) và phiên bản Gold đang công bố.

    Dùng khi cần biết dữ liệu nào có sẵn hoặc định nghĩa một chỉ số (vd confirmed_total_vnd).
    Tham số: name (tùy chọn) – một trong crm.accounts, erp.orders, erp.credit_requests, gold.account_facts,
    gold.region_summary; bỏ trống để liệt kê tất cả. Quyền: mọi vai trò.
    """
    caller("describe_dataset")
    with timed("describe_dataset"):
        if name and name not in DATASETS:
            raise ToolError(f"không có dataset '{name}'. Có: {', '.join(DATASETS)}")
        try:
            pub = await _pipeline("/publication")
        except ToolError:
            pub = None
        data = {name: DATASETS[name]} if name else DATASETS
        return {"datasets": data, "publication": pub}


@srv.tool()
async def read_crm(account_id: str | None = None, region: str | None = None, segment: str | None = None,
                   limit: int = 20) -> dict:
    """Đọc hồ sơ khách hàng từ CRM (crm.accounts): tên, vùng, phân khúc, trạng thái, hạn mức tín dụng (credit_vnd, VND).

    Dùng khi người dùng hỏi về thông tin/hạn mức hiện tại của khách hàng. Tham số: account_id dạng C-<số> (tùy chọn),
    region (vd 'Hà Nội'), segment (sme|mid|enterprise), limit 1-50. Quyền: viewer, analyst, admin.
    """
    caller("read_crm")
    with timed("read_crm"):
        if account_id and not ACC_RE.match(account_id):
            raise ToolError("account_id phải có dạng C-<số>")
        if segment and segment not in ("sme", "mid", "enterprise"):
            raise ToolError("segment phải là sme|mid|enterprise")
        limit = max(1, min(int(limit or 20), 50))
        where, params = [], []
        for col, val in (("id", account_id), ("region", region), ("segment", segment)):
            if val:
                where.append(f"{col} = %s")
                params.append(val)
        sql = "SELECT id, display_name, region, segment, status, credit_vnd, updated_at FROM crm.accounts"
        if where:
            sql += " WHERE " + " AND ".join(where)
        rows = await _query(sql + " ORDER BY id LIMIT %s", params + [limit])
        if account_id and not rows:
            raise ToolError(f"không tìm thấy khách hàng {account_id} trong CRM")
        return {"source": "crm.accounts (Postgres, thời gian thực)", "count": len(rows), "rows": rows}


@srv.tool()
async def read_erp(account_id: str | None = None, kind: Literal["orders", "credit_requests"] = "orders",
                   status: str | None = None, limit: int = 20) -> dict:
    """Đọc dữ liệu ERP: đơn hàng (kind=orders) hoặc yêu cầu hạn mức (kind=credit_requests) của khách, kèm thống kê theo trạng thái.

    Dùng khi cần chi tiết đơn hàng / số đơn đã thanh toán / yêu cầu hạn mức đang mở. KHÔNG dùng để kiểm tra
    xem một yêu cầu vừa tạo đã tồn tại chưa (hãy gọi lại create_credit_request, nó idempotent).
    Tham số: account_id C-<số> (tùy chọn), kind orders|credit_requests, status (orders: draft|confirmed|paid;
    credit_requests: submitted|approved|rejected), limit 1-50. Quyền: analyst, admin (viewer bị từ chối).
    """
    caller("read_erp")
    with timed("read_erp"):
        if account_id and not ACC_RE.match(account_id):
            raise ToolError("account_id phải có dạng C-<số>")
        if kind not in ("orders", "credit_requests"):
            raise ToolError("kind phải là orders|credit_requests")
        valid = {"orders": ("draft", "confirmed", "paid"), "credit_requests": ("submitted", "approved", "rejected")}[kind]
        if status and status not in valid:
            raise ToolError(f"status phải thuộc {valid}")
        limit = max(1, min(int(limit or 20), 50))
        table = f"erp.{kind}"
        amount = "amount_vnd" if kind == "orders" else "requested_vnd"
        cols = "id, account_id, amount_vnd, status, updated_at" if kind == "orders" else \
            "id, account_id, requested_vnd, reason, status, updated_at"
        where, params = [], []
        if account_id:
            where.append("account_id = %s")
            params.append(account_id)
        w = (" WHERE " + " AND ".join(where)) if where else ""
        summary = await _query(f"SELECT status, count(*) AS n, sum({amount}) AS total_vnd FROM {table}{w} "
                               f"GROUP BY status ORDER BY status", params)
        if status:
            where.append("status = %s")
            params.append(status)
        w = (" WHERE " + " AND ".join(where)) if where else ""
        rows = await _query(f"SELECT {cols} FROM {table}{w} ORDER BY updated_at DESC, id LIMIT %s", params + [limit])
        extra = {}
        if kind == "orders" and account_id:
            r = await _query("SELECT count(*) AS n FROM erp.orders WHERE account_id = %s AND status = 'paid' "
                             "AND updated_at >= now() - interval '90 days'", [account_id])
            extra["paid_orders_last_90_days"] = r[0]["n"]
        return {"source": f"{table} (Postgres, thời gian thực)", "summary_by_status": summary, **extra,
                "count": len(rows), "rows": rows}


@srv.tool()
async def query_gold(view: Literal["account_facts", "region_summary"] = "account_facts",
                     account_id: str | None = None) -> dict:
    """Đọc số liệu tổng hợp đã CÔNG BỐ trên Gold (lakehouse), luôn kèm gold_version.

    view=account_facts: theo khách (hạn mức, confirmed_orders, confirmed_total_vnd = doanh thu xác nhận =
    tổng đơn confirmed+paid, open_requests); cần account_id C-<số> (bỏ trống để xem 50 khách đầu).
    view=region_summary: tổng hợp theo vùng. Dùng cho câu hỏi về doanh thu xác nhận / số liệu tổng hợp.
    Khi trả lời phải nêu gold_version. Quyền: viewer, analyst, admin.
    """
    caller("query_gold")
    with timed("query_gold"):
        if view == "region_summary":
            return {"view": view, **await _pipeline("/gold/region_summary")}
        if view != "account_facts":
            raise ToolError("view phải là account_facts|region_summary")
        if account_id:
            if not ACC_RE.match(account_id):
                raise ToolError("account_id phải có dạng C-<số>")
            return {"view": view, **await _pipeline(f"/facts/{account_id}")}
        return {"view": view, **await _pipeline("/gold/account_facts?limit=50")}


@srv.tool()
async def get_lineage(limit: int = 10) -> dict:
    """Xem dòng dõi dữ liệu (OpenLineage) của các bước pipeline gần nhất và phiên bản Gold đang công bố.

    Dùng khi người dùng hỏi số liệu lấy từ đâu / phiên bản nào / cập nhật lúc nào.
    Tham số: limit 1-50 sự kiện gần nhất. Quyền: viewer, analyst, admin.
    """
    caller("get_lineage")
    with timed("get_lineage"):
        limit = max(1, min(int(limit or 10), 50))
        ev = await _pipeline(f"/lineage/events?limit={limit}")
        pub = await _pipeline("/publication")
        events = []
        for e in ev.get("events", []):
            if not e:
                continue
            rc = None
            for o in e.get("outputs", []):
                rc = (o.get("outputFacets", {}).get("outputStatistics") or {}).get("rowCount", rc)
            events.append({"job": e["job"]["name"], "event": e["eventType"], "time": e["eventTime"],
                           "inputs": [i["name"] for i in e.get("inputs", [])],
                           "outputs": [o["name"] for o in e.get("outputs", [])], "rowCount": rc})
        return {"publication": {"gold_version": pub.get("gold_version"), "published_at": pub.get("published_at"),
                                "cdc_delay_seconds": pub.get("cdc_delay_seconds")},
                "lineage_chain": "Postgres(CRM/ERP) -> Debezium -> Kafka -> bronze/cdc -> silver/* -> contract -> "
                                 "gold/account_facts -> serving.account_features",
                "events": events}


app = build_app(srv)
