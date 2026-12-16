"""mcp-actions: thao tác GHI có kiểm soát — tạo yêu cầu nâng hạn mức (idempotent)."""
from __future__ import annotations

import hashlib
import os
import re

import psycopg
from prometheus_client import Counter
from psycopg.rows import dict_row

from mcp_base import ToolError, build_app, caller, log, make_server, timed

DSN = os.environ.get("APP_DSN", "")   # vai trò agent_app: chỉ INSERT vào erp.credit_requests
ACC_RE = re.compile(r"^C-\d{1,9}$")
MAX_VND = 5_000_000_000
WRITES = Counter("day28_credit_requests_total", "Kết quả create_credit_request", ["outcome"])

srv = make_server("mcp-actions", "Thao tác ghi có kiểm soát vào ERP. Chỉ gọi sau khi người có quyền đã duyệt.")


def request_id_from_key(key: str) -> str:
    """Mã R-<số> suy ra xác định từ idempotency_key (cùng khóa -> cùng mã)."""
    return "R-" + str(int(hashlib.sha256(key.encode()).hexdigest()[:12], 16) % 9_000_000_000 + 1_000_000_000)


@srv.tool()
async def create_credit_request(account_id: str, requested_vnd: int, reason: str, idempotency_key: str) -> dict:
    """Ghi MỘT yêu cầu nâng hạn mức tín dụng vào ERP (erp.credit_requests, trạng thái submitted). Idempotent.

    Chỉ dùng khi người dùng đã nêu rõ mã khách C-<số>, số tiền VND và lý do, VÀ người có quyền đã duyệt.
    Tham số: account_id C-<số> phải tồn tại; 0 < requested_vnd <= 5.000.000.000; reason không rỗng;
    idempotency_key 8-80 ký tự — gửi lại cùng khóa trả về cùng request_id, không tạo dòng mới.
    Trả về {request_id, status, created, idempotent_replay}. Quyền: analyst, admin (viewer luôn bị từ chối).
    """
    who = caller("create_credit_request")
    with timed("create_credit_request"):
        if not isinstance(account_id, str) or not ACC_RE.match(account_id):
            raise ToolError("account_id phải có dạng C-<số>")
        try:
            requested_vnd = int(requested_vnd)
        except (TypeError, ValueError):
            raise ToolError("requested_vnd phải là số nguyên VND") from None
        if not 0 < requested_vnd <= MAX_VND:
            raise ToolError(f"requested_vnd phải trong khoảng (0, {MAX_VND:,}] VND")
        reason = (reason or "").strip()
        if not reason or len(reason) > 500:
            raise ToolError("reason không được rỗng (tối đa 500 ký tự)")
        if not isinstance(idempotency_key, str) or not 8 <= len(idempotency_key) <= 80:
            raise ToolError("idempotency_key phải dài 8-80 ký tự")
        rid = request_id_from_key(idempotency_key)
        async with await psycopg.AsyncConnection.connect(DSN, row_factory=dict_row) as conn:
            async with conn.transaction():
                cur = await conn.execute("SELECT id, segment, status FROM crm.accounts WHERE id = %s", [account_id])
                acc = await cur.fetchone()
                if not acc:
                    WRITES.labels("account_not_found").inc()
                    raise ToolError(f"khách hàng {account_id} không tồn tại")
                cur = await conn.execute(
                    """INSERT INTO erp.credit_requests (id, account_id, requested_vnd, reason, status, idempotency_key, updated_at)
                       VALUES (%s, %s, %s, %s, 'submitted', %s, now())
                       ON CONFLICT (idempotency_key) DO NOTHING RETURNING id""",
                    [rid, account_id, requested_vnd, reason, idempotency_key])
                created = await cur.fetchone() is not None
                if not created:
                    cur = await conn.execute("SELECT id, account_id, requested_vnd, status FROM erp.credit_requests "
                                             "WHERE idempotency_key = %s", [idempotency_key])
                    old = await cur.fetchone()
                    if old and (old["account_id"] != account_id or old["requested_vnd"] != requested_vnd):
                        WRITES.labels("key_conflict").inc()
                        raise ToolError("idempotency_key đã được dùng cho một yêu cầu khác")
                    status = old["status"] if old else "submitted"
                else:
                    status = "submitted"
        WRITES.labels("created" if created else "replay").inc()
        log.info("credit_request id=%s account=%s created=%s by=%s", rid, account_id, created, who["sub"])
        return {"request_id": rid, "account_id": account_id, "requested_vnd": requested_vnd, "status": status,
                "created": created, "idempotent_replay": not created}


app = build_app(srv)
