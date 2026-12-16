"""Thư viện dùng chung: JWT HS256, ma trận quyền, tiện ích log không lộ bí mật."""
from __future__ import annotations

import hmac
import logging
import os
import re
import time

import jwt

ISSUER = "vin-day28"
ROLES = ("viewer", "analyst", "admin", "research")
ROLE_RANK = {"viewer": 0, "analyst": 1, "admin": 2}

# Ma trận quyền công cụ (docs/API-SPEC.md). Nguồn sự thật DUY NHẤT, backend và MCP cùng dùng.
TOOL_ROLES: dict[str, set[str]] = {
    "describe_dataset": {"viewer", "analyst", "admin", "research"},
    "read_crm": {"viewer", "analyst", "admin"},
    "read_erp": {"analyst", "admin"},
    "query_gold": {"viewer", "analyst", "admin"},
    "get_lineage": {"viewer", "analyst", "admin"},
    "search_documents": {"viewer", "analyst", "admin", "research"},
    "get_document": {"viewer", "analyst", "admin", "research"},
    "create_credit_request": {"analyst", "admin"},
    "run_python": {"viewer", "analyst", "admin"},
    "ask_research_agent": {"analyst", "admin"},
}


class AuthError(Exception):
    def __init__(self, msg: str, status: int = 401):
        super().__init__(msg)
        self.status = status


def _secret() -> str:
    s = os.environ.get("JWT_SECRET", "")
    if len(s) < 16:
        raise RuntimeError("JWT_SECRET chưa cấu hình")
    return s


def issue(sub: str, role: str, ttl: int = 3600) -> str:
    if role not in ROLES:
        raise ValueError("role không hợp lệ")
    now = int(time.time())
    return jwt.encode({"iss": ISSUER, "sub": sub, "role": role, "iat": now, "exp": now + ttl}, _secret(), algorithm="HS256")


def verify(token: str) -> dict:
    """Thuật toán cố định HS256 (không nhận 'none'), issuer đúng, bắt buộc exp/sub/role, role thuộc tập biết trước."""
    if not token:
        raise AuthError("thiếu token")
    try:
        claims = jwt.decode(token, _secret(), algorithms=["HS256"], issuer=ISSUER,
                            options={"require": ["exp", "sub", "role", "iat", "iss"]})
    except jwt.PyJWTError as e:
        raise AuthError(f"token không hợp lệ: {type(e).__name__}") from None
    if claims.get("role") not in ROLES:
        raise AuthError("role không hợp lệ", 403)
    return claims


def bearer(header_value: str | None) -> str:
    if not header_value or not header_value.lower().startswith("bearer "):
        return ""
    return header_value.split(" ", 1)[1].strip()


def allowed(tool: str, role: str) -> bool:
    return role in TOOL_ROLES.get(tool, set())


def visible_doc_roles(role: str) -> list[str]:
    """Tài liệu có min_role <= vai trò người gọi. research được xem như viewer."""
    rank = ROLE_RANK.get("viewer" if role == "research" else role, -1)
    return [r for r, k in ROLE_RANK.items() if k <= rank]


def const_eq(a: str, b: str) -> bool:
    return hmac.compare_digest((a or "").encode(), (b or "").encode())


_SECRET_RE = re.compile(r"(sk-[A-Za-z0-9_\-]{8,}|eyJ[A-Za-z0-9_\-]{10,}\.[A-Za-z0-9_\-]+\.[A-Za-z0-9_\-]+)")


class RedactFilter(logging.Filter):
    """Che khóa API / JWT trong mọi dòng log."""

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            msg = record.getMessage()
        except Exception:
            return True
        red = _SECRET_RE.sub("[REDACTED]", msg)
        if red != msg:
            record.msg, record.args = red, ()
        return True


def setup_logging(name: str) -> logging.Logger:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    for h in logging.getLogger().handlers:
        h.addFilter(RedactFilter())
    for n in ("httpx", "httpcore"):
        logging.getLogger(n).setLevel(logging.WARNING)
    return logging.getLogger(name)
