"""Khung chung cho 3 MCP server: xác thực JWT (MỖI server tự verify), kiểm vai trò theo ma trận, metrics, /health."""
from __future__ import annotations

import os
import time

from mcp.server.auth.middleware.auth_context import get_access_token
from mcp.server.auth.provider import AccessToken, TokenVerifier
from mcp.server.auth.settings import AuthSettings
from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.server.transport_security import TransportSecuritySettings
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from starlette.requests import Request
from starlette.responses import JSONResponse, Response

from day28_common import AuthError, allowed, setup_logging, verify

SERVER = os.environ.get("MCP_SERVER_NAME", "mcp")
log = setup_logging(SERVER)

TOOL_CALLS = Counter("day28_mcp_tool_calls_total", "Số lời gọi tool MCP", ["server", "tool", "outcome"])
TOOL_DENIED = Counter("day28_mcp_tool_denied_total", "Số lời gọi tool bị từ chối ở MCP server", ["server", "tool", "role"])
TOOL_SECONDS = Histogram("day28_mcp_tool_seconds", "Thời gian thực thi tool", ["server", "tool"])
AUTH_FAIL = Counter("day28_mcp_auth_failures_total", "Token bị từ chối", ["server"])


class JWTVerifier(TokenVerifier):
    """Verify JWT HS256 của người dùng (do agent-api / LiteLLM chuyển tiếp). Không tin backend."""

    async def verify_token(self, token: str) -> AccessToken | None:
        try:
            c = verify(token)
        except AuthError:
            AUTH_FAIL.labels(SERVER).inc()
            return None
        except Exception:
            AUTH_FAIL.labels(SERVER).inc()
            return None
        return AccessToken(token=token, client_id=c["sub"], subject=c["sub"], scopes=[c["role"]],
                           expires_at=int(c["exp"]), claims={"role": c["role"], "iss": c["iss"]})


def make_server(name: str, instructions: str) -> MCPServer:
    base = os.environ.get("MCP_PUBLIC_URL", f"http://{name}:8000")
    srv = MCPServer(name, instructions=instructions, token_verifier=JWTVerifier(),
                    auth=AuthSettings(issuer_url="http://agent-api:8000", resource_server_url=base,
                                      validate_token_resource=False))

    @srv.custom_route("/health", methods=["GET"])
    async def _health(_: Request) -> Response:
        return JSONResponse({"status": "ok", "server": name})

    @srv.custom_route("/metrics", methods=["GET"])
    async def _metrics(_: Request) -> Response:
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    return srv


def caller(tool: str) -> dict:
    """Lấy danh tính từ request MCP hiện tại (header Authorization), KHÔNG từ tham số tool; kiểm quyền."""
    tok = get_access_token()
    if tok is None:
        TOOL_CALLS.labels(SERVER, tool, "unauthenticated").inc()
        raise ToolError("UNAUTHENTICATED (401): thiếu hoặc sai JWT")
    role = (tok.claims or {}).get("role") or (tok.scopes[0] if tok.scopes else "")
    if not allowed(tool, role):
        TOOL_DENIED.labels(SERVER, tool, role).inc()
        TOOL_CALLS.labels(SERVER, tool, "denied").inc()
        log.info("denied tool=%s sub=%s role=%s", tool, tok.subject, role)
        raise ToolError(f"FORBIDDEN (403): vai trò '{role}' không được dùng công cụ {tool}")
    return {"sub": tok.subject or tok.client_id, "role": role}


class timed:
    def __init__(self, tool: str):
        self.tool = tool

    def __enter__(self):
        self.t0 = time.time()
        return self

    def __exit__(self, et, ev, tb):
        TOOL_SECONDS.labels(SERVER, self.tool).observe(time.time() - self.t0)
        outcome = "ok" if et is None else ("error" if not isinstance(ev, ToolError) else "rejected")
        TOOL_CALLS.labels(SERVER, self.tool, outcome).inc()
        return False


def build_app(srv: MCPServer):
    # stateless + JSON: mỗi request độc lập (phù hợp gateway LiteLLM, scale ngang); tắt chống DNS-rebinding vì
    # server chỉ nằm trong mạng nội bộ Docker và được gọi bằng tên service (Host: mcp-data:8000).
    return srv.streamable_http_app(stateless_http=True, json_response=True, host="0.0.0.0",
                                   transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False))
