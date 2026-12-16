"""Client MCP tối giản (streamable HTTP, JSON-RPC) — dùng cho agent-api và research-agent.

Tự viết thay vì dùng adapter để kiểm soát hoàn toàn header (JWT người dùng, traceparent, header chuyển tiếp của
LiteLLM) và chạy được với cả LiteLLM `/mcp` lẫn MCP server trực tiếp. Hỗ trợ phản hồi JSON và SSE.
"""
from __future__ import annotations

import itertools
import json
from typing import Any

import httpx

PROTOCOL = "2025-06-18"
_ids = itertools.count(1)


class MCPError(Exception):
    pass


def _parse(resp: httpx.Response) -> dict:
    ctype = resp.headers.get("content-type", "")
    if "text/event-stream" in ctype:
        last = None
        for line in resp.text.splitlines():
            if line.startswith("data:"):
                try:
                    msg = json.loads(line[5:].strip())
                except json.JSONDecodeError:
                    continue
                if "result" in msg or "error" in msg:
                    last = msg
        if last is None:
            raise MCPError("SSE không có kết quả")
        return last
    return resp.json() if resp.content else {}


class MCPSession:
    def __init__(self, url: str, headers: dict[str, str], timeout: float = 60):
        self.url = url
        self.headers = {"Accept": "application/json, text/event-stream", "Content-Type": "application/json", **headers}
        self.client = httpx.AsyncClient(timeout=timeout)
        self.session_id: str | None = None
        self.protocol = PROTOCOL

    async def __aenter__(self):
        res = await self._rpc("initialize", {"protocolVersion": PROTOCOL, "capabilities": {},
                                             "clientInfo": {"name": "day28-agent", "version": "1.0"}})
        self.protocol = res.get("protocolVersion", PROTOCOL)
        await self._notify("notifications/initialized")
        return self

    async def __aexit__(self, *exc):
        if self.session_id:
            try:
                await self.client.delete(self.url, headers=self._h())
            except Exception:
                pass
        await self.client.aclose()

    def _h(self) -> dict:
        h = dict(self.headers)
        if self.session_id:
            h["Mcp-Session-Id"] = self.session_id
        if self.protocol:
            h["MCP-Protocol-Version"] = self.protocol
        return h

    async def _notify(self, method: str):
        await self.client.post(self.url, headers=self._h(), json={"jsonrpc": "2.0", "method": method})

    async def _rpc(self, method: str, params: dict | None = None) -> Any:
        body = {"jsonrpc": "2.0", "id": next(_ids), "method": method, "params": params or {}}
        r = await self.client.post(self.url, headers=self._h(), json=body)
        if r.headers.get("mcp-session-id"):
            self.session_id = r.headers["mcp-session-id"]
        if r.status_code in (401, 403):
            raise MCPError(f"HTTP {r.status_code}: bị từ chối xác thực")
        if r.status_code >= 400:
            raise MCPError(f"HTTP {r.status_code}: {r.text[:300]}")
        msg = _parse(r)
        if "error" in msg:
            raise MCPError(f"{msg['error'].get('code')}: {msg['error'].get('message')}")
        return msg.get("result", {})

    async def list_tools(self) -> list[dict]:
        tools, cursor = [], None
        while True:
            res = await self._rpc("tools/list", {"cursor": cursor} if cursor else {})
            tools += res.get("tools", [])
            cursor = res.get("nextCursor")
            if not cursor:
                return tools

    async def call_tool(self, name: str, arguments: dict) -> dict:
        """Trả {is_error, data, text}; data = structuredContent (hoặc JSON parse từ text)."""
        res = await self._rpc("tools/call", {"name": name, "arguments": arguments})
        text = "\n".join(c.get("text", "") for c in res.get("content", []) if c.get("type") == "text")
        data = res.get("structuredContent")
        if isinstance(data, dict) and set(data) == {"result"}:
            data = data["result"]
        if data is None and text:
            try:
                data = json.loads(text)
            except json.JSONDecodeError:
                data = None
        return {"is_error": bool(res.get("isError")), "data": data, "text": text}
