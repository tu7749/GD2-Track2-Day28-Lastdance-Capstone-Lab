"""Chụp ảnh Grafana dashboard và Langfuse traces bằng Edge/Chrome headless qua DevTools Protocol.

Dùng: python scripts/screenshots.py [thư-mục-ra]   (mặc định submission/screenshots)
Cần gói `websockets` (pip install websockets). Mật khẩu đọc từ .env, không in ra; đăng nhập bằng fetch() trong trang.
"""
from __future__ import annotations

import asyncio
import base64
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.request

import websockets

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
OUT = os.path.abspath(sys.argv[1] if len(sys.argv) > 1 else os.path.join(ROOT, "submission", "screenshots"))
ENV = {}
for line in open(os.path.join(ROOT, ".env"), encoding="utf-8"):
    if "=" in line and not line.startswith("#"):
        k, v = line.rstrip("\n").split("=", 1)
        ENV[k] = v
PORT = 9333
BROWSERS = [r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe", r"C:\Program Files\Google\Chrome\Application\chrome.exe",
            shutil.which("chromium") or "", shutil.which("google-chrome") or "", shutil.which("microsoft-edge") or ""]


class Page:
    def __init__(self, ws):
        self.ws, self.n = ws, 0

    async def cmd(self, method, **params):
        self.n += 1
        mid = self.n
        await self.ws.send(json.dumps({"id": mid, "method": method, "params": params}))
        while True:
            msg = json.loads(await self.ws.recv())
            if msg.get("id") == mid:
                if "error" in msg:
                    raise RuntimeError(f"{method}: {msg['error']}")
                return msg.get("result", {})

    async def js(self, expr):
        r = await self.cmd("Runtime.evaluate", expression=expr, awaitPromise=True, returnByValue=True)
        return r.get("result", {}).get("value")

    async def goto(self, url, settle=8, ready=None, timeout=60):
        await self.cmd("Page.navigate", url=url)
        await asyncio.sleep(3)
        if ready:   # chờ tới khi biểu thức JS trả true (trang SPA tải dữ liệu bất đồng bộ)
            t0 = time.time()
            while time.time() - t0 < timeout and not await self.js(ready):
                await asyncio.sleep(1)
        await asyncio.sleep(settle)

    async def size(self, width, height):
        await self.cmd("Emulation.setDeviceMetricsOverride", width=width, height=height, deviceScaleFactor=1, mobile=False)

    async def shot(self, name):
        data = (await self.cmd("Page.captureScreenshot", format="png", captureBeyondViewport=False))["data"]
        path = os.path.join(OUT, name)
        with open(path, "wb") as f:
            f.write(base64.b64decode(data))
        print(f"ghi {path}")


async def main():
    os.makedirs(OUT, exist_ok=True)
    exe = next(b for b in BROWSERS if b and os.path.exists(b))
    profile = tempfile.mkdtemp(prefix="day28-shot-")
    proc = subprocess.Popen([exe, "--headless=new", f"--remote-debugging-port={PORT}", f"--user-data-dir={profile}",
                             "--window-size=1600,2300", "--no-first-run", "--disable-extensions", "about:blank"],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        for _ in range(50):
            try:
                tabs = json.load(urllib.request.urlopen(f"http://127.0.0.1:{PORT}/json/list", timeout=2))
                tab = next(t for t in tabs if t.get("type") == "page")
                break
            except Exception:
                time.sleep(0.3)
        async with websockets.connect(tab["webSocketDebuggerUrl"], max_size=64 * 1024 * 1024) as ws:
            p = Page(ws)
            await p.cmd("Page.enable")
            # ---- Grafana
            g = "http://127.0.0.1:28105"
            await p.goto(f"{g}/login", 4)
            st = await p.js(f"fetch('/login',{{method:'POST',headers:{{'Content-Type':'application/json'}},"
                            f"body:JSON.stringify({{user:'admin',password:{json.dumps(ENV['GRAFANA_ADMIN_PASSWORD'])}}})}}).then(r=>r.status)")
            print("grafana login", st)
            await p.goto(f"{g}/d/day28-platform/day28?orgId=1&from=now-3h&to=now", 15,
                         ready="document.querySelectorAll('[data-viz-panel-key],.react-grid-item').length >= 12")
            await p.shot("grafana-day28-platform.png")
            # ---- Langfuse
            lf = "http://127.0.0.1:28109"
            await p.goto(f"{lf}/auth/sign-in", 6)
            st = await p.js(
                "fetch('/api/auth/csrf').then(r=>r.json()).then(c=>fetch('/api/auth/callback/credentials',{method:'POST',"
                "headers:{'Content-Type':'application/x-www-form-urlencoded'},body:new URLSearchParams({email:'admin@day28.local',"
                f"password:{json.dumps(ENV['LANGFUSE_ADMIN_PASSWORD'])},csrfToken:c.csrfToken,json:'true'}})}})).then(r=>r.status)")
            print("langfuse login", st)
            await p.goto(f"{lf}/project/day28/traces", 5,
                         ready="document.body.innerText.includes('litellm-a')", timeout=150)
            await p.shot("langfuse-traces.png")
            basic = base64.b64encode(f"{ENV['LANGFUSE_PUBLIC_KEY']}:{ENV['LANGFUSE_SECRET_KEY']}".encode()).decode()
            tid = await p.js("fetch('/api/public/traces?limit=20',{headers:{Authorization:'Basic " + basic + "'}})"
                             ".then(r=>r.json()).then(j=>{const d=j.data||[];"
                             "const a=d.find(t=>t.name==='agent-chat')||d.find(t=>t.name==='litellm-call_mcp_tool')||d.find(t=>(t.name||'').startsWith('litellm-'));"
                             "return a?a.id:null})")
            if tid:
                await p.goto(f"{lf}/project/day28/traces/{tid}", 8,
                             ready="/litellm-/.test(document.body.innerText)", timeout=60)
                await p.shot("langfuse-trace-detail.png")
    finally:
        proc.terminate()
        try:
            proc.wait(10)
        except Exception:
            proc.kill()
        shutil.rmtree(profile, ignore_errors=True)


if __name__ == "__main__":
    asyncio.run(main())
