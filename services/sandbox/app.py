"""sandbox-runner: chạy Python không tin cậy trong container tạm, cứng hóa tối đa.

Người gọi CHỈ gửi `code`; image, mount, mạng, user, giới hạn đều cố định phía server.
Rủi ro đã biết: runner cần docker.sock (ai chiếm được runner là điều khiển Docker host) -> runner nằm trong mạng
nội bộ, không publish cổng, yêu cầu SANDBOX_TOKEN, không nhận tham số nào ngoài code.
"""
from __future__ import annotations

import os
import threading
import time
import uuid

import docker
from docker.errors import APIError, ImageNotFound, NotFound
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import PlainTextResponse
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from pydantic import BaseModel, Field

from day28_common import bearer, const_eq, setup_logging

log = setup_logging("sandbox")
TOKEN = os.environ.get("SANDBOX_TOKEN", "")
IMAGE = os.environ.get("SANDBOX_IMAGE", "python:3.12-slim")
TIMEOUT = float(os.environ.get("SANDBOX_TIMEOUT", "10"))
WANT_RUNTIME = os.environ.get("SANDBOX_RUNTIME", "auto")   # auto | runsc | runc
MAX_CONCURRENT = int(os.environ.get("SANDBOX_MAX_CONCURRENT", "4"))

RUNS = Counter("day28_sandbox_runs_total", "Số lần chạy sandbox", ["outcome"])
SECONDS = Histogram("day28_sandbox_run_seconds", "Thời gian chạy sandbox", buckets=(0.5, 1, 2, 3, 5, 8, 10, 15, 30))
app = FastAPI(title="sandbox-runner")
client = docker.from_env(timeout=60)
SEM = threading.BoundedSemaphore(MAX_CONCURRENT)


def _runtime() -> str:
    runtimes = (client.info().get("Runtimes") or {}).keys()
    if WANT_RUNTIME == "runsc" or (WANT_RUNTIME == "auto" and "runsc" in runtimes):
        return "runsc" if "runsc" in runtimes else "runc"
    return "runc"


RUNTIME = None


class RunReq(BaseModel):
    code: str = Field(min_length=1, max_length=8000)

    model_config = {"extra": "forbid"}   # không cho truyền image/mount/network...


def _auth(request: Request):
    if not TOKEN or not const_eq(bearer(request.headers.get("authorization")), TOKEN):
        raise HTTPException(401, "unauthorized")


def run_code(code: str) -> dict:
    global RUNTIME
    RUNTIME = RUNTIME or _runtime()
    name = f"day28-sbx-{uuid.uuid4().hex[:12]}"
    t0 = time.time()
    c = None
    timed_out = False
    try:
        c = client.containers.create(
            IMAGE, command=["python", "-I", "-c", code],
            name=name, user="65534:65534", network_mode="none", read_only=True, cap_drop=["ALL"],
            security_opt=["no-new-privileges:true"], pids_limit=64, mem_limit="128m", memswap_limit="128m",
            nano_cpus=500_000_000, tmpfs={"/tmp": "rw,noexec,nosuid,nodev,size=16m"}, working_dir="/tmp",
            environment={"HOME": "/tmp", "PYTHONDONTWRITEBYTECODE": "1"}, runtime=RUNTIME,
            labels={"day28.sandbox": "1"}, ipc_mode="none", detach=True, stdin_open=False, tty=False,
            ulimits=[docker.types.Ulimit(name="nofile", soft=64, hard=64),
                     docker.types.Ulimit(name="fsize", soft=1 << 20, hard=1 << 20)],
        )
        c.start()
        try:
            res = c.wait(timeout=TIMEOUT)
            exit_code = int(res.get("StatusCode", -1))
        except Exception:   # requests ReadTimeout / ConnectionError khi quá hạn
            timed_out = True
            try:
                c.kill()
            except APIError:
                pass
            exit_code = 137
        stdout = c.logs(stdout=True, stderr=False).decode("utf-8", "replace")[:4000]
        stderr = c.logs(stdout=False, stderr=True).decode("utf-8", "replace")[:2000]
        c.reload()
        state = c.attrs.get("State", {})
        runtime = c.attrs.get("HostConfig", {}).get("Runtime") or RUNTIME
        oom = bool(state.get("OOMKilled"))
        outcome = "timeout" if timed_out else ("ok" if exit_code == 0 else "error")
        RUNS.labels(outcome).inc()
        return {"exit_code": exit_code, "timed_out": timed_out, "stdout": stdout, "stderr": stderr,
                "oom_killed": oom, "runtime": runtime, "seconds": round(time.time() - t0, 3)}
    finally:
        SECONDS.observe(time.time() - t0)
        if c is not None:
            try:
                c.remove(force=True)   # LUÔN xóa
            except (APIError, NotFound):
                pass


@app.on_event("startup")
def _warm():
    try:
        client.images.get(IMAGE)
    except ImageNotFound:
        log.info("pull sandbox image %s", IMAGE)
        client.images.pull(IMAGE)
    # dọn container sót lại (nếu runner chết giữa chừng)
    for c in client.containers.list(all=True, filters={"label": "day28.sandbox=1"}):
        try:
            c.remove(force=True)
        except APIError:
            pass


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/metrics")
def metrics():
    return PlainTextResponse(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/probe")
def probe(request: Request):
    _auth(request)
    r = run_code("import platform,os;print(platform.release());print(os.getuid())")
    lines = r["stdout"].split()
    return {"kernel": lines[0] if lines else None, "uid": lines[1] if len(lines) > 1 else None,
            "runtime": r["runtime"], "image": IMAGE, "network": "none", "read_only": True}


@app.post("/run")
def run(req: RunReq, request: Request):
    _auth(request)
    if not SEM.acquire(timeout=15):
        RUNS.labels("busy").inc()
        raise HTTPException(429, "sandbox bận")
    try:
        return run_code(req.code)
    except Exception as e:
        RUNS.labels("error").inc()
        log.exception("sandbox lỗi")
        raise HTTPException(500, f"sandbox lỗi: {type(e).__name__}")
    finally:
        SEM.release()
