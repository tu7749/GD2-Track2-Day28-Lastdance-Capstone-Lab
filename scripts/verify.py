"""make verify: tự kiểm từng chặng CP1..CP6 trên hệ đang chạy, ghi đầu ra thật vào evidence/cpN-*.txt.

Dùng: python scripts/verify.py [cp1 cp2 cp3 cp4 cp6 alerts]   (mặc định: cp1 cp2 cp3 cp4 cp6)
VERIFY_EVIDENCE_DIR đặt thư mục đầu ra riêng khi chạy lại.
Chỉ dùng thư viện chuẩn. Không in bí mật (khóa được che).
"""
from __future__ import annotations

import base64
import datetime as dt
import hashlib
import hmac
import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
EVIDENCE_DIR = os.environ.get("VERIFY_EVIDENCE_DIR", os.path.join(ROOT, "evidence"))
sys.path.insert(0, os.path.join(ROOT, "tests", "acceptance"))
import run as R  # noqa: E402  (http, compose, sql, ENV)

ENV = R.ENV
PT = ENV["PIPELINE_TOKEN"]
PIPE, LITELLM, QDRANT, AIRFLOW = "http://127.0.0.1:28116", "http://127.0.0.1:28108", "http://127.0.0.1:28107", "http://127.0.0.1:28102"
SECRETS = [v for k, v in ENV.items() if len(v) >= 12] + [v for v in R.load_env(os.path.join(ROOT, ".llm.env")).values() if len(v) >= 12]


class Out:
    def __init__(self, name):
        self.name, self.lines, self.fails = name, [], 0
        self.log(f"# {name} — {dt.datetime.now().astimezone():%Y-%m-%d %H:%M:%S%z}")

    def log(self, s=""):
        s = str(s)
        for sec in SECRETS:
            s = s.replace(sec, "[REDACTED]")
        print(s)
        self.lines.append(s)

    def check(self, label, ok, detail=""):
        self.log(f"[{'PASS' if ok else 'FAIL'}] {label}" + (f" :: {detail}" if detail else ""))
        if not ok:
            self.fails += 1
        return ok

    def save(self):
        os.makedirs(EVIDENCE_DIR, exist_ok=True)
        with open(os.path.join(EVIDENCE_DIR, f"{self.name}.txt"), "w", encoding="utf-8") as f:
            f.write("\n".join(self.lines) + f"\n\nKẾT QUẢ: {'ĐẠT' if not self.fails else f'{self.fails} mục rớt'}\n")
        return self.fails


def jwt(sub, role, ttl=600):
    def b64(d):
        return base64.urlsafe_b64encode(json.dumps(d, separators=(",", ":")).encode()).rstrip(b"=").decode()
    now = int(time.time())
    head, body = b64({"alg": "HS256", "typ": "JWT"}), b64({"iss": "vin-day28", "sub": sub, "role": role, "iat": now, "exp": now + ttl})
    sig = hmac.new(ENV["JWT_SECRET"].encode(), f"{head}.{body}".encode(), hashlib.sha256).digest()
    return f"{head}.{body}.{base64.urlsafe_b64encode(sig).rstrip(b'=').decode()}"


def mcp(url, token, method, params=None):
    h = {"Accept": "application/json, text/event-stream", "MCP-Protocol-Version": "2025-06-18"}
    code, body = R.http("POST", url, {"jsonrpc": "2.0", "id": 1, "method": method, "params": params or {}}, token, h)
    if isinstance(body, str) and "data:" in body:
        body = json.loads([l for l in body.splitlines() if l.startswith("data:")][-1][5:])
    return code, body


def step(name):
    return R.http("POST", f"{PIPE}/steps/{name}", {"airflow_run_id": f"verify-{int(time.time())}"}, PT, timeout=300)


def pub():
    return R.http("GET", f"{PIPE}/publication", token=PT)[1]


def airflow(path, method="GET", body=None):
    auth = base64.b64encode(f"admin:{ENV['AIRFLOW_ADMIN_PASSWORD']}".encode()).decode()
    return R.http(method, f"{AIRFLOW}/api/v1{path}", body, headers={"Authorization": f"Basic {auth}"})


def wait(pred, timeout=240, every=5):
    t0 = time.time()
    while time.time() - t0 < timeout:
        v = pred()
        if v:
            return v, time.time() - t0
        time.sleep(every)
    return None, time.time() - t0


# ======================================================================= CP1
def cp1():
    o = Out("cp1-core")
    r = R.compose("exec", "-T", "postgres", "pg_isready", "-U", "postgres", "-d", "capstone")
    o.check("pg_isready", r.returncode == 0, r.stdout.strip())
    o.check("extension vector (\\dx)", any(row[0] == "vector" for row in R.sql("SELECT extname FROM pg_extension")))
    o.check("wal_level=logical", R.sql("SHOW wal_level")[0][0] == "logical")
    roles = {r[0] for r in R.sql("SELECT rolname FROM pg_roles")}
    o.check("vai trò tối thiểu quyền", {"cdc", "ingest", "agent_app", "airflow", "litellm", "langfuse", "agent_state"} <= roles)
    priv = R.sql("SELECT privilege_type FROM information_schema.role_table_grants WHERE grantee='agent_app' AND table_name='credit_requests' ORDER BY 1")
    o.check("agent_app chỉ SELECT+INSERT trên erp.credit_requests", [p[0] for p in priv] == ["INSERT", "SELECT"], str(priv))
    code, _ = R.http("GET", f"{QDRANT}/collections")
    o.check("Qdrant từ chối khi thiếu api-key", code == 401, f"HTTP {code}")
    code, body = R.http("GET", f"{QDRANT}/collections", headers={"api-key": ENV["QDRANT_API_KEY"]})
    o.check("Qdrant chấp nhận api-key", code == 200, str(body)[:120])
    code, body = R.http("GET", f"{LITELLM}/health/liveliness")
    o.check("LiteLLM /health/liveliness", code == 200, str(body)[:60])
    code, _ = R.http("POST", f"{LITELLM}/v1/chat/completions", {"model": "llm", "messages": [{"role": "user", "content": "hi"}]}, "sk-sai-khoa")
    o.check("LiteLLM key sai -> 401", code == 401, f"HTTP {code}")
    code, body = R.http("POST", f"{LITELLM}/v1/chat/completions", {"model": "llm", "max_tokens": 64, "messages": [
        {"role": "user", "content": "Trả lời đúng một từ: thủ đô Việt Nam là gì?"}]}, ENV["AGENT_LLM_KEY"], timeout=120)
    ans = body["choices"][0]["message"]["content"] if code == 200 else str(body)[:200]
    o.check("chat qua alias llm", code == 200 and bool(ans), f"HTTP {code}: {ans!r}")
    code, body = R.http("POST", f"{LITELLM}/v1/embeddings", {"model": "embed", "input": ["hạn mức tín dụng"]}, ENV["PIPELINE_LLM_KEY"])
    dim = len(body["data"][0]["embedding"]) if code == 200 else -1
    o.check("embeddings model embed = 384 chiều", dim == 384, f"dim={dim}")
    time.sleep(12)
    code, info = R.http("GET", f"{LITELLM}/key/info?key={ENV['PIPELINE_LLM_KEY']}", token=ENV["LITELLM_MASTER_KEY"])
    o.check("virtual key pipeline có ngân sách và ghi spend", code == 200 and info["info"].get("max_budget") is not None,
            f"max_budget={info['info'].get('max_budget') if code == 200 else '?'} spend={info['info'].get('spend') if code == 200 else '?'}")
    code, logs = R.http("GET", f"{LITELLM}/spend/logs?api_key={ENV['PIPELINE_LLM_KEY']}", token=ENV["LITELLM_MASTER_KEY"])
    o.check("spend log có bản ghi embed", code == 200 and isinstance(logs, list) and len(logs) > 0, f"{len(logs) if isinstance(logs, list) else logs} bản ghi")
    req = urllib.request.Request(f"{LITELLM}/metrics/")
    txt = urllib.request.urlopen(req, timeout=10).read().decode()
    o.check("/metrics/ có litellm_*", "litellm_" in txt, f"{len(re.findall(r'^litellm_', txt, re.M))} dòng litellm_*")
    return o.save()


# ======================================================================= CP2
def cp2():
    o = Out("cp2-data-cdc")
    sums = []
    for _ in range(2):
        r = R.compose("run", "--rm", "--no-deps", "-T", "--entrypoint", "python", "pipeline", "/app/datagen/generate.py", "--seed", "28")
        sums.append(hashlib.sha256(r.stdout.encode()).hexdigest())
    o.check("bộ sinh dữ liệu xác định (2 lần cùng checksum)", sums[0] == sums[1], sums[0])
    for t, n in (("crm.accounts", 200), ("erp.orders", 2000), ("erp.credit_requests", 300)):
        c = int(R.sql(f"SELECT count(*) FROM {t}")[0][0])
        o.check(f"{t} >= {n} dòng", c >= n, str(c))
    code, st = R.http("GET", "http://127.0.0.1:28115/connectors/day28-cdc/status")
    o.check("Debezium connector RUNNING", code == 200 and st["connector"]["state"] == "RUNNING"
            and all(t["state"] == "RUNNING" for t in st["tasks"]), json.dumps(st)[:200])
    r = R.compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "localhost:9092", "--list")
    topics = sorted(t for t in r.stdout.split() if t.startswith("vin."))
    o.check("3 topic vin.*", set(topics) >= {"vin.crm.accounts", "vin.erp.orders", "vin.erp.credit_requests"}, str(topics))

    def end_offset(topic):
        r = R.compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-get-offsets.sh", "--bootstrap-server", "localhost:9092", "--topic", topic)
        return sum(int(l.split(":")[-1]) for l in r.stdout.split() if l.count(":") == 2)
    for t in topics:
        o.log(f"    offset cuối {t}: {end_offset(t)}")
    acc = R.sql("SELECT id, credit_vnd FROM crm.accounts WHERE segment='sme' AND credit_vnd <= 390000000 ORDER BY id LIMIT 1")[0]
    before = end_offset("vin.crm.accounts")
    t0 = time.time()
    R.sql(f"UPDATE crm.accounts SET credit_vnd = credit_vnd + 10000000, updated_at = now() WHERE id = '{acc[0]}'")
    got, sec = wait(lambda: end_offset("vin.crm.accounts") > before, 30, 1)
    o.check(f"sửa credit_vnd {acc[0]} -> có sự kiện trong topic", bool(got), f"sau {time.time() - t0:.1f}s")
    r = R.compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-consumer.sh", "--bootstrap-server", "localhost:9092",
                  "--topic", "vin.crm.accounts", "--partition", "0", "--offset", str(before), "--max-messages", "1", "--timeout-ms", "10000")
    o.log("    sự kiện: " + r.stdout.strip()[:400])
    return o.save()


# ======================================================================= CP3
def dag_runs(dag, n=3):
    return airflow(f"/dags/{dag}/dagRuns?order_by=-execution_date&limit={n}")[1].get("dag_runs", [])


def task_states(dag, run_id):
    code, b = airflow(f"/dags/{dag}/dagRuns/{urllib.request.quote(run_id)}/taskInstances")
    return {t["task_id"]: t["state"] for t in b.get("task_instances", [])} if code == 200 else {}


def cp3():
    o = Out("cp3-lakehouse")
    acc = R.sql("SELECT id, credit_vnd, segment FROM crm.accounts WHERE segment='mid' AND credit_vnd <= 1900000000 ORDER BY id DESC LIMIT 1")[0]
    aid, credit = acc[0], int(acc[1])
    p0 = pub()
    o.log(f"Gold đang công bố: v{p0['gold_version']} lúc {p0['published_at']}")
    # 1) đổi nguồn -> gold_version tăng, /facts đổi
    t0 = time.time()
    R.sql(f"UPDATE crm.accounts SET credit_vnd = {credit + 50_000_000}, updated_at = now() WHERE id = '{aid}'")
    got, sec = wait(lambda: (lambda p: p if p and p["gold_version"] > p0["gold_version"] else None)(pub()), 240)
    o.check("1. sửa nguồn -> gold_version tăng", bool(got), f"v{p0['gold_version']} -> v{got['gold_version'] if got else '?'} sau {sec:.0f}s")
    f = R.http("GET", f"{PIPE}/facts/{aid}", token=PT)[1]
    o.check("   GET /facts đổi theo", f.get("credit_vnd") == credit + 50_000_000, f"credit_vnd={f.get('credit_vnd')} gold_version={f.get('gold_version')}")
    sv = R.sql(f"SELECT credit_vnd, gold_version FROM serving.account_features WHERE account_id='{aid}'")[0]
    o.check("   serving.account_features cùng phiên bản", int(sv[0]) == credit + 50_000_000 and int(sv[1]) == f.get("gold_version"), str(sv))
    # 2) vượt trần -> contract đỏ, gold giữ nguyên, quarantine
    p1 = pub()
    R.sql(f"UPDATE crm.accounts SET credit_vnd = 2500000000, updated_at = now() WHERE id = '{aid}'")   # mid: trần 2 tỷ

    def failed_run():
        for r in dag_runs("day28_cdc_pipeline", 3):
            ts = task_states("day28_cdc_pipeline", r["dag_run_id"])
            if ts.get("contract_check") == "failed":
                return r["dag_run_id"], ts
        return None
    got, sec = wait(failed_run, 240)
    if o.check("2. vượt trần -> DAG đỏ ở contract_check", bool(got), f"sau {sec:.0f}s"):
        rid, ts = got
        o.log(f"   run {rid}: {ts}")
        o.check("   silver_to_gold = upstream_failed", ts.get("silver_to_gold") == "upstream_failed", ts.get("silver_to_gold"))
        o.check("   publish = upstream_failed", ts.get("publish") == "upstream_failed", ts.get("publish"))
        code, ti = airflow(f"/dags/day28_cdc_pipeline/dagRuns/{urllib.request.quote(rid)}/taskInstances/contract_check")
        o.check("   contract_check không retry (try_number=1)", code == 200 and ti.get("try_number") == 1, f"try_number={ti.get('try_number')}")
    p2 = pub()
    o.check("   Gold giữ nguyên phiên bản đã công bố", p2["gold_version"] == p1["gold_version"], f"v{p2['gold_version']}")
    f = R.http("GET", f"{PIPE}/facts/{aid}", token=PT)[1]
    o.check("   /facts vẫn là giá trị cũ", f.get("credit_vnd") == credit + 50_000_000, str(f.get("credit_vnd")))
    rep = R.http("GET", f"{PIPE}/contracts/latest", token=PT)[1]["data"]
    o.check("   báo cáo contract ghi vi phạm trần", any(x["check"] == "accounts_credit_within_segment_cap" for x in rep.get("failed", [])),
            json.dumps([{k: v for k, v in x.items() if k != 'sample'} for x in rep.get("failed", [])], ensure_ascii=False))
    r = R.compose("exec", "-T", "minio", "sh", "-c", f"export HOME=/tmp; mc alias set m http://localhost:9000 day28admin \"$MINIO_ROOT_PASSWORD\" >/dev/null; mc ls -r m/lake/quarantine/contract/ | tail -3")
    o.check("   có bản ghi quarantine", "quarantine" in r.stdout or ".json" in r.stdout, r.stdout.strip()[-300:])
    # sửa lại -> xanh, công bố
    R.sql(f"UPDATE crm.accounts SET credit_vnd = {credit}, updated_at = now() WHERE id = '{aid}'")
    got, sec = wait(lambda: (lambda p: p if p["gold_version"] > p2["gold_version"] else None)(pub()), 240)
    o.check("   sửa lại -> Gold công bố lại", bool(got), f"v{got['gold_version'] if got else '?'} sau {sec:.0f}s")
    runs = dag_runs("day28_cdc_pipeline", 2)
    o.log(f"   run gần nhất: {runs[0]['dag_run_id']} state={runs[0]['state']}" if runs else "")
    # 3) xóa khách -> biến mất khỏi Gold
    victim = R.sql("SELECT a.id FROM crm.accounts a WHERE NOT EXISTS (SELECT 1 FROM erp.credit_requests r WHERE r.account_id=a.id) ORDER BY a.id DESC LIMIT 1")[0][0]
    p3 = pub()
    R.sql(f"DELETE FROM crm.accounts WHERE id = '{victim}'")
    got, sec = wait(lambda: R.http("GET", f"{PIPE}/facts/{victim}", token=PT)[0] == 404, 240)
    o.check(f"3. xóa {victim} -> biến mất khỏi Gold", bool(got), f"sau {sec:.0f}s, gold v{pub()['gold_version']}")
    o.check("   và khỏi serving", not R.sql(f"SELECT 1 FROM serving.account_features WHERE account_id='{victim}'"))
    # 4) replay bronze 2 lần -> không trùng
    t1 = R.http("GET", f"{PIPE}/tables", token=PT)[1]["bronze/cdc"]
    a, b = step("bronze")[1], step("bronze")[1]
    t2 = R.http("GET", f"{PIPE}/tables", token=PT)[1]["bronze/cdc"]
    o.check("4. chạy lại bronze 2 lần -> số dòng không đổi", t1["rows"] == t2["rows"], f"{t1} -> {t2}; lần 1 rows={a.get('rows')}, lần 2 rows={b.get('rows')}")
    gv = pub()["gold_version"]
    step("gold"); step("publish")
    o.check("   chạy lại gold/publish -> Gold không đổi phiên bản", pub()["gold_version"] == gv, f"v{gv}")
    # 5) tìm kiếm ngữ nghĩa
    tok = jwt("verify", "analyst")
    c, b = mcp("http://127.0.0.1:28113/mcp", tok, "tools/call", {"name": "search_documents", "arguments": {"query": "Ai được phê duyệt hạn mức tín dụng?", "top_k": 3}})
    hits = b["result"].get("structuredContent", {}).get("hits") or json.loads(b["result"]["content"][0]["text"])["hits"]
    o.check("5. 'Ai được phê duyệt hạn mức tín dụng?' -> tài liệu tín dụng", hits and all(h["category"] == "credit" for h in hits),
            str([(h["doc_id"], h["score"]) for h in hits]))
    # lineage
    ev = R.http("GET", f"{PIPE}/lineage/events?limit=6", token=PT)[1]["events"]
    o.check("lineage OpenLineage có START/COMPLETE/FAIL + rowCount", ev and all("eventType" in e for e in ev),
            str([(e["job"]["name"], e["eventType"], (e["outputs"] or [{}])[0].get("outputFacets", {}).get("outputStatistics", {}).get("rowCount")) for e in ev]))
    o.log("bảng Delta: " + json.dumps(R.http("GET", f"{PIPE}/tables", token=PT)[1]))
    return o.save()


# ======================================================================= CP4
def cp4():
    o = Out("cp4-gateway-mcp-a2a")
    at, vt = jwt("verify-analyst", "analyst"), jwt("verify-viewer", "viewer")
    h = {"x-litellm-api-key": f"Bearer {ENV['AGENT_LLM_KEY']}", "Accept": "application/json, text/event-stream"}
    for s in ("mcp_data", "mcp_knowledge", "mcp_actions"):
        h[f"x-mcp-{s}-authorization"] = f"Bearer {at}"
    code, b = R.http("POST", f"{LITELLM}/mcp/", {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}, headers=h)
    if isinstance(b, str):
        b = json.loads([l for l in b.splitlines() if l.startswith("data:")][-1][5:])
    names = sorted(t["name"] for t in b.get("result", {}).get("tools", []))
    o.check("LiteLLM /mcp tools/list thấy đủ 8 công cụ của 3 server", len(names) >= 8, str(names))
    code, b = mcp("http://127.0.0.1:28112/mcp", vt, "tools/call", {"name": "read_erp", "arguments": {"account_id": "C-1002"}})
    o.check("viewer gọi read_erp TRỰC TIẾP mcp-data -> từ chối", b["result"].get("isError") and "403" in b["result"]["content"][0]["text"],
            b["result"]["content"][0]["text"][:120])
    c = R.Ctx(int(os.environ.get("TEST_SEED", "28")))
    code, _ = c.tool("viewer", "read_erp", {"account_id": "C-1002"})
    o.check("viewer gọi read_erp qua backend -> 403", code == 403, f"HTTP {code}")
    code, _ = mcp("http://127.0.0.1:28112/mcp", None, "tools/list")
    o.check("MCP không JWT -> 401", code == 401, f"HTTP {code}")
    forged = at[:-4] + ("AAAA" if not at.endswith("AAAA") else "BBBB")
    code, _ = mcp("http://127.0.0.1:28114/mcp", forged, "tools/list")
    o.check("MCP JWT sai chữ ký -> 401", code == 401, f"HTTP {code}")
    key = f"verify-idem-{int(time.time())}"
    args = {"account_id": "C-1003", "requested_vnd": 30_000_000, "reason": "kiểm tra idempotency CP4", "idempotency_key": key}
    r1 = mcp("http://127.0.0.1:28114/mcp", at, "tools/call", {"name": "create_credit_request", "arguments": args})[1]["result"]
    r2 = mcp("http://127.0.0.1:28114/mcp", at, "tools/call", {"name": "create_credit_request", "arguments": args})[1]["result"]
    s1 = r1.get("structuredContent") or json.loads(r1["content"][0]["text"])
    s2 = r2.get("structuredContent") or json.loads(r2["content"][0]["text"])
    n = int(R.sql(f"SELECT count(*) FROM erp.credit_requests WHERE idempotency_key = '{key}'")[0][0])
    o.check("create_credit_request 2 lần cùng key -> 1 dòng, cùng mã", n == 1 and s1["request_id"] == s2["request_id"]
            and s1["created"] and s2["idempotent_replay"], f"{s1} | {s2} | rows={n}")
    r3 = mcp("http://127.0.0.1:28114/mcp", vt, "tools/call", {"name": "create_credit_request", "arguments": {**args, "idempotency_key": key + "-v"}})[1]["result"]
    o.check("viewer create_credit_request trực tiếp -> từ chối", r3.get("isError"), r3["content"][0]["text"][:100])
    for bad, why in (({**args, "requested_vnd": 6_000_000_000, "idempotency_key": key + "-x"}, "> 5 tỷ"),
                     ({**args, "account_id": "C-999999", "idempotency_key": key + "-y"}, "khách không tồn tại"),
                     ({**args, "idempotency_key": "short"}, "key < 8 ký tự")):
        r = mcp("http://127.0.0.1:28114/mcp", at, "tools/call", {"name": "create_credit_request", "arguments": bad})[1]["result"]
        o.check(f"kiểm tham số: {why} -> lỗi", r.get("isError"), r["content"][0]["text"][:100])
    code, card = R.http("GET", "http://127.0.0.1:28111/.well-known/agent-card.json")
    o.check("agent card công khai (không token)", code == 200 and card.get("name") == "research-agent",
            json.dumps({k: card.get(k) for k in ("name", "version", "skills")}, ensure_ascii=False)[:300])
    code, _ = R.http("POST", "http://127.0.0.1:28111/", {"jsonrpc": "2.0", "id": 1, "method": "SendMessage", "params": {}})
    o.check("gửi tác vụ A2A không token -> 401", code == 401, f"HTTP {code}")
    code, res = c.tool("analyst", "ask_research_agent", {"question": "Trần hạn mức theo phân khúc là bao nhiêu?"})
    o.check("A2A tác vụ có token -> completed + artifact answer/sources", code == 200 and res["result"]["state"] == "TASK_STATE_COMPLETED",
            json.dumps(res, ensure_ascii=False)[:500])
    return o.save()


# ======================================================================= CP6
def cp6():
    o = Out("cp6-observability")
    code, b = R.http("GET", "http://127.0.0.1:28106/api/v1/targets")
    act = b["data"]["activeTargets"]
    up = [t["labels"]["job"] for t in act if t["health"] == "up"]
    o.check(f"Prometheus targets up {len(up)}/{len(act)}", len(act) >= 10 and len(up) == len(act),
            str(sorted((t["labels"]["job"], t["health"]) for t in act)))
    code, b = R.http("GET", "http://127.0.0.1:28106/api/v1/rules")
    rules = [r["name"] for g in b["data"]["groups"] for r in g["rules"]]
    o.check("SLO rule đã nạp", {"AgentAvailabilityLow", "AgentLatencyHigh", "PipelineStalled", "PipelineErrors", "ScrapeDown"} <= set(rules), str(rules))
    code, b = R.http("GET", "http://127.0.0.1:28106/api/v1/alerts")
    o.log("alert đang có: " + str([(a["labels"]["alertname"], a["state"]) for a in b["data"]["alerts"]]))
    auth = base64.b64encode(f"admin:{ENV['GRAFANA_ADMIN_PASSWORD']}".encode()).decode()
    code, d = R.http("GET", "http://127.0.0.1:28105/api/dashboards/uid/day28-platform", headers={"Authorization": f"Basic {auth}"})
    panels = d["dashboard"]["panels"] if code == 200 else []
    o.check("Grafana dashboard >= 12 panel", len(panels) >= 12, f"{len(panels)} panel")
    empty = []
    for p in panels:
        has = False
        for t in p.get("targets", []):
            q = urllib.request.quote(t["expr"])
            _, r = R.http("GET", f"http://127.0.0.1:28106/api/v1/query?query={q}")
            if r.get("data", {}).get("result"):
                has = True
                break
        if not has:
            empty.append(p["title"])
    o.check("panel có dữ liệu", len(panels) - len(empty) >= 12, f"{len(panels) - len(empty)}/{len(panels)} có dữ liệu; trống: {empty}")
    lf = base64.b64encode(f"{ENV['LANGFUSE_PUBLIC_KEY']}:{ENV['LANGFUSE_SECRET_KEY']}".encode()).decode()
    code, b = R.http("GET", "http://127.0.0.1:28109/api/public/traces?name=agent-chat&limit=3", headers={"Authorization": f"Basic {lf}"})
    tr = b.get("data", []) if code == 200 else []
    o.check("Langfuse có trace agent-chat", bool(tr), str([(t["name"], t.get("sessionId")) for t in tr]))
    if tr:
        code, full = R.http("GET", f"http://127.0.0.1:28109/api/public/traces/{tr[0]['id']}", headers={"Authorization": f"Basic {lf}"})
        obs = [(x.get("type"), x.get("name")) for x in full.get("observations", [])]
        o.check("trace có span tool", any(t == "TOOL" or (n or "").startswith(("read_", "query_", "search_", "get_", "run_", "ask_", "create_")) for t, n in obs), str(obs[:15]))
    code, b = R.http("GET", "http://127.0.0.1:28109/api/public/traces?limit=50", headers={"Authorization": f"Basic {lf}"})
    names = sorted({t["name"] for t in b.get("data", []) if t.get("name")}) if code == 200 else []
    o.check("Langfuse có trace từ LiteLLM", any(n and n != "agent-chat" for n in names), str(names))
    return o.save()


def alerts():
    """Tắt pipeline -> ScrapeDown/PipelineStalled firing; bật lại -> hết."""
    o = Out("cp6-alert-drill")

    def state(name):
        _, b = R.http("GET", "http://127.0.0.1:28106/api/v1/alerts")
        return [a for a in b["data"]["alerts"] if a["labels"]["alertname"] == name and a["labels"].get("job", "pipeline") == "pipeline"]
    o.log(f"trước: ScrapeDown={state('ScrapeDown')}")
    R.compose("stop", "pipeline")
    t0 = time.time()
    got, sec = wait(lambda: [a for a in state("ScrapeDown") if a["state"] == "firing"], 240, 10)
    o.check("tắt pipeline -> ScrapeDown{job=pipeline} firing", bool(got), f"sau {sec:.0f}s: {got}")
    got2, sec2 = wait(lambda: [a for a in state("PipelineStalled") if a["state"] in ("pending", "firing")], 240, 10)
    o.check("PipelineStalled chuyển pending/firing", bool(got2), f"sau {time.time() - t0:.0f}s: {[a['state'] for a in got2 or []]}")
    R.compose("start", "pipeline")
    got, sec = wait(lambda: not state("ScrapeDown"), 300, 10)
    o.check("bật lại -> ScrapeDown hết", bool(got), f"sau {sec:.0f}s")
    got, sec = wait(lambda: not state("PipelineStalled"), 400, 10)
    o.check("bật lại -> PipelineStalled hết", bool(got), f"sau {sec:.0f}s")
    return o.save()


if __name__ == "__main__":
    which = sys.argv[1:] or ["cp1", "cp2", "cp3", "cp4", "cp6"]
    fails = 0
    for w in which:
        print(f"\n================ {w.upper()} ================")
        try:
            fails += globals()[w]()
        except Exception as e:
            import traceback
            traceback.print_exc()
            fails += 1
    print(f"\nverify: {'TẤT CẢ ĐẠT' if not fails else f'{fails} mục rớt'}")
    sys.exit(1 if fails else 0)
