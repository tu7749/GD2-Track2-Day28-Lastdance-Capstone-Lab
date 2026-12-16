"""Sinh infra/grafana/dashboards/day28.json (>= 12 panel). Chạy: python scripts/gen_dashboard.py"""
import json
import os

DS = {"type": "prometheus", "uid": "prometheus"}
panels, pid = [], 0


def add(title, kind, exprs, x, y, w, h, unit=None, desc="", legend=True, thresholds=None):
    global pid
    pid += 1
    p = {"id": pid, "title": title, "type": kind, "datasource": DS, "description": desc,
         "gridPos": {"x": x, "y": y, "w": w, "h": h},
         "targets": [{"refId": chr(65 + i), "datasource": DS, "expr": e, "legendFormat": l} for i, (e, l) in enumerate(exprs)],
         "fieldConfig": {"defaults": {"unit": unit or "short"}, "overrides": []}, "options": {}}
    if kind == "timeseries":
        p["fieldConfig"]["defaults"]["custom"] = {"lineWidth": 2, "fillOpacity": 8, "showPoints": "never", "spanNulls": True}
        p["options"] = {"legend": {"displayMode": "list", "placement": "bottom", "showLegend": legend},
                        "tooltip": {"mode": "multi", "sort": "desc"}}
    if kind == "stat":
        p["options"] = {"reduceOptions": {"calcs": ["lastNotNull"]}, "colorMode": "value", "graphMode": "area",
                        "textMode": "value_and_name"}
        p["fieldConfig"]["defaults"]["color"] = {"mode": "thresholds"}
        p["fieldConfig"]["defaults"]["thresholds"] = thresholds or {"mode": "absolute", "steps": [{"color": "text", "value": None}]}
    if kind == "bargauge":
        p["options"] = {"reduceOptions": {"calcs": ["lastNotNull"]}, "orientation": "horizontal", "displayMode": "basic"}
    panels.append(p)


UPDOWN = {"mode": "absolute", "steps": [{"color": "red", "value": None}, {"color": "green", "value": 1}]}
# hàng 1: trạng thái tổng quan
add("Targets đang up (trên tổng)", "stat", [("sum(up)", "up"), ("count(up)", "tổng")], 0, 0, 6, 4)
add("Phiên bản Gold đã công bố", "stat", [("max(day28_pipeline_gold_version)", "gold_version")], 6, 0, 6, 4)
add("Độ tươi: giây từ lần publish gần nhất", "stat", [("time() - max(day28_pipeline_published_seconds)", "giây")], 12, 0, 6, 4, "s",
    "Chỉ để xem; không dùng làm alert (Gold chỉ đổi khi nguồn đổi)")
add("Chi phí LLM tích lũy (USD)", "stat", [("sum(litellm_spend_metric_total)", "USD")], 18, 0, 6, 4, "currencyUSD")
# hàng 2: target + SLO agent
add("Trạng thái scrape theo target", "bargauge", [("up", "{{job}}")], 0, 4, 8, 8, None, thresholds=UPDOWN)
add("Tỷ lệ chat thành công 1h (SLO 99%)", "timeseries", [("day28:agent_availability:ratio_1h", "availability")], 8, 4, 8, 8, "percentunit")
add("Độ trễ p95: agent vs LiteLLM", "timeseries", [("day28:agent_latency_p95:5m", "agent-api p95"),
                                                  ("day28:litellm_latency_p95:5m", "LiteLLM p95")], 16, 4, 8, 8, "s")
# hàng 3: agent & tool
add("Lượt chat theo kết quả (/phút)", "timeseries", [("sum by (outcome) (rate(day28_agent_chats_total[5m])) * 60", "{{outcome}}")], 0, 12, 8, 8)
add("Gọi công cụ theo tên (/phút)", "timeseries", [("sum by (tool) (rate(day28_agent_tool_calls_total[5m])) * 60", "{{tool}}")], 8, 12, 8, 8)
add("Công cụ bị từ chối theo vai trò", "timeseries", [("sum by (tool, role) (increase(day28_agent_tool_denied_total[15m]))", "{{role}} / {{tool}}"),
                                                      ("sum by (tool, role) (increase(day28_mcp_tool_denied_total[15m]))", "MCP {{role}} / {{tool}}")], 16, 12, 8, 8)
# hàng 4: LLM
add("Token vào/ra (/phút)", "timeseries", [("sum(rate(litellm_input_tokens_metric_total[5m])) * 60", "input"),
                                           ("sum(rate(litellm_output_tokens_metric_total[5m])) * 60", "output")], 0, 20, 8, 8)
add("Request LiteLLM theo model (/phút)", "timeseries", [("sum by (requested_model, status_code) (rate(litellm_proxy_total_requests_metric_total[5m])) * 60", "{{requested_model}} {{status_code}}")], 8, 20, 8, 8)
add("Chi phí theo virtual key (USD)", "timeseries", [("sum by (api_key_alias) (litellm_spend_metric_total)", "{{api_key_alias}}")], 16, 20, 8, 8, "currencyUSD")
# hàng 5: pipeline
add("Bước pipeline theo kết quả (/10 phút)", "timeseries", [("sum by (step, outcome) (increase(day28_pipeline_steps_total[10m]))", "{{step}} {{outcome}}")], 0, 28, 8, 8)
add("Độ trễ CDC (giây)", "timeseries", [("day28_pipeline_cdc_delay_seconds", "cdc delay")], 8, 28, 8, 8, "s", legend=False)
add("Vi phạm contract & quarantine", "timeseries", [("sum by (check) (increase(day28_pipeline_contract_failures_total[30m]))", "{{check}}"),
                                                    ("sum by (stage) (increase(day28_pipeline_quarantined_total[30m]))", "quarantine {{stage}}")], 16, 28, 8, 8)
# hàng 6: sandbox, A2A, MCP
add("Sandbox theo kết quả (/10 phút)", "timeseries", [("sum by (outcome) (increase(day28_sandbox_runs_total[10m]))", "{{outcome}}")], 0, 36, 8, 8)
add("Tác vụ A2A theo kết quả (/10 phút)", "timeseries", [("sum by (outcome) (increase(day28_a2a_tasks_total[10m]))", "{{outcome}}")], 8, 36, 8, 8)
add("Gọi tool ở MCP server (/phút)", "timeseries", [("sum by (server, outcome) (rate(day28_mcp_tool_calls_total[5m])) * 60", "{{server}} {{outcome}}")], 16, 36, 8, 8)
add("Alert đang bật", "stat", [("count(ALERTS{alertstate=\"firing\"}) or vector(0)", "firing")], 0, 44, 6, 4,
    thresholds={"mode": "absolute", "steps": [{"color": "green", "value": None}, {"color": "red", "value": 1}]})
add("Tài liệu trong Qdrant", "stat", [("max(day28_pipeline_docs_indexed)", "docs")], 6, 44, 6, 4)
add("Yêu cầu hạn mức ghi qua mcp-actions", "stat", [("sum by (outcome) (day28_credit_requests_total)", "{{outcome}}")], 12, 44, 12, 4)

dash = {"uid": "day28-platform", "title": "Day28 · Trợ lý dữ liệu nội bộ", "tags": ["day28"], "timezone": "browser",
        "schemaVersion": 41, "version": 1, "refresh": "10s", "time": {"from": "now-1h", "to": "now"}, "panels": panels}
out = os.path.join(os.path.dirname(__file__), "..", "infra", "grafana", "dashboards", "day28.json")
with open(out, "w", encoding="utf-8", newline="\n") as f:
    json.dump(dash, f, ensure_ascii=False, indent=1)
print(f"{len(panels)} panels -> {out}")
