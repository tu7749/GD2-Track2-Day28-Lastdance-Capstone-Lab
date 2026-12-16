#!/usr/bin/env bash
# Đăng ký (hoặc cập nhật) connector CDC — idempotent (PUT /config). Chạy một lần rồi thoát 0.
set -euo pipefail
URL=http://connect:8083
for i in $(seq 1 60); do curl -fsS "$URL/connectors" >/dev/null && break; sleep 3; done
code=$(curl -s -o /tmp/resp -w '%{http_code}' -X PUT -H 'Content-Type: application/json' \
  --data @/infra/connector.json "$URL/connectors/day28-cdc/config")
echo "PUT config -> HTTP $code"
[ "$code" = 200 ] || [ "$code" = 201 ] || { cat /tmp/resp; exit 1; }
for i in $(seq 1 40); do
  st=$(curl -fsS "$URL/connectors/day28-cdc/status" || true)
  if echo "$st" | grep -q '"state":"RUNNING"' && ! echo "$st" | grep -q '"state":"FAILED"'; then
    echo "connector RUNNING"; exit 0
  fi
  sleep 3
done
echo "connector chưa RUNNING: $st"; exit 1
