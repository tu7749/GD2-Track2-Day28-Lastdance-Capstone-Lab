# Hàm dùng chung cho các script (source, không chạy trực tiếp).
export MSYS_NO_PATHCONV=1   # Git Bash trên Windows: không đổi đường dẫn kiểu /app/...
dc() { docker compose --env-file .env --env-file .llm.env "$@"; }
log() { printf '\n[%s] %s\n' "$(date +%H:%M:%S)" "$*"; }
envval() { grep -E "^$1=" .env | head -1 | cut -d= -f2-; }

wait_healthy() {   # chờ các service healthy (tự viết vì `up --wait` treo khi có service chạy một lần)
  local deadline=$((SECONDS + ${WAIT_TIMEOUT:-900}))
  for s in "$@"; do
    while :; do
      local id st
      id=$(dc ps -q "$s" 2>/dev/null | head -1)
      st=$( [ -n "$id" ] && docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$id" 2>/dev/null || echo missing)
      if [ "$st" = healthy ] || [ "$st" = running ]; then printf '  %-18s %s\n' "$s" "$st"; break; fi
      if [ $SECONDS -gt $deadline ]; then echo "  $s không healthy (trạng thái: $st)" >&2; dc logs --tail 40 "$s" >&2; return 1; fi
      sleep 3
    done
  done
}

wait_exit0() {
  for s in "$@"; do
    local st=missing
    for i in $(seq 1 100); do
      local id code
      id=$(dc ps -a -q "$s" | head -1)
      st=$(docker inspect -f '{{.State.Status}}' "$id" 2>/dev/null || echo missing)
      code=$(docker inspect -f '{{.State.ExitCode}}' "$id" 2>/dev/null || echo -1)
      if [ "$st" = exited ]; then
        [ "$code" = 0 ] && { printf '  %-18s exited 0\n' "$s"; break; }
        echo "  $s thoát mã $code" >&2; dc logs --tail 30 "$s" >&2; return 1
      fi
      sleep 3
    done
    if [ "$st" != exited ]; then
      echo "  $s chưa hoàn tất (trạng thái: $st)" >&2
      return 1
    fi
  done
}

wait_http() {
  local name=$1 url=$2; shift 2
  for i in $(seq 1 60); do curl -fsS "$@" "$url" >/dev/null 2>&1 && { printf '  %-18s ok\n' "$name"; return 0; }; sleep 3; done
  echo "  $name không phản hồi" >&2; return 1
}

trigger_dag() {
  curl -fsS -u "admin:$(envval AIRFLOW_ADMIN_PASSWORD)" -H 'Content-Type: application/json' \
    -X POST "http://127.0.0.1:28102/api/v1/dags/$1/dagRuns" -d '{"conf":{}}' >/dev/null 2>&1 || true
}
