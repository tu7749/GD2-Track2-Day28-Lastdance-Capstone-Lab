#!/usr/bin/env bash
cd "$(dirname "$0")/.."
source scripts/lib.sh
dc ps -a --format 'table {{.Service}}\t{{.Status}}\t{{.Ports}}'
echo
docker stats --no-stream --format 'table {{.Name}}\t{{.MemUsage}}\t{{.CPUPerc}}' $(dc ps -q) 2>/dev/null
