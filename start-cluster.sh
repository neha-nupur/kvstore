#!/bin/bash
# start-cluster.sh - launch the 3-node kvstore cluster with the Gemini LLM backend.
# Prereq: export GEMINI_API_KEY=...  (free key: https://aistudio.google.com)

set -u
cd "$(dirname "$0")"

# rebuild both binaries from current source (fast, keeps fixes fresh)
echo "building binaries..."
go build -o kvnode ./cmd/kvnode || exit 1
go build -o kvgateway ./cmd/kvgateway || exit 1

if [ -z "${GEMINI_API_KEY:-}" ] && [ -z "${GOOGLE_API_KEY:-}" ]; then
  echo "ERROR: GEMINI_API_KEY is not set in this shell."
  echo "Get a free key at https://aistudio.google.com then run:"
  echo "  export GEMINI_API_KEY=your-key && ./start-cluster.sh"
  exit 1
fi

# stop any nodes from a previous run (only ours: match this binary's name)
pkill -f "^\./kvnode " 2>/dev/null && sleep 1

for i in 1 2 3; do
  nohup ./kvnode -id "$i" \
    -listen "127.0.0.1:900$i" \
    -peers 1=127.0.0.1:9001,2=127.0.0.1:9002,3=127.0.0.1:9003 \
    -data "./data$i" \
    -http-listen "127.0.0.1:808$i" \
    -peer-http 1=127.0.0.1:8081,2=127.0.0.1:8082,3=127.0.0.1:8083 \
    > "/tmp/kvnode$i.log" 2>&1 &
  echo "started node $i (pid $!)"
done

echo "waiting for a leader..."
for n in $(seq 1 30); do
  any=$(for p in 8081 8082 8083; do curl -s -m 1 "http://127.0.0.1:$p/api/v1/status"; done | grep -c '"role":"leader"')
  if [ "${any:-0}" -ge 1 ]; then break; fi
  sleep 0.5
done

for i in 1 2 3; do grep -h "AI:" "/tmp/kvnode$i.log"; done
echo "dashboards: http://127.0.0.1:8081  :8082  :8083"
echo "logs:       /tmp/kvnode1.log /tmp/kvnode2.log /tmp/kvnode3.log"
echo "stop with:  pkill -f './kvnode '"
echo
echo "optional gateway (single endpoint routing to all 3 nodes, cross-shard txns on):"
echo "  ./kvgateway -http-listen 127.0.0.1:8090 -data-dir ./gatewaydata -shards 'main=127.0.0.1:9001|127.0.0.1:9002|127.0.0.1:9003'"
