#!/usr/bin/env bash
set -euo pipefail

TARGET_URL="${1:-http://192.168.122.11}"
MODE="${2:-all}" # "traffic", "incident", or "all"

echo "=== OpsBoard Traffic & Incident Generator -> ${TARGET_URL} (mode: ${MODE}) ==="

if [[ "${MODE}" == "traffic" || "${MODE}" == "all" ]]; then
  echo "[1/2] Sending 60 normal requests + 10 slow (350ms) requests to populate RED graphs..."
  for i in $(seq 1 60); do
    curl -fsS "${TARGET_URL}/api/v1/items" >/dev/null &
    if (( i % 6 == 0 )); then
      curl -fsS "${TARGET_URL}/api/v1/simulate/slow?ms=350" >/dev/null &
    fi
  done
  wait
  echo "      Normal + latency traffic burst complete."
fi

if [[ "${MODE}" == "incident" || "${MODE}" == "all" ]]; then
  echo "[2/2] Triggering controlled HTTP 500 spike (20x errors across 20s) to fire OpsBoardHighErrorRate..."
  for wave in 1 2; do
    for i in $(seq 1 10); do
      curl -s -o /dev/null "${TARGET_URL}/api/v1/simulate/error" &
    done
    wait
    sleep 10
  done
  echo "      HTTP 500 burst sent! Watch Prometheus (:30900/alerts), Grafana (:30300), and Discord (~30s)!"
fi

