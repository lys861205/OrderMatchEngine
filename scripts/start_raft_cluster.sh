#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="${ROOT_DIR}/build/ordermatch_raft_node"
LOG_DIR="${ROOT_DIR}/logs"

NUM_NODES="${1:-3}"
BASE_RAFT_PORT="${2:-19101}"
BASE_WS_PORT="${3:-8081}"
BIND_IP="127.0.0.1"

if [[ ! -x "${BIN}" ]]; then
  echo "Binary not found at ${BIN}, building..."
  cmake -S "${ROOT_DIR}" -B "${ROOT_DIR}/build" -DCMAKE_BUILD_TYPE=Release
  cmake --build "${ROOT_DIR}/build" --target ordermatch_raft_node -j
fi

mkdir -p "${LOG_DIR}"

# Build peers list: 1@127.0.0.1:19101,2@127.0.0.1:19102,...
PEERS=""
for ((i = 1; i <= NUM_NODES; i++)); do
  raft_port=$((BASE_RAFT_PORT + i - 1))
  entry="${i}@${BIND_IP}:${raft_port}"
  if [[ -z "${PEERS}" ]]; then
    PEERS="${entry}"
  else
    PEERS="${PEERS},${entry}"
  fi
done

PIDS=()
CLEANED_UP=0

cleanup() {
  if [[ "${CLEANED_UP}" -eq 1 ]]; then
    return
  fi
  CLEANED_UP=1
  echo ""
  echo "Stopping all ${NUM_NODES} Raft nodes..."
  for pid in "${PIDS[@]:-}"; do
    if kill -0 "${pid}" 2>/dev/null; then
      kill -TERM "${pid}" 2>/dev/null || true
    fi
  done
  wait || true
  echo "All nodes stopped."
}

trap cleanup EXIT INT TERM

echo "Starting ${NUM_NODES}-node OrderMatch NuRaft cluster..."
echo "Peers: ${PEERS}"

for ((i = 1; i <= NUM_NODES; i++)); do
  raft_port=$((BASE_RAFT_PORT + i - 1))
  ws_port=$((BASE_WS_PORT + i - 1))
  log_file="${LOG_DIR}/raft_node_${i}.log"

  "${BIN}" \
    --id "${i}" \
    --raft-port "${raft_port}" \
    --ws-port "${ws_port}" \
    --bind "${BIND_IP}" \
    --peers "${PEERS}" > "${log_file}" 2>&1 &

  pid=$!
  PIDS+=("${pid}")
  echo "  Node ${i}: pid=${pid} | ws://${BIND_IP}:${ws_port} | raft=${BIND_IP}:${raft_port} | log=${log_file}"
done

# Wait up to 5s for all nodes to initialize and stabilize
for ((attempt = 0; attempt < 25; attempt++)); do
  ready=0
  for ((i = 1; i <= NUM_NODES; i++)); do
    if grep -q "Initialized!" "${LOG_DIR}/raft_node_${i}.log" 2>/dev/null; then
      ready=$((ready + 1))
    fi
  done
  if [[ "${ready}" -eq "${NUM_NODES}" ]]; then
    break
  fi
  sleep 0.2
done
sleep 0.5

echo ""
echo "=== Cluster Status ==="
for ((i = 1; i <= NUM_NODES; i++)); do
  log_file="${LOG_DIR}/raft_node_${i}.log"
  role_line="$(grep -E "Initialized!|Role=" "${log_file}" | tail -n 1 || true)"
  echo "  Node ${i}: ${role_line:-initializing...}"
done

echo ""
echo "Cluster is running. Press Ctrl+C to stop all nodes."
wait
