#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEMO_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
LOCAL_MONGO_DIR="${DEMO_DIR}/.local_mongo"
DATA_DIR="${LOCAL_MONGO_DIR}/data"
LOG_DIR="${LOCAL_MONGO_DIR}/logs"
LOG_FILE="${LOG_DIR}/mongod.log"
PID_FILE="${LOCAL_MONGO_DIR}/mongod.pid"
COMPOSE_FILE="${DEMO_DIR}/docker-compose.yml"
PORT="${MONGO_PORT:-27017}"

usage() {
  echo "Usage: $0 {start|stop|status}" >&2
  exit 1
}

docker_compose_available() {
  command -v docker >/dev/null 2>&1 \
    && docker info >/dev/null 2>&1 \
    && [[ -f "${COMPOSE_FILE}" ]]
}

is_primary_ready() {
  if ! command -v mongosh >/dev/null 2>&1; then
    return 1
  fi
  local res
  res="$(mongosh --quiet "mongodb://127.0.0.1:${PORT}/?directConnection=true" \
    --eval "Boolean(db.hello().isWritablePrimary)" 2>/dev/null || true)"
  [[ "${res}" == "true" ]]
}

wait_for_primary_native() {
  local attempts=0
  while (( attempts < 30 )); do
    if mongosh --quiet "mongodb://127.0.0.1:${PORT}/?directConnection=true" \
      --eval "db.adminCommand({ ping: 1 }).ok" >/dev/null 2>&1; then
      break
    fi
    sleep 1
    attempts=$((attempts + 1))
  done

  # Idempotently initialize rs0 if needed
  mongosh --quiet "mongodb://127.0.0.1:${PORT}/?directConnection=true" --eval '
    try {
      const st = rs.status();
      if (st.ok !== 1) {
        rs.initiate({_id: "rs0", members: [{_id: 0, host: "127.0.0.1:'"${PORT}"'"}]});
      }
    } catch (e) {
      rs.initiate({_id: "rs0", members: [{_id: 0, host: "127.0.0.1:'"${PORT}"'"}]});
    }
  ' >/dev/null 2>&1 || true

  attempts=0
  while (( attempts < 30 )); do
    if is_primary_ready; then
      return 0
    fi
    sleep 1
    attempts=$((attempts + 1))
  done

  echo "ERROR: MongoDB replica set rs0 did not become writable primary within 30s." >&2
  if [[ -f "${LOG_FILE}" ]]; then
    tail -n 30 "${LOG_FILE}" >&2 || true
  fi
  return 1
}

start_mongo() {
  if is_primary_ready; then
    echo "MongoDB rs0 is already running and writable primary on 127.0.0.1:${PORT}."
    return 0
  fi

  if docker_compose_available; then
    echo "Docker daemon detected — starting MongoDB 8.0 rs0 via Docker Compose..."
    docker compose -f "${COMPOSE_FILE}" up -d mongodb
    local attempts=0
    while (( attempts < 45 )); do
      if is_primary_ready; then
        echo "Docker MongoDB rs0 is ready on 127.0.0.1:${PORT}."
        return 0
      fi
      # Also allow container healthcheck / mongosh inside container to confirm
      local container_ok
      container_ok="$(docker compose -f "${COMPOSE_FILE}" exec -T mongodb mongosh --quiet \
        --eval "Boolean(db.hello().isWritablePrimary)" 2>/dev/null || true)"
      if [[ "${container_ok}" == "true" ]]; then
        echo "Docker MongoDB rs0 is ready on 127.0.0.1:${PORT}."
        return 0
      fi
      sleep 1
      attempts=$((attempts + 1))
    done
    echo "ERROR: Docker MongoDB rs0 failed to become ready within 45s." >&2
    return 1
  fi

  echo "Docker daemon unavailable (or compose missing) — falling back to native mongod --replSet rs0..."
  if ! command -v mongod >/dev/null 2>&1; then
    echo "ERROR: Neither Docker daemon nor native 'mongod' is available." >&2
    exit 1
  fi
  if ! command -v mongosh >/dev/null 2>&1; then
    echo "ERROR: 'mongosh' is required for replica set initialization." >&2
    exit 1
  fi

  mkdir -p "${DATA_DIR}" "${LOG_DIR}"

  # Clean stale pidfile if process no longer exists
  if [[ -f "${PID_FILE}" ]]; then
    local old_pid
    old_pid="$(cat "${PID_FILE}" 2>/dev/null || true)"
    if [[ -n "${old_pid}" ]] && kill -0 "${old_pid}" 2>/dev/null; then
      echo "Native mongod already running (PID ${old_pid}); verifying rs0 primary..."
      wait_for_primary_native
      echo "Native MongoDB rs0 is ready on 127.0.0.1:${PORT}."
      return 0
    else
      rm -f "${PID_FILE}"
    fi
  fi

  if command -v python3 >/dev/null 2>&1; then
    python3 -c '
import subprocess, sys
p = subprocess.Popen(
    sys.argv[1:],
    stdin=subprocess.DEVNULL,
    stdout=subprocess.DEVNULL,
    stderr=subprocess.DEVNULL,
    start_new_session=True,
    close_fds=True,
)
' mongod \
      --replSet rs0 \
      --port "${PORT}" \
      --bind_ip 127.0.0.1 \
      --dbpath "${DATA_DIR}" \
      --logpath "${LOG_FILE}" \
      --pidfilepath "${PID_FILE}"
  else
    nohup mongod \
      --replSet rs0 \
      --port "${PORT}" \
      --bind_ip 127.0.0.1 \
      --dbpath "${DATA_DIR}" \
      --logpath "${LOG_FILE}" \
      --pidfilepath "${PID_FILE}" \
      </dev/null >/dev/null 2>&1 &
  fi

  wait_for_primary_native
  echo "Native MongoDB rs0 started and writable primary on 127.0.0.1:${PORT} (data: ${DATA_DIR})."
}

stop_mongo() {
  local stopped=0
  if [[ -f "${PID_FILE}" ]]; then
    local pid
    pid="$(cat "${PID_FILE}" 2>/dev/null || true)"
    if [[ -n "${pid}" ]] && kill -0 "${pid}" 2>/dev/null; then
      echo "Stopping native mongod (PID ${pid})..."
      kill -TERM "${pid}"
      local attempts=0
      while kill -0 "${pid}" 2>/dev/null && (( attempts < 20 )); do
        sleep 0.5
        attempts=$((attempts + 1))
      done
      if kill -0 "${pid}" 2>/dev/null; then
        kill -KILL "${pid}" || true
      fi
      stopped=1
    fi
    rm -f "${PID_FILE}"
  fi

  if docker_compose_available; then
    if docker compose -f "${COMPOSE_FILE}" ps --status running --services 2>/dev/null | grep -q "^mongodb$"; then
      echo "Stopping Docker Compose mongodb service..."
      docker compose -f "${COMPOSE_FILE}" stop mongodb
      stopped=1
    fi
  fi

  if (( stopped == 0 )); then
    echo "No managed local MongoDB instance was running."
  else
    echo "Local MongoDB stopped."
  fi
}

status_mongo() {
  local mode="none"
  if [[ -f "${PID_FILE}" ]]; then
    local pid
    pid="$(cat "${PID_FILE}" 2>/dev/null || true)"
    if [[ -n "${pid}" ]] && kill -0 "${pid}" 2>/dev/null; then
      mode="native (PID ${pid})"
    fi
  fi
  if [[ "${mode}" == "none" ]] && docker_compose_available; then
    if docker compose -f "${COMPOSE_FILE}" ps --status running --services 2>/dev/null | grep -q "^mongodb$"; then
      mode="docker-compose"
    fi
  fi

  if is_primary_ready; then
    echo "STATUS: RUNNING (${mode}), isWritablePrimary=true on 127.0.0.1:${PORT}"
    return 0
  fi

  echo "STATUS: STOPPED or NOT PRIMARY (mode=${mode})"
  return 1
}

ACTION="${1:-}"
case "${ACTION}" in
  start)
    start_mongo
    ;;
  stop)
    stop_mongo
    ;;
  status)
    status_mongo
    ;;
  *)
    usage
    ;;
esac
