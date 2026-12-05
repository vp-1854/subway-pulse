#!/usr/bin/env bash
set -euo pipefail

# Refreshes the batch layer so it does not go stale:
#   1. downloads a fresh GTFS static feed and rebuilds data/schedule/schedule_lookup.parquet
#   2. (optional) REFRESH_RIDERSHIP=1: re-runs download, cleaning and join for the data window
#   3. rebuilds the station baseline and writes it to parquet and Cassandra
#
# Run it by hand or from cron / launchd (see "Scheduling the batch refresh" in README.md).
# Runs never overlap: a second run exits at once while one is in progress.
#
# Overrides:
#   REFRESH_RIDERSHIP=1    -- also refresh ridership + weather (set SUBWAY_PULSE_WINDOW_END to the last
#                             day you want, and NOAA_TOKEN if you want weather re-downloaded)
#   SKIP_SCHEDULE=1        -- skip the GTFS static refresh
#   MIN_BUCKET_OBS=3       -- weather buckets with fewer observations use the all-weather average
#   PY=/path/to/python     -- Python to use (default: .venv, then python3)

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

PY="${PY:-}"
if [[ -z "$PY" ]]; then
  if [[ -x "$ROOT/.venv/bin/python" ]]; then
    PY="$ROOT/.venv/bin/python"
  else
    PY="python3"
  fi
fi

if [[ -n "${JAVA_HOME:-}" ]]; then
  export PATH="$JAVA_HOME/bin:$PATH"
fi
export PYSPARK_PACKAGES="${PYSPARK_PACKAGES:-org.mongodb.spark:mongo-spark-connector_2.12:10.4.1,com.datastax.spark:spark-cassandra-connector_2.12:3.5.1}"

REFRESH_RIDERSHIP="${REFRESH_RIDERSHIP:-0}"
SKIP_SCHEDULE="${SKIP_SCHEDULE:-0}"
MIN_BUCKET_OBS="${MIN_BUCKET_OBS:-3}"

LOG_DIR="$ROOT/logs/refresh_batch"
mkdir -p "$LOG_DIR"
LOG_FILE="$LOG_DIR/refresh_$(date -u +%Y%m%dT%H%M%SZ).log"
LOCK_DIR="$ROOT/logs/refresh_batch.lock"

log() {
  printf '[%s] %s\n' "$(date '+%Y-%m-%d %H:%M:%S')" "$*" | tee -a "$LOG_FILE"
}

if ! mkdir "$LOCK_DIR" 2>/dev/null; then
  echo "Another refresh is already running ($LOCK_DIR exists). Exiting." >&2
  exit 0
fi
trap 'rmdir "$LOCK_DIR" 2>/dev/null || true' EXIT

run() {
  log "running: $*"
  "$@" >>"$LOG_FILE" 2>&1
}

# Cassandra must be up before the baseline can be written.
if ! "$PY" - <<'PYEOF'
import socket, sys
try:
    socket.create_connection(("127.0.0.1", 9042), timeout=5).close()
except OSError:
    sys.exit(1)
PYEOF
then
  log "Cassandra is not reachable on 127.0.0.1:9042. Start it with: (cd infra && docker compose up -d)"
  exit 1
fi

if [[ "$SKIP_SCHEDULE" != "1" ]]; then
  run "$PY" -m scripts.build_schedule_lookup --download
fi

if [[ "$REFRESH_RIDERSHIP" == "1" ]]; then
  if [[ -n "${NOAA_TOKEN:-}" ]]; then
    run "$PY" -m processing.download_datasets
  else
    run "$PY" -m processing.download_datasets --skip-noaa
  fi
  run "$PY" -m processing.clean_ridership
  run "$PY" -m processing.clean_weather
  run "$PY" -m processing.join_ridership_weather
fi

if [[ ! -d "data/ridership_weather_baseline" ]]; then
  log "data/ridership_weather_baseline is missing. Run the batch pipeline once first (see README.md)."
  exit 1
fi

run "$PY" -m processing.build_baseline \
  --ridership-weather-input data/ridership_weather_baseline \
  --lookback-days 0 \
  --min-bucket-obs "$MIN_BUCKET_OBS" \
  --sink parquet,cassandra

log "batch refresh finished; log: $LOG_FILE"
