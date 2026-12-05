<p align="center">
  <img src="docs/assets/subway-pulse-logo.svg" alt="Subway Pulse logo" width="96">
</p>

<h1 align="center">Subway Pulse</h1>

<p align="center"><b>Real Time Subway Congestion Predictor</b></p>

Real-time MTA subway congestion pipeline and live dashboard.

Ingests live GTFS-Realtime feeds, computes per-station congestion scores using a Lambda architecture, and surfaces them on an interactive map.

## Stack

| Layer | Technology |
|---|---|
| Message bus | Apache Kafka |
| Batch + stream processing | PySpark |
| Speed-layer store | MongoDB |
| Batch-layer store | Cassandra |
| Serving | FastAPI |
| Dashboard | Streamlit + PyDeck |

---

## Prerequisites

- Docker Desktop
- Python 3.11 or newer (the pinned `cassandra-driver` 3.29.3 supports 3.12 and 3.13)
- Java 17+ for PySpark
- See `requirements.txt` / `requirements-lock.txt` for pinned dependencies

Install Python dependencies:
```bash
pip install -r requirements.txt
```

---

## Quick Start

**One-command local demo**
```bash
./scripts/run_end_to_end.sh
```

The script starts Docker infra, initializes Cassandra/MongoDB, optionally
loads the Cassandra batch baseline from `data/ridership_weather_baseline/`,
starts GTFS/weather ingestion, Spark consumers, speed layer, Lambda
merge, FastAPI, and Streamlit. Logs and PIDs are written under
`logs/e2e_<timestamp>/`. Stop with `Ctrl+C`; Docker containers are left
running for inspection.

Useful overrides:
```bash
LOAD_BASELINE=0 ./scripts/run_end_to_end.sh
CLEAN_PROCESSING_OUTPUTS=0 ./scripts/run_end_to_end.sh
STARTING_OFFSETS=earliest ./scripts/run_end_to_end.sh
START_DASHBOARD=0 ./scripts/run_end_to_end.sh
ENABLE_PROCESS_MONITOR=1 ./scripts/run_end_to_end.sh
TAIL_LOGS=1 ./scripts/run_end_to_end.sh
SPEED_LAYER_LATEST_FIRST=1 LAMBDA_LATEST_FIRST=1 ./scripts/run_end_to_end.sh
```

Use `SPEED_LAYER_LATEST_FIRST=1 LAMBDA_LATEST_FIRST=1` when retaining old
staging/Mongo history but wanting the live dashboard to prioritize newest file
backlog first.

**1. Start the infrastructure** (Kafka, Zookeeper, Mongo, Cassandra; Spark jobs run locally from the virtualenv)
```bash
cd infra
docker compose up -d
```
Topics are auto-created on first start by the `kafka-init` one-shot
container. Re-create manually with `./infra/create_topics.sh` if needed.

**2. Initialize MongoDB TTL index** (run once after first `docker compose up`)
```bash
python infra/init_mongo.py
```

**3. Verify connectivity**
```bash
python infra/verify_connections.py
```

**4. Start ingestion**
```bash
python -m ingestion.gtfs_producer    # live MTA → Kafka, every 15s
python -m ingestion.weather_poller   # NWS → Cassandra + Kafka, every 15min
python -m ingestion.gtfs_monitor     # one-line throughput report every 60s
```

**5. Start streaming consumers**
```bash
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
    -m processing.gtfs_vehicle_consumer
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
    -m processing.gtfs_trips_consumer
```

**6. Start the serving layer**
```bash
uvicorn serving.main:app --reload
```
API available at `http://localhost:8000` (the one command launcher `scripts/run_end_to_end.sh` uses port 8002 instead and points the dashboard at it; set `API_PORT` to change it). Check `http://localhost:8000/health` to confirm MongoDB and Cassandra are reachable.

**7. Run the dashboard**
```bash
streamlit run dashboard/app.py
```
Dashboard available at `http://localhost:8501`.

The top bar switches between three views and holds the search box, the line and status filters, a system health panel and a refresh button:

* **Overview**: summary tiles, the live network map and a ranking of the most congested stations
* **Stations**: the full sortable table of live scores
* **Station detail**: one station's current status, 24 hour score history and next hour ridership forecast

Stations without ridership history show as **No baseline** (grey) and have no score.

---

## Smoke Tests

**Full pipeline smoke test** (requires Kafka + Spark running):
```bash
python -m ingestion.inject_synthetic_delay --stop-id 127N --delay 600
```
Target end-to-end latency: marker turns yellow/red within 60 seconds.

**Dashboard color test** (no Kafka/Spark needed, just MongoDB + FastAPI):
```bash
# Inject a SEVERE doc directly into MongoDB speed_layer
python -m ingestion.inject_speed_layer --station-id 611 --level SEVERE
```
Times Sq-42 St marker (station_complex_id 611) turns red within 30 seconds (one Streamlit autorefresh cycle).

---

## Processing Jobs

The processing scripts are CLI-driven and default to local paths under `data/`.

```bash
python -m processing.download_datasets --skip-noaa
python -m processing.profile_data
python -m processing.build_bridge_table
python -m processing.clean_ridership
python -m processing.clean_weather
python -m processing.join_ridership_weather
python -m processing.build_baseline --sink parquet
```

Set `NOAA_TOKEN` before running `processing.download_datasets` without `--skip-noaa`. Use `--sink cassandra` or `--sink parquet,cassandra` for batch jobs after Spark has the Cassandra connector available.

The historical window is one year, 2025-11-01 to 2026-09-30 (set in `processing/config.py` as `DATA_WINDOW_START` / `DATA_WINDOW_END`, or via the `SUBWAY_PULSE_WINDOW_START` / `SUBWAY_PULSE_WINDOW_END` environment variables). The downloader fetches only the `Beginning 2025` ridership dataset inside that window, and NOAA weather for the same dates. Override with `--ridership-since`, `--ridership-until`, `--start-date` and `--end-date`. `processing.clean_ridership` also keeps only that window, and stores `date`, `hour_of_day` and `day_of_week` in NYC local time (`day_of_week` follows Spark: Sunday = 1). If you already downloaded older raw files, delete them or pass `--no-skip-existing` so the downloader does not reuse them.

Run local tests:
```bash
python -m unittest discover -v
```

---

## Configuration

All connection settings are read from environment variables:

| Variable | Default | Description |
|---|---|---|
| `MONGO_URI` | `mongodb://localhost:27017` | MongoDB connection string |
| `CASSANDRA_HOSTS` | `localhost` | Comma-separated Cassandra host list |
| `KAFKA_BOOTSTRAP` | `localhost:9092` | Kafka bootstrap servers |
| `NWS_STATION` | `KNYC` | NWS station for weather poller (Central Park ASOS) |
| `SUBWAY_PULSE_DATA_DIR` | `./data` | Local data dir for Parquet sinks |
| `SUBWAY_PULSE_CHECKPOINT_DIR` | `./checkpoints` | Spark Structured Streaming checkpoints |

---

## Project Structure

```
subway-pulse/
├── infra/           # Docker Compose, DB init scripts
├── ingestion/       # Kafka producers, GTFS + weather pollers
├── processing/      # PySpark batch and streaming jobs
├── serving/         # FastAPI app
├── dashboard/       # Streamlit app
├── data/            # Bridge table and local data files
└── docs/            # Analytics report
```

---

## Operations

| Task | Command |
|---|---|
| Inspect Kafka topics | `docker exec -it subway_kafka kafka-topics --bootstrap-server localhost:9092 --list` |
| Check consumer lag | `docker exec -it subway_kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --all-groups` |
| Tail DLQ | `docker exec -it subway_kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic gtfs-dlq --from-beginning --max-messages 10` |
| Spark UI | <http://localhost:4040> for the first running job, then 4041, 4042 and so on |
| Optional Spark cluster | `cd infra && docker compose --profile cluster up -d` (master UI on <http://localhost:8080>) |
| Refresh the batch layer | `bash scripts/refresh_batch.sh` (see below) |

### Scheduling the batch refresh

`scripts/refresh_batch.sh` refreshes the GTFS static schedule lookup and rebuilds the station baseline
into parquet and Cassandra. It takes a lock so two runs never overlap, writes a log to
`logs/refresh_batch/`, and needs the Docker stack (Cassandra) to be up. Add
`REFRESH_RIDERSHIP=1` to also re-download, clean and join ridership and weather first (set
`SUBWAY_PULSE_WINDOW_END` to the last day you want, and `NOAA_TOKEN` to refresh weather too).

Run it nightly with cron (`crontab -e`, adjust the path):

```cron
30 4 * * * cd /Users/you/Desktop/subway-pulse && bash scripts/refresh_batch.sh
```

macOS may ask to give `cron` access to the Desktop folder the first time; keep the repo outside
Desktop, Documents and Downloads if you want it fully unattended.

### Streaming tuning

Streaming jobs use 12 shuffle partitions (`SUBWAY_PULSE_STREAMING_SHUFFLE_PARTITIONS`) instead of
Spark's default of 200, so each 30 second micro-batch writes a handful of files and the Lambda merge
keeps up. `scripts/run_end_to_end.sh` clears the speed-layer checkpoints on start; if you start a
streaming job by hand after changing this value, delete its folder under `checkpoints/` first
because Spark refuses to resume stateful checkpoints with a different partition count.

Stations with no ridership history (for example the Staten Island Railway) are written with
`alert_level = "NO_BASELINE"` and no score, so they are never shown as normal. When the live weather
has no baseline for a slot, the clear weather baseline is used and `baseline_source` records that.

See [`docs/kafka_config.md`](docs/kafka_config.md) for partition layout, consumer
groups, and tuning. See [`docs/mta_feeds.md`](docs/mta_feeds.md) for the MTA
feed URL list.

---

## Data Sources

- **MTA GTFS-Realtime** — live vehicle positions and trip updates (public, no API key required)
- **MTA Hourly Ridership** — historical tap-in counts per station (NY Open Data)
- **MTA Stations Dataset** — station complex metadata and GTFS stop mappings (NY Open Data)
- **NOAA GHCND** — historical daily weather for baseline computation
- **NWS API** — real-time current weather (`api.weather.gov`, no API key required)
