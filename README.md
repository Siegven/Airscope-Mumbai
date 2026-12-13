# AirScope Mumbai

**Air-Quality Data Lakehouse, Real-Time SSE Telemetry & Forecasting Platform for Mumbai**

![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)
![React](https://img.shields.io/badge/React-18-61DAFB?logo=react&logoColor=black)
![DuckDB](https://img.shields.io/badge/DuckDB-Parquet%20SQL-FFF000?logo=duckdb&logoColor=black)
![Dask](https://img.shields.io/badge/Dask-DataFrame-FDA061)
![scikit-learn](https://img.shields.io/badge/scikit--learn-Random%20Forest-F7931E?logo=scikit-learn&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)

**AirScope Mumbai** is an end-to-end Big Data Analytics (BDA) and full-stack monitoring platform built around multi-year **OpenAQ v3** air-quality observations for the Mumbai region. It combines a **date-partitioned Apache Parquet lakehouse**, **DuckDB SQL pushdown** with a **compacted read-cache**, a **simulated AR(1) real-time Server-Sent Events (SSE) telemetry pipeline**, **Random Forest daily forecasting**, and an interactive **React 18 + Leaflet + Plotly** dashboard.

> **Note:** Concentration bands and relative risk scores shown in the dashboard are exploratory/indicative analytics, **not** official AQI calculations or medical advisories.

---

## Highlights & Engineering Decisions

- **Partitioned Apache Parquet Lakehouse (`bda_pipeline.py`)**
  - Stores genuine OpenAQ v3 observations in UTC date partitions (`data/warehouse/measurements/date=YYYY-MM-DD/measurements.parquet`, Snappy compression).
  - Enforces idempotent deduplication on `(sensor_id, datetime, source)`, keeping the newest `fetched_at_utc`.
  - Audited local warehouse covers **61,002 historical observations** across **2,165 Parquet partitions** (`2017-01-01` to `2026-10-25`), **44 Mumbai-region stations**, **552 sensors**, and **12 canonical pollutants** with `0` duplicate keys and `0` missing coordinates.
- **DuckDB SQL Pushdown & Compacted Read-Cache**
  - Pushes warehouse statistics, data-quality audits, daily trend aggregations, station hotspots, and forecasting/risk slices directly into **DuckDB SQL** (`read_parquet`), while retaining **Dask** (`dd.read_parquet`) for full-history CSV exports.
  - Compacts multi-partition warehouses (>20 files) into a fast local temporary Snappy Parquet cache invalidated automatically on new writes—reducing Docker bind-mount analytics query times from ~20s to **40–100 ms**.
- **Isolated Simulated Real-Time Streaming (`stream_pipeline.py`)**
  - `StreamEngine` emits autocorrelated **AR(1)** mean-reverting sensor readings (`prev * 0.88 + mean * 0.12 + Gaussian noise`) seeded from Mumbai station snapshots and pushes them over **SSE** (`GET /api/stream`) with per-client backpressure queues (`maxsize=120`, oldest-drop) and 12s keepalive pings.
  - Micro-batches streamed packets every 15 events or >25s into an **isolated Parquet directory** (`data/warehouse/stream_measurements/`) so simulated telemetry never pollutes real OpenAQ historical analytics or invalidates the analytics cache.
- **Time-Series ML & Relative Risk Screening (`advanced_analytics.py`)**
  - **Forecasting**: Engineers 1/2/3/7/14-day lags, 7/14-day rolling means, and calendar features (`day_of_week`, `day_of_year`), evaluates `RandomForestRegressor` (`250` trees, `max_depth=8`) on a **chronological holdout split** (MAE, RMSE, MAPE), and generates recursive 3–14 day forecasts.
  - **Relative Risk Screening**: Ranks stations via `0.65 * normalized_avg + 0.35 * exceedance_pct` against a configurable threshold (defaulting to the 75th percentile of station averages).
- **Resilient OpenAQ v3 Backfill (`scripts/backfill_openaq_history.py`)**
  - Fetches historical daily averages from `/v3/sensors/{id}/days` with exponential backoff on HTTP `429`/`5xx`, batched Parquet commits every 10 sensors, and resumable JSON checkpointing (`data/backfill_progress.json`).

---

## System Architecture

```text
OpenAQ v3 API ──▶ scripts/*.py & POST /api/refresh ──▶ data/warehouse/measurements/ (Parquet, Snappy)
                                                               │
StreamEngine (AR(1) simulator, 2s) ──────────────────▶ data/warehouse/stream_measurements/ (isolated)
      │                                                        │
      ▼ (SSE: GET /api/stream)                                 ▼ (DuckDB SQL + compacted /tmp cache + Dask)
React 18 SPA (Vite / Nginx :5173) ◀────────────────── Flask REST API + Waitress WSGI (wsgi.py :5000)
```

---

## Dashboard Pages

| Route | Page | What It Shows |
| :--- | :--- | :--- |
| `/` | **Overview** | Live KPI cards, interactive OpenStreetMap station snapshot (click any marker to focus), single-station indicative concentration band, and SSE stream banner |
| `/live-map` | **Live geographic view** | Full-height OpenStreetMap view with live telemetry ticker and highlighted marker ring for the newest streamed sensor packet |
| `/comparison` | **Location comparison** | Top-25 stations bar chart, station summary table, and filtered CSV export |
| `/readings` | **Latest readings** | Searchable raw snapshot table with animated row flash updates (`row-flash`) and CSV export |
| `/history` | **Historical lakehouse** | Multi-year DuckDB daily mean/peak chart, top-20 station hotspots, Parquet partition size & data-quality audit, and full CSV export |
| `/forecast` | **Air-quality forecasting** | Random Forest daily forecasts (3/5/7/14 days) with chronological holdout MAE, RMSE, and forecast table |
| `/risk` | **High-risk locations** | Interactive Leaflet risk map with popups, configurable `min_observations` & screening threshold, ranked table, and CSV export |

---

## Tech Stack

| Layer | Technologies |
| :--- | :--- |
| **Storage & Big Data** | Apache Parquet (Snappy), DuckDB, Dask DataFrame, PyArrow, Pandas |
| **ML & Analytics** | scikit-learn (`RandomForestRegressor`), NumPy |
| **Backend & Streaming** | Python 3.10+, Flask, Flask-CORS, Waitress WSGI, Server-Sent Events (SSE) |
| **Frontend & Mapping** | React 18, Vite, React Router 6, Plotly.js, Leaflet / React-Leaflet, Axios, Lucide |
| **Containerization & Tests** | Docker, Docker Compose, Nginx reverse proxy, `unittest` / `pytest` |

---

## Quick Start

### 1. Environment Configuration
Copy `.env.example` to `.env` and add your free [OpenAQ API v3 key](https://openaq.org/):
```powershell
copy .env.example .env
```

### 2. Run with Docker Compose (Recommended)
```powershell
docker compose up --build
```
- Open **http://127.0.0.1:5173/** (Nginx serves the React SPA and proxies `/api` & `/api/stream` to Waitress with SSE buffering disabled).
- Stop with `docker compose down`.

### 3. Run Locally on Windows
- **One-click:** Run `setup.bat`, then `start_all.bat`.
- **Manual:**
  ```powershell
  pip install -r requirements.txt
  python wsgi.py

  # In a second terminal:
  cd frontend
  npm install
  npm run dev
  ```
  Open **http://127.0.0.1:5173/**.

---

## API Reference

| Method & Endpoint | Purpose |
| :--- | :--- |
| `GET /api/health` | Health check and OpenAQ API key status |
| `GET /api/bootstrap` | Station metadata, pollutants, saved live snapshot, and warehouse stats |
| `GET /api/assessment` | Unit normalization (`µg/m³`, `mg/m³`, `ppb`, `ppm`) and indicative concentration band |
| `POST /api/refresh` | Fetch live readings from OpenAQ v3 `/locations/{id}/latest` and persist to Parquet |
| `GET /api/analytics/summary` | DuckDB warehouse stats, quality checks (`duplicate_keys`, nulls), and preview rows |
| `GET /api/analytics/trend` | Daily mean and peak series via DuckDB SQL (`?pollutant=pm25`) |
| `GET /api/analytics/hotspots` | Top 20 stations by historical mean via DuckDB SQL (`?pollutant=pm25`) |
| `GET /api/analytics/history` | Paginated historical rows (`?limit=500&offset=0&pollutant=...`) |
| `GET /api/analytics/forecast` | Random Forest daily forecast & holdout metrics (`?pollutant=pm25&horizon=7`) |
| `GET /api/analytics/risk` | Relative station risk ranking (`?pollutant=pm25&min_observations=3&threshold=...`) |
| `GET /api/download/{history,latest,risk}.csv` | CSV exports for historical warehouse, live snapshot, and risk rankings |
| `GET /api/stream` | Continuous Server-Sent Events (SSE) simulated telemetry stream |
| `GET /api/stream/status` & `POST /api/stream/control` | Inspect or pause/resume/adjust interval (`0.5s–30s`) for `StreamEngine` |

---

## Data Ingestion Scripts (`scripts/`)
- `python scripts/refresh_openaq_data.py` — Queries OpenAQ v3 `/locations` within 25 km of central Mumbai (`19.0760, 72.8777`) and populates `data/stations.csv` & `data/sensor_inventory.csv`.
- `python scripts/collect_openaq_history.py` — Polls `/locations/{id}/latest` for up to 60 locations and appends deduplicated observations to Parquet.
- `python scripts/backfill_openaq_history.py --start-date 2017-01-01 --end-date 2026-10-17 --max-sensors 100` — Backfills historical OpenAQ daily averages with retry/backoff and resumable checkpointing.

---

## Automated Tests

Tests run against isolated temporary directories with `ENABLE_STREAM_ENGINE=false`, leaving local `data/warehouse/` untouched:

```powershell
python -m unittest discover -s tests -v
# Or with pytest (pip install -r requirements-dev.txt):
pytest -v
```

---

## Project Structure

```text
├── api.py                     # Flask REST API, SSE stream & warehouse-signature cache
├── wsgi.py                    # Production Waitress WSGI entrypoint with cache warmup
├── bda_pipeline.py            # Parquet lakehouse ETL, deduplication & DuckDB/Dask queries
├── stream_pipeline.py         # AR(1) simulated telemetry engine & isolated micro-batcher
├── advanced_analytics.py      # Random Forest forecasting & relative risk scoring
├── scripts/                   # OpenAQ v3 inventory, snapshot & backfill scripts
├── tests/                     # Unit & API tests (unittest / pytest compatible)
├── frontend/                  # Modular React 18 + Vite + Plotly + Leaflet SPA + Nginx config
├── Dockerfile & docker-compose.yml
├── requirements.txt & requirements-dev.txt
└── setup.bat / start_all.bat / start_backend.bat / start_frontend.bat
```
