# AirScope Mumbai — Air-Quality Data Lakehouse, Forecasting & Streaming Analytics

**AirScope Mumbai** is a full-stack Big Data Analytics (BDA) platform for monitoring and analyzing Mumbai air quality. It combines a **date-partitioned Apache Parquet warehouse**, **DuckDB/Dask** analytical queries, an **OpenAQ v3 ingestion & resumable backfill pipeline**, a **simulated AR(1) real-time telemetry stream over Server-Sent Events (SSE)**, **scikit-learn Random Forest daily forecasting**, and a **React 18 + Plotly + Leaflet** dashboard.

---

## Architecture

```text
OpenAQ v3 API ──▶ scripts/*.py & POST /api/refresh ──▶ data/warehouse/measurements/ (Parquet, Snappy)
                                                               │
StreamEngine (AR(1) simulator, 2s) ──────────────────▶ data/warehouse/stream_measurements/ (isolated)
      │                                                        │
      ▼ (SSE: GET /api/stream)                                 ▼ (DuckDB SQL pushdown + Dask)
React 18 Dashboard (Vite / Nginx) ◀────────────────── Flask REST API + Waitress WSGI (wsgi.py)
```

### Key Components
- **Parquet Lakehouse & Query Engine ([bda_pipeline.py](bda_pipeline.py))**:
  - Stores genuine OpenAQ measurements in UTC date partitions (`data/warehouse/measurements/date=YYYY-MM-DD/measurements.parquet`, Snappy compression) with idempotent deduplication on `(sensor_id, datetime, source)`.
  - Pushes dataset statistics, quality metrics, daily trends, hotspots, and forecasting series directly into **DuckDB SQL** (`read_parquet`), while retaining **Dask** (`dd.read_parquet`) for full-history exports.
  - Keeps simulated stream micro-batches isolated in `data/warehouse/stream_measurements/` so historical analytics and caching stay unpolluted.
- **Simulated Real-Time Telemetry ([stream_pipeline.py](stream_pipeline.py))**:
  - `StreamEngine` simulates autocorrelated AR(1) mean-reverting sensor readings seeded from Mumbai station snapshots, broadcasts packets to connected browsers via **SSE** (`/api/stream`), and micro-batches them into the isolated stream Parquet folder.
- **Predictive & Risk Analytics ([advanced_analytics.py](advanced_analytics.py))**:
  - **Forecasting**: Aggregates daily averages, engineers lags (`1, 2, 3, 7, 14` days), 7/14-day rolling means, and calendar features, evaluates a `RandomForestRegressor` on a chronological holdout split (MAE, RMSE, MAPE), and forecasts up to 14 days recursively.
  - **Relative Risk Screening**: Ranks stations via a composite score (`65%` normalized mean concentration + `35%` threshold exceedance frequency) using the 75th-percentile default threshold.
  - *Note*: Concentration bands and risk scores are indicative analytics, **not** official AQI or medical advisories.
- **REST & SSE Backend ([api.py](api.py), [wsgi.py](wsgi.py))**:
  - Multi-threaded Waitress WSGI server with warehouse-signature-aware analytics caching (`_ANALYTICS_CACHE`) and CSV export endpoints.
- **Modular React Frontend ([frontend/src/](frontend/src/))**:
  - Seven routes: **Overview** (`/`), **Live geographic view** (`/live-map`), **Location comparison** (`/comparison`), **Latest readings** (`/readings`), **Historical lakehouse** (`/history`), **Air-quality forecasting** (`/forecast`), and **High-risk locations** (`/risk`), featuring interactive Leaflet/OpenStreetMap maps and Plotly visualizations.

---

## Setup & Running

### 1. Environment Configuration
Copy `.env.example` to `.env` and add your free [OpenAQ API v3 key](https://openaq.org/):
```powershell
copy .env.example .env
```

### 2. Local Run (Windows / Python + Node)
- **Prerequisites**: Python 3.10+ and Node.js 18+.
- **One-click**: Run `setup.bat`, then `start_all.bat`.
- **Manual**:
  ```powershell
  pip install -r requirements.txt
  python wsgi.py

  # In a second terminal:
  cd frontend
  npm install
  npm run dev
  ```
  Open `http://127.0.0.1:5173`.

### 3. Docker Compose
```powershell
docker compose up --build
```
- Frontend (Nginx + `/api` reverse proxy with SSE buffering disabled): `http://127.0.0.1:5173`
- Backend API (Waitress WSGI): `http://127.0.0.1:5000`

---

## Data Ingestion Scripts ([scripts/](scripts/))
- `python scripts/refresh_openaq_data.py` — Fetches Mumbai-region stations (25 km radius) and sensors into `data/stations.csv` & `data/sensor_inventory.csv`.
- `python scripts/collect_openaq_history.py` — Collects a batch of latest readings into the Parquet warehouse.
- `python scripts/backfill_openaq_history.py --start-date 2017-01-01 --end-date 2026-10-17 --max-sensors 100` — Backfills historical OpenAQ daily averages with retry/backoff and checkpointing (`data/backfill_progress.json`).

---

## Running Tests
Tests use isolated temporary directories and disable the background stream thread (`ENABLE_STREAM_ENGINE=false`), leaving your local `data/warehouse/` untouched:

```powershell
python -m unittest discover -s tests -v
# Or with pytest (install via pip install -r requirements-dev.txt):
pytest -v
```

---

## Project Structure
```text
├── api.py                     # Flask REST API, SSE feed & warehouse-signature cache
├── wsgi.py                    # Production Waitress WSGI entrypoint
├── bda_pipeline.py            # Parquet lakehouse ETL, deduplication & DuckDB/Dask queries
├── stream_pipeline.py         # AR(1) simulated telemetry engine & isolated micro-batcher
├── advanced_analytics.py      # Random Forest forecasting & relative risk scoring
├── scripts/                   # OpenAQ v3 inventory, snapshot & backfill scripts
├── tests/                     # Unit & API tests (unittest / pytest compatible)
├── frontend/                  # Modular React 18 + Vite + Plotly + Leaflet SPA
├── Dockerfile & docker-compose.yml
├── requirements.txt & requirements-dev.txt
└── start_all.bat / setup.bat
```
