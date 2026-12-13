import json
import math
import os
import queue
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import requests
from dotenv import load_dotenv
from flask import Flask, Response, jsonify, request
from flask_cors import CORS

from advanced_analytics import forecast_from_daily, high_risk_locations
from bda_pipeline import (
    duckdb_available_pollutants,
    duckdb_daily_series,
    duckdb_daily_trend,
    duckdb_dataset_summary,
    duckdb_history_rows,
    duckdb_hotspots,
    duckdb_pollutant_observations,
    get_dataset_stats,
    load_history,
    parquet_files,
    persist_observations,
    warehouse_fingerprint,
)
from stream_pipeline import stream_engine

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data"
BASE = "https://api.openaq.org/v3"
load_dotenv(ROOT / ".env")
API_KEY = os.getenv("OPENAQ_API_KEY", "").strip()

# Cache analytics per (warehouse_signature, query_key); only reset when the historical warehouse changes.
_CACHE_LOCK = threading.Lock()
_CACHE_SIGNATURE = None
_ANALYTICS_CACHE: dict = {}
_MAX_CACHE_ENTRIES = 64


def warehouse_signature():
    """Fingerprint of historical Parquet files (cached & isolated from simulated stream files)."""
    return warehouse_fingerprint()


def cached_analytics(key, calculate):
    global _CACHE_SIGNATURE
    signature = warehouse_signature()
    with _CACHE_LOCK:
        if signature != _CACHE_SIGNATURE:
            _ANALYTICS_CACHE.clear()
            _CACHE_SIGNATURE = signature
        if key in _ANALYTICS_CACHE:
            return _ANALYTICS_CACHE[key]

    value = calculate()
    with _CACHE_LOCK:
        if signature == _CACHE_SIGNATURE:
            if len(_ANALYTICS_CACHE) >= _MAX_CACHE_ENTRIES:
                _ANALYTICS_CACHE.pop(next(iter(_ANALYTICS_CACHE)))
            _ANALYTICS_CACHE[key] = value
    return value


def _cors_origins():
    raw = os.getenv("CORS_ORIGINS", "*").strip()
    if not raw or raw == "*":
        return "*"
    return [item.strip() for item in raw.split(",") if item.strip()]


app = Flask(__name__)
CORS(app, resources={r"/api/*": {"origins": _cors_origins()}})


def read_csv(name):
    path = DATA / name
    try:
        return pd.read_csv(path) if path.exists() else pd.DataFrame()
    except Exception:
        return pd.DataFrame()


def api_get(path, params=None):
    response = requests.get(BASE + path, headers={"X-API-Key": API_KEY}, params=params, timeout=25)
    response.raise_for_status()
    return response.json()


def json_safe(value):
    if value is None:
        return None
    if isinstance(value, dict):
        return {str(k): json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [json_safe(v) for v in value]
    if hasattr(value, "to_pydatetime"):
        value = value.to_pydatetime()
    if isinstance(value, (datetime, pd.Timestamp)):
        return None if pd.isna(value) else value.isoformat()
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    if hasattr(value, "item"):
        try:
            value = value.item()
        except Exception:
            pass
    if isinstance(value, float) and (value != value or value in (float("inf"), float("-inf"))):
        return None
    return value


def df_records(df):
    if df is None or df.empty:
        return []
    clean = df.copy()
    for c in clean.columns:
        if pd.api.types.is_datetime64_any_dtype(clean[c]):
            clean[c] = clean[c].astype(str)
    return json_safe(clean.to_dict(orient="records"))


def get_stations_inventory():
    inventory = read_csv("sensor_inventory.csv")
    stations = read_csv("stations.csv")
    if stations.empty and not inventory.empty:
        stations = inventory.drop_duplicates("station_id").copy()
        for col in ["latitude", "longitude", "locality"]:
            if col not in stations:
                stations[col] = None
    return stations, inventory


def load_live_snapshot():
    live = read_csv("latest_measurements.csv")
    if not live.empty:
        if "pollutant" not in live:
            live["pollutant"] = "unknown"
        live["pollutant"] = live["pollutant"].astype(str).str.lower()
        live["value"] = pd.to_numeric(live["value"], errors="coerce")
        live["datetime"] = pd.to_datetime(live["datetime"], errors="coerce", utc=True)
        for c in ("latitude", "longitude"):
            if c in live:
                live[c] = pd.to_numeric(live[c], errors="coerce")
    return live


def reading_assessment(pollutant_name, value, unit=""):
    """Indicative concentration band using configured breakpoints after unit normalization.

    This is NOT an official AQI calculation. The latest endpoint is a single reported
    sensor value, while official AQI requires pollutant-specific averaging and rules.
    """
    p = str(pollutant_name).lower().replace("_", "").replace(".", "")
    try:
        v = float(value)
    except (TypeError, ValueError):
        return (
            "Not assessed",
            "No numeric reading available",
            "#9eb2bd",
            "Check whether this sensor has a valid numeric value.",
        )
    if not math.isfinite(v) or v < 0:
        return (
            "Not assessed",
            f"Invalid reading: {value} {unit}".strip(),
            "#9eb2bd",
            "The reported value is not a valid non-negative concentration.",
        )

    u = str(unit or "").strip().lower()
    u = u.replace("μ", "u").replace("µ", "u").replace("³", "3").replace(" ", "")
    display_unit = unit or ""

    if p in ("pm25", "pm2.5", "pm2_5"):
        name = "PM2.5"
        if any(token in u for token in ("ug/m3", "ugm-3", "mcg/m3", "microgram")):
            v, display_unit = v, "µg/m³"
        elif "mg/m3" in u or "mgm-3" in u:
            v, display_unit = v * 1000, "µg/m³"
        else:
            return (
                "Not assessed",
                f"{name}: {float(value):g} {unit}".strip(),
                "#9eb2bd",
                "The sensor unit is not recognized for PM2.5; no category was assigned.",
            )
        bands = [(30, "Good", "#57e3c2"), (60, "Satisfactory", "#a8d96c"), (90, "Moderate", "#ffd166"), (120, "Poor", "#ff936e"), (250, "Very Poor", "#e84f72"), (float("inf"), "Severe", "#b34be3")]
    elif p in ("pm10", "pm10.0"):
        name = "PM10"
        if any(token in u for token in ("ug/m3", "ugm-3", "mcg/m3", "microgram")):
            v, display_unit = v, "µg/m³"
        elif "mg/m3" in u or "mgm-3" in u:
            v, display_unit = v * 1000, "µg/m³"
        else:
            return (
                "Not assessed",
                f"{name}: {float(value):g} {unit}".strip(),
                "#9eb2bd",
                "The sensor unit is not recognized for PM10; no category was assigned.",
            )
        bands = [(50, "Good", "#57e3c2"), (100, "Satisfactory", "#a8d96c"), (250, "Moderate", "#ffd166"), (350, "Poor", "#ff936e"), (430, "Very Poor", "#e84f72"), (float("inf"), "Severe", "#b34be3")]
    elif p in ("no2", "so2", "nh3", "o3", "ozone"):
        names = {
            "no2": ("NO₂", 46.0055),
            "so2": ("SO₂", 64.066),
            "nh3": ("NH₃", 17.031),
            "o3": ("O₃", 48.0),
            "ozone": ("O₃", 48.0),
        }
        name, molecular_weight = names[p]
        if any(token in u for token in ("ug/m3", "ugm-3", "mcg/m3", "microgram")):
            v, display_unit = v, "µg/m³"
        elif "mg/m3" in u or "mgm-3" in u:
            v, display_unit = v * 1000, "µg/m³"
        elif "ppb" in u or "partsperbillion" in u:
            v, display_unit = v * molecular_weight / 24.45, "µg/m³"
        elif "ppm" in u or "partspermillion" in u:
            v, display_unit = v * 1000 * molecular_weight / 24.45, "µg/m³"
        else:
            return (
                "Not assessed",
                f"{name}: {float(value):g} {unit}".strip(),
                "#9eb2bd",
                "The sensor unit is not recognized; no category was assigned to avoid a misleading result.",
            )
        if p == "no2":
            bands = [(40, "Good", "#57e3c2"), (80, "Satisfactory", "#a8d96c"), (180, "Moderate", "#ffd166"), (280, "Poor", "#ff936e"), (400, "Very Poor", "#e84f72"), (float("inf"), "Severe", "#b34be3")]
        elif p == "so2":
            bands = [(40, "Good", "#57e3c2"), (80, "Satisfactory", "#a8d96c"), (380, "Moderate", "#ffd166"), (800, "Poor", "#ff936e"), (1600, "Very Poor", "#e84f72"), (float("inf"), "Severe", "#b34be3")]
        elif p == "nh3":
            bands = [(200, "Good", "#57e3c2"), (400, "Satisfactory", "#a8d96c"), (800, "Moderate", "#ffd166"), (1200, "Poor", "#ff936e"), (1800, "Very Poor", "#e84f72"), (float("inf"), "Severe", "#b34be3")]
        else:
            bands = [(50, "Good", "#57e3c2"), (100, "Satisfactory", "#a8d96c"), (168, "Moderate", "#ffd166"), (208, "Poor", "#ff936e"), (748, "Very Poor", "#e84f72"), (float("inf"), "Severe", "#b34be3")]
    elif p in ("co", "carbonmonoxide"):
        name = "CO"
        if "mg/m3" in u or "mgm-3" in u:
            v, display_unit = v, "mg/m³"
        elif any(token in u for token in ("ug/m3", "ugm-3", "mcg/m3", "microgram")):
            v, display_unit = v / 1000.0, "mg/m³"
        elif "ppb" in u or "partsperbillion" in u:
            v, display_unit = v * 0.001145, "mg/m³"
        elif "ppm" in u or "partspermillion" in u:
            v, display_unit = v * 1.145, "mg/m³"
        else:
            return (
                "Not assessed",
                f"{name}: {float(value):g} {unit}".strip(),
                "#9eb2bd",
                "The sensor unit is not recognized for CO; no category was assigned.",
            )
        bands = [(1, "Good", "#57e3c2"), (2, "Satisfactory", "#a8d96c"), (10, "Moderate", "#ffd166"), (17, "Poor", "#ff936e"), (34, "Very Poor", "#e84f72"), (float("inf"), "Severe", "#b34be3")]
    else:
        return (
            "Not assessed",
            f"{str(pollutant_name).upper()} reading: {float(value):g} {unit}".strip(),
            "#9eb2bd",
            "This pollutant does not have a configured assessment band in this dashboard.",
        )

    category, color = "Severe", "#b34be3"
    for upper, label, hex_color in bands:
        if v <= upper:
            category, color = label, hex_color
            break
    advice = {
        "Good": "Concentration is in the lowest configured band. Continue normal outdoor activities.",
        "Satisfactory": "Generally acceptable; unusually sensitive people should pay attention to symptoms.",
        "Moderate": "Sensitive people may want to reduce prolonged or strenuous outdoor activity.",
        "Poor": "Consider reducing prolonged outdoor exertion, especially for children, older adults and people with heart or lung conditions.",
        "Very Poor": "Limit prolonged outdoor exertion; sensitive groups should avoid strenuous activity outdoors.",
        "Severe": "Avoid strenuous outdoor activity and follow local health advisories, especially if you are in a sensitive group.",
    }[category]
    return (
        category,
        f"{name}: {v:.2f} {display_unit}".strip(),
        color,
        advice + " This is an indicative single-reading band, not an official AQI.",
    )


def fetch_latest(stations, inventory, max_locations=44):
    """Fetch genuine latest readings from OpenAQ; no synthetic/replayed readings."""
    if not API_KEY:
        raise RuntimeError("OPENAQ_API_KEY is missing. Add it to the .env file.")
    if stations.empty:
        raise RuntimeError("No station inventory found. Run python scripts/refresh_openaq_data.py first.")
    sensor_lookup = {}
    if not inventory.empty:
        for _, row in inventory.iterrows():
            try:
                sensor_lookup[int(row["sensor_id"])] = row.to_dict()
            except (ValueError, TypeError, KeyError):
                pass
    records, errors = [], []
    valid = stations.dropna(subset=["station_id"]).drop_duplicates("station_id").head(int(max_locations))
    for _, station in valid.iterrows():
        location_id = int(station["station_id"])
        try:
            payload = api_get(f"/locations/{location_id}/latest", {"limit": 100, "page": 1})
            for item in payload.get("results", []):
                sensor_id = item.get("sensorsId")
                sensor = sensor_lookup.get(int(sensor_id), {}) if sensor_id is not None else {}
                dt = item.get("datetime") or {}
                coords = item.get("coordinates") or {}
                records.append({
                    "station_id": location_id,
                    "station_name": station.get("station_name", sensor.get("station_name", f"Location {location_id}")),
                    "locality": station.get("locality", ""),
                    "latitude": coords.get("latitude", station.get("latitude")),
                    "longitude": coords.get("longitude", station.get("longitude")),
                    "sensor_id": sensor_id,
                    "pollutant": str(sensor.get("pollutant", "unknown")).lower(),
                    "unit": sensor.get("unit", ""),
                    "value": item.get("value"),
                    "datetime": dt.get("local") or dt.get("utc"),
                    "fetched_at_utc": datetime.now(timezone.utc).isoformat(),
                })
        except requests.RequestException as exc:
            errors.append(f"{station.get('station_name', location_id)}: {exc}")
        time.sleep(0.06)
    result = pd.DataFrame(records)
    if not result.empty:
        result["value"] = pd.to_numeric(result["value"], errors="coerce")
        result["datetime"] = pd.to_datetime(result["datetime"], errors="coerce", utc=True)
        result["latitude"] = pd.to_numeric(result["latitude"], errors="coerce")
        result["longitude"] = pd.to_numeric(result["longitude"], errors="coerce")
        result = result.dropna(subset=["value", "datetime"])
        result.to_csv(DATA / "latest_measurements.csv", index=False)
    return result, errors


@app.get("/api/health")
def health():
    return jsonify({"ok": True, "api_key_configured": bool(API_KEY)})


def _bootstrap_warehouse_meta():
    summary = duckdb_dataset_summary(preview_limit=1)
    return {"pollutants": summary["pollutants"], "stats": summary["stats"]}


@app.get("/api/bootstrap")
def bootstrap():
    stations, inventory = get_stations_inventory()
    live = load_live_snapshot()
    available_pollutants = sorted(
        p for p in live.get("pollutant", pd.Series(dtype=str)).dropna().astype(str).str.lower().unique()
        if p not in ["unknown", "nan"]
    )
    if not available_pollutants:
        available_pollutants = sorted(
            p for p in inventory.get("pollutant", pd.Series(dtype=str)).dropna().astype(str).str.lower().unique()
            if p not in ["unknown", "nan"]
        )
    station_names = sorted(stations.get("station_name", pd.Series(dtype=str)).dropna().astype(str).unique())

    try:
        meta = cached_analytics(("bootstrap_meta",), _bootstrap_warehouse_meta)
        analytics_pollutants = meta["pollutants"]
        stats = meta["stats"]
    except Exception:
        analytics_pollutants = []
        stats = {}

    fetched_label = "Loaded saved snapshot"
    if not live.empty and "fetched_at_utc" in live:
        times = pd.to_datetime(live["fetched_at_utc"], errors="coerce", utc=True).dropna()
        if not times.empty:
            fetched_label = times.max().tz_convert(None).strftime("%d %b %Y, %I:%M:%S %p") + " (saved snapshot)"
    observed_label = "No measurement timestamp available"
    if not live.empty:
        times = pd.to_datetime(live["datetime"], errors="coerce", utc=True).dropna()
        if not times.empty:
            observed_label = times.max().strftime("%d %b %Y, %I:%M %p UTC")

    return jsonify({
        "api_key_configured": bool(API_KEY),
        "stations": df_records(stations),
        "station_names": station_names,
        "pollutants": available_pollutants or ["pm25"],
        "analytics_pollutants": analytics_pollutants or available_pollutants or ["pm25"],
        "live": df_records(live),
        "last_fetch": fetched_label,
        "latest_observation": observed_label,
        "api_status": "SAVED SNAPSHOT AVAILABLE" if not live.empty else "WAITING FOR FIRST FETCH",
        "data_stats": json_safe(stats),
    })


@app.get("/api/assessment")
def assessment():
    """Return an indicative single-reading concentration band (not an official AQI)."""
    pollutant = request.args.get("pollutant", "")
    value = request.args.get("value", "")
    unit = request.args.get("unit", "")
    category, reading_label, color, advice = reading_assessment(pollutant, value, unit)
    return jsonify({
        "category": category,
        "reading_label": reading_label,
        "color": color,
        "advice": advice,
        "is_official_aqi": False,
    })


@app.post("/api/refresh")
def refresh():
    payload = request.get_json(silent=True) or {}
    try:
        max_locations = int(payload.get("max_locations", 44))
    except (TypeError, ValueError):
        return jsonify({"error": "max_locations must be an integer."}), 400
    max_locations = max(1, min(max_locations, 80))
    stations, inventory = get_stations_inventory()
    try:
        live, errors = fetch_latest(stations, inventory, max_locations)
        if live.empty:
            return jsonify({"error": "OpenAQ returned no readings. Check internet/API key and try again.", "errors": errors}), 502
        ingest = persist_observations(live)
        return jsonify({
            "message": f"Fetched {len(live):,} latest sensor readings across {live.station_id.nunique()} locations.",
            "ingest": json_safe(ingest),
            "errors": errors,
            "last_fetch": datetime.now().strftime("%d %b %Y, %I:%M:%S %p"),
            "live": df_records(live),
            "data_stats": json_safe(get_dataset_stats()),
        })
    except Exception as exc:
        return jsonify({"error": str(exc)}), 500


@app.get("/api/analytics/summary")
def analytics_summary():
    try:
        def calculate():
            summary = duckdb_dataset_summary(preview_limit=100)
            files = parquet_files()
            source = "no Parquet files found"
            if files:
                source = "current project" if any(str(Path(f)).startswith(str(DATA)) for f in files) else "previous AirScope BDA project"
            return {
                "stats": json_safe(summary["stats"]),
                "quality": summary["quality"],
                "pollutants": summary["pollutants"],
                "warehouse_files_found": len(files),
                "warehouse_source": source,
                "history_preview": df_records(summary["history_preview"]),
            }

        return jsonify(cached_analytics(("summary",), calculate))
    except Exception as exc:
        return jsonify({"error": str(exc)}), 500


@app.get("/api/analytics/trend")
def analytics_trend():
    pollutant = request.args.get("pollutant", "pm25")
    try:
        return jsonify(
            cached_analytics(
                ("trend", pollutant.lower()),
                lambda: {"rows": df_records(duckdb_daily_trend(pollutant))},
            )
        )
    except Exception as exc:
        return jsonify({"error": str(exc)}), 500


@app.get("/api/analytics/hotspots")
def analytics_hotspots():
    pollutant = request.args.get("pollutant", "pm25")
    try:
        return jsonify(
            cached_analytics(
                ("hotspots", pollutant.lower()),
                lambda: {"rows": df_records(duckdb_hotspots(pollutant))},
            )
        )
    except Exception as exc:
        return jsonify({"error": str(exc)}), 500


@app.get("/api/analytics/history")
def analytics_history():
    pollutant = request.args.get("pollutant") or None
    try:
        limit = int(request.args.get("limit", 500))
        offset = int(request.args.get("offset", 0))
    except (TypeError, ValueError):
        return jsonify({"error": "limit and offset must be integers."}), 400
    try:
        rows = duckdb_history_rows(limit=limit, offset=offset, pollutant=pollutant)
        return jsonify({"rows": df_records(rows), "limit": limit, "offset": offset})
    except Exception as exc:
        return jsonify({"error": str(exc)}), 500


@app.get("/api/analytics/forecast")
def analytics_forecast():
    pollutant = request.args.get("pollutant", "pm25")
    try:
        horizon = int(request.args.get("horizon", 7))
    except (TypeError, ValueError):
        return jsonify({"error": "horizon must be an integer between 1 and 14."}), 400
    horizon = max(1, min(horizon, 14))
    try:
        def calculate():
            daily = duckdb_daily_series(pollutant)
            result = forecast_from_daily(daily, pollutant, horizon)
            return {
                "status": result["status"],
                "model_name": result["model_name"],
                "daily": df_records(result["daily"]),
                "forecast": df_records(result["forecast"]),
                "metrics": json_safe(result["metrics"]),
            }

        return jsonify(cached_analytics(("forecast", pollutant.lower(), horizon), calculate))
    except Exception as exc:
        app.logger.exception("Forecast calculation failed")
        return jsonify({"error": f"Forecast calculation failed: {type(exc).__name__}: {exc}"}), 500


def _compute_risk_payload(pollutant: str, min_obs: int, threshold_raw):
    observations = duckdb_pollutant_observations(pollutant)
    baseline = high_risk_locations(observations, pollutant, min_obs)
    if baseline.empty:
        return {
            "rows": [],
            "default_threshold": None,
            "threshold": None,
            "message": "Not enough observations per location for this pollutant.",
        }
    default_threshold = float(baseline["threshold"].iloc[0])
    used_threshold = float(threshold_raw) if threshold_raw not in (None, "") else default_threshold
    ranked = high_risk_locations(observations, pollutant, min_obs, used_threshold)
    return {"rows": df_records(ranked), "default_threshold": default_threshold, "threshold": used_threshold}


@app.get("/api/analytics/risk")
def analytics_risk():
    pollutant = request.args.get("pollutant", "pm25")
    threshold = request.args.get("threshold")
    try:
        min_obs = max(1, min(int(request.args.get("min_observations", 3)), 100))
        threshold_key = None if threshold in (None, "") else float(threshold)
    except (TypeError, ValueError):
        return jsonify({"error": "min_observations must be an integer and threshold must be numeric."}), 400
    try:
        return jsonify(
            cached_analytics(
                ("risk", pollutant.lower(), min_obs, threshold_key),
                lambda: _compute_risk_payload(pollutant, min_obs, threshold),
            )
        )
    except Exception as exc:
        app.logger.exception("High-risk calculation failed")
        return jsonify({"error": f"High-risk calculation failed: {type(exc).__name__}: {exc}"}), 500


@app.get("/api/download/history.csv")
def download_history():
    history = load_history()
    return Response(
        history.to_csv(index=False),
        mimetype="text/csv",
        headers={"Content-Disposition": "attachment; filename=airscope_historical_observations.csv"},
    )


@app.get("/api/download/latest.csv")
def download_latest():
    pollutant = request.args.get("pollutant", "")
    live = load_live_snapshot()
    if pollutant and not live.empty:
        live = live[live["pollutant"].astype(str).str.lower() == pollutant.lower()]
    return Response(
        live.to_csv(index=False),
        mimetype="text/csv",
        headers={"Content-Disposition": "attachment; filename=openaq_latest.csv"},
    )


@app.get("/api/download/risk.csv")
def download_risk():
    pollutant = request.args.get("pollutant", "pm25")
    threshold = request.args.get("threshold")
    try:
        min_obs = max(1, min(int(request.args.get("min_observations", 3)), 100))
        if threshold not in (None, ""):
            float(threshold)
    except (TypeError, ValueError):
        return jsonify({"error": "Invalid min_observations or threshold."}), 400
    observations = duckdb_pollutant_observations(pollutant)
    baseline = high_risk_locations(observations, pollutant, min_obs)
    if baseline.empty:
        return Response("", mimetype="text/csv")
    used_threshold = float(threshold) if threshold not in (None, "") else float(baseline["threshold"].iloc[0])
    rows = high_risk_locations(observations, pollutant, min_obs, used_threshold)
    return Response(
        rows.to_csv(index=False),
        mimetype="text/csv",
        headers={"Content-Disposition": f"attachment; filename=airscope_relative_risk_{pollutant}.csv"},
    )


@app.get("/api/stream")
def stream_feed():
    """Real-time Server-Sent Events (SSE) telemetry feed."""
    client_queue = stream_engine.subscribe()

    def event_stream():
        try:
            init_data = json.dumps({"type": "init", "status": stream_engine.get_status()})
            yield f"data: {init_data}\n\n"
            while True:
                try:
                    event = client_queue.get(timeout=12.0)
                    yield f"data: {json.dumps({'type': 'reading', 'data': event})}\n\n"
                except queue.Empty:
                    yield ": ping\n\n"
        except GeneratorExit:
            pass
        finally:
            stream_engine.unsubscribe(client_queue)

    return Response(
        event_stream(),
        mimetype="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
            "Connection": "keep-alive",
            "Access-Control-Allow-Origin": "*",
        },
    )


@app.get("/api/stream/status")
def stream_status():
    """Return real-time stream engine stats."""
    return jsonify(stream_engine.get_status())


@app.post("/api/stream/control")
def stream_control():
    """Toggle real-time streaming or adjust frequency."""
    payload = request.get_json(silent=True) or {}
    action = payload.get("action", "resume")
    if action in ("pause", "stop"):
        stream_engine.pause()
    elif action in ("resume", "start"):
        stream_engine.resume()
    if "interval" in payload:
        try:
            stream_engine.set_interval(float(payload["interval"]))
        except (TypeError, ValueError):
            return jsonify({"error": "interval must be numeric."}), 400
    return jsonify(stream_engine.get_status())


if __name__ == "__main__":
    host = os.getenv("HOST", "127.0.0.1")
    port = int(os.getenv("PORT", "5000"))
    app.run(host=host, port=port, debug=False, threaded=True)
