"""Backfill genuine historical daily averages from OpenAQ into the Parquet warehouse.

Examples (PowerShell, from the project folder):
  python scripts/backfill_openaq_history.py --start-date 2017-01-01 --end-date 2026-10-17 --max-sensors 100
  python scripts/backfill_openaq_history.py --start-date 2017-01-01 --end-date 2026-10-17 --max-sensors 0

The script requests OpenAQ's pre-aggregated daily averages (`/v3/sensors/{id}/days`).
It never fabricates measurements. Results are checkpointed and deduplicated in the
warehouse; repeated runs can safely resume after interruption.
"""
from __future__ import annotations
import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone, date
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import pandas as pd
import requests
from dotenv import load_dotenv
from bda_pipeline import persist_observations, get_dataset_stats

DATA = ROOT / "data"
BASE = "https://api.openaq.org/v3"
PROGRESS_PATH = DATA / "backfill_progress.json"
load_dotenv(ROOT / ".env")
API_KEY = os.getenv("OPENAQ_API_KEY", "").strip()


def parse_args():
    parser = argparse.ArgumentParser(description="Backfill actual OpenAQ historical daily-average observations.")
    parser.add_argument("--start-date", default="2017-01-01", help="First date YYYY-MM-DD (default: 2017-01-01)")
    parser.add_argument("--end-date", default=date.today().isoformat(), help="Last date YYYY-MM-DD (default: today)")
    parser.add_argument("--max-sensors", type=int, default=100, help="Maximum sensors per run; use 0 for all remaining sensors (default: 100)")
    parser.add_argument("--limit", type=int, default=1000, help="Results per API page, maximum 1000 (default: 1000)")
    parser.add_argument("--delay", type=float, default=0.12, help="Pause between API requests in seconds")
    parser.add_argument("--restart", action="store_true", help="Ignore the saved progress checkpoint and start sensor iteration again")
    return parser.parse_args()


def get_json(session, url, params):
    for attempt in range(5):
        response = session.get(url, params=params, timeout=45)
        if response.status_code == 429 or response.status_code >= 500:
            wait = min(2 ** attempt, 30)
            print(f"  API returned {response.status_code}; retrying in {wait}s")
            time.sleep(wait)
            continue
        response.raise_for_status()
        return response.json()
    response.raise_for_status()


def timestamp_from_item(item):
    period = item.get("period") or {}
    dt_from = period.get("datetimeFrom") or {}
    coverage = item.get("coverage") or {}
    cov_from = coverage.get("datetimeFrom") or {}
    return (dt_from.get("utc") or dt_from.get("local") or cov_from.get("utc") or cov_from.get("local")
            or item.get("datetime") or item.get("date"))


def load_progress(start_date: str, end_date: str):
    if not PROGRESS_PATH.exists():
        return set()
    try:
        payload = json.loads(PROGRESS_PATH.read_text(encoding="utf-8"))
        # A checkpoint is reusable only for the same date window.
        if payload.get("start_date") != start_date or payload.get("end_date") != end_date:
            print("Checkpoint date range differs; starting a new pass (existing data remains deduplicated).")
            return set()
        return set(str(x) for x in payload.get("completed_sensor_ids", []))
    except Exception:
        return set()


def save_progress(completed, start_date, end_date):
    DATA.mkdir(parents=True, exist_ok=True)
    payload = {
        "start_date": start_date,
        "end_date": end_date,
        "completed_sensor_ids": sorted(completed, key=lambda x: int(x)),
        "updated_at_utc": datetime.now(timezone.utc).isoformat(),
    }
    PROGRESS_PATH.write_text(json.dumps(payload, indent=2), encoding="utf-8")


def main():
    args = parse_args()
    if not API_KEY:
        raise SystemExit("OPENAQ_API_KEY missing. Put it in the project's .env file.")
    if args.limit < 1 or args.limit > 1000:
        raise SystemExit("--limit must be between 1 and 1000.")
    try:
        start = date.fromisoformat(args.start_date)
        end = date.fromisoformat(args.end_date)
    except ValueError:
        raise SystemExit("Dates must use YYYY-MM-DD format.")
    if end < start:
        raise SystemExit("--end-date must be on or after --start-date.")

    inventory_path = DATA / "sensor_inventory.csv"
    if not inventory_path.exists():
        raise SystemExit("data/sensor_inventory.csv missing. Run python scripts/refresh_openaq_data.py first.")
    inventory = pd.read_csv(inventory_path)
    required = {"sensor_id", "station_id", "station_name", "pollutant", "unit"}
    if not required.issubset(inventory.columns):
        raise SystemExit(f"sensor_inventory.csv needs columns: {', '.join(sorted(required))}")
    inventory = inventory.dropna(subset=["sensor_id", "station_id"]).drop_duplicates("sensor_id")
    inventory["sensor_id"] = inventory["sensor_id"].astype("int64")

    # Add station coordinates when a stations inventory is available.
    stations_path = DATA / "stations.csv"
    if stations_path.exists():
        stations = pd.read_csv(stations_path)
        coord_cols = [c for c in ["station_id", "locality", "latitude", "longitude"] if c in stations.columns]
        if "station_id" in coord_cols:
            inventory = inventory.merge(stations[coord_cols].drop_duplicates("station_id"), on="station_id", how="left", suffixes=("", "_station"))

    completed = set() if args.restart else load_progress(start.isoformat(), end.isoformat())
    sensor_rows = inventory[~inventory["sensor_id"].astype(str).isin(completed)].copy()
    if args.max_sensors > 0:
        sensor_rows = sensor_rows.head(args.max_sensors)
    print(f"Historical backfill: {start} through {end}")
    print(f"Sensors in inventory: {len(inventory):,}; already checkpointed: {len(completed):,}; this run: {len(sensor_rows):,}")
    print("Source: OpenAQ v3 /sensors/{sensor_id}/days (actual daily averages, not synthetic data).")
    if sensor_rows.empty:
        print("No remaining sensors in this batch. Use --restart to re-check all sensors, or refresh sensor inventory.")
        return

    session = requests.Session()
    session.headers.update({"X-API-Key": API_KEY, "User-Agent": "AirScopeMumbai/1.0 historical-backfill"})
    batch_records = []
    batch_completed = []
    total_fetched = 0
    errors = []
    total = len(sensor_rows)

    for index, (_, sensor) in enumerate(sensor_rows.iterrows(), start=1):
        sid = int(sensor["sensor_id"])
        location_id = int(sensor["station_id"])
        url = f"{BASE}/sensors/{sid}/days"
        page = 1
        sensor_records = []
        try:
            while True:
                payload = get_json(session, url, {
                    "date_from": start.isoformat(), "date_to": end.isoformat(),
                    "limit": args.limit, "page": page,
                })
                items = payload.get("results", []) or []
                for item in items:
                    dt = timestamp_from_item(item)
                    value = item.get("value")
                    if value is None and isinstance(item.get("summary"), dict):
                        value = item["summary"].get("avg")
                    if dt is None or value is None:
                        continue
                    coords = item.get("coordinates") or {}
                    sensor_records.append({
                        "station_id": location_id,
                        "station_name": str(sensor.get("station_name") or f"Location {location_id}"),
                        "locality": str(sensor.get("locality") or ""),
                        "latitude": coords.get("latitude", sensor.get("latitude")),
                        "longitude": coords.get("longitude", sensor.get("longitude")),
                        "sensor_id": sid,
                        "pollutant": str(sensor.get("pollutant") or "unknown").lower(),
                        "unit": str(sensor.get("unit") or (item.get("parameter") or {}).get("units") or ""),
                        "value": value,
                        "datetime": dt,
                        "fetched_at_utc": datetime.now(timezone.utc).isoformat(),
                        "source": "OpenAQ API v3 days (daily average)",
                    })
                meta = payload.get("meta") or {}
                found = meta.get("found")
                if not items or len(items) < args.limit:
                    break
                if isinstance(found, int) and page * args.limit >= found:
                    break
                page += 1
                time.sleep(args.delay)
            batch_records.extend(sensor_records)
            batch_completed.append(str(sid))
            total_fetched += len(sensor_records)
            print(f"[{index:>4}/{total}] sensor {sid} ({sensor.get('pollutant', 'unknown')}): {len(sensor_records):,} daily records")
        except (requests.RequestException, ValueError, KeyError) as exc:
            errors.append(f"sensor {sid}: {exc}")
            print(f"[{index:>4}/{total}] sensor {sid}: ERROR {exc}")
        time.sleep(args.delay)

        # Commit in batches of 10 sensors; checkpoint only after successful persistence.
        if len(batch_completed) >= 10 or index == total:
            if batch_records:
                frame = pd.DataFrame(batch_records)
                frame["value"] = pd.to_numeric(frame["value"], errors="coerce")
                frame["datetime"] = pd.to_datetime(frame["datetime"], errors="coerce", utc=True)
                frame["latitude"] = pd.to_numeric(frame["latitude"], errors="coerce")
                frame["longitude"] = pd.to_numeric(frame["longitude"], errors="coerce")
                frame = frame.dropna(subset=["value", "datetime"])
                result = persist_observations(frame)
                print(f"  Saved batch: {result['new_records']:,} new unique rows; {result['duplicates_removed']:,} duplicates removed; warehouse total {result['total_records']:,}")
            completed.update(batch_completed)
            save_progress(completed, start.isoformat(), end.isoformat())
            batch_records, batch_completed = [], []

    stats = get_dataset_stats()
    print("\nBackfill finished for this run")
    print(f"Daily records fetched: {total_fetched:,}")
    print(f"Warehouse records now: {stats.get('records', 0):,}")
    print(f"Unique stations:       {stats.get('stations', 0):,}")
    print(f"Unique sensors:        {stats.get('sensors', 0):,}")
    print(f"Parquet size:          {stats.get('bytes', 0)/1024/1024:.2f} MB")
    print(f"Progress checkpoint:   {PROGRESS_PATH}")
    if errors:
        print(f"\nFailed sensors ({len(errors)}); they were not checkpointed and can be retried on the next run:")
        for error in errors[:25]:
            print(" -", error)
    print("\nRefresh the dashboard to see the new history. To continue with more sensors, rerun this command.")

if __name__ == "__main__":
    main()
