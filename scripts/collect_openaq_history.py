"""Collect one batch of latest OpenAQ observations and append to the Parquet history.
Run repeatedly (manually or with Windows Task Scheduler) to grow real history.
"""
import os, sys, time
from datetime import datetime, timezone
import requests
import pandas as pd
from dotenv import load_dotenv

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from bda_pipeline import persist_observations, get_dataset_stats
DATA = os.path.join(ROOT, "data")
BASE = "https://api.openaq.org/v3"
load_dotenv(os.path.join(ROOT, ".env"))
API_KEY = os.getenv("OPENAQ_API_KEY", "").strip()
if not API_KEY:
    raise SystemExit("OPENAQ_API_KEY missing. Add it to .env in this project folder.")

stations_path = os.path.join(DATA, "stations.csv")
inventory_path = os.path.join(DATA, "sensor_inventory.csv")
if not os.path.exists(stations_path) or not os.path.exists(inventory_path):
    raise SystemExit("Station inventory missing. Run python scripts/refresh_openaq_data.py first.")
stations = pd.read_csv(stations_path)
inventory = pd.read_csv(inventory_path)
if "station_id" not in stations or stations.empty:
    raise SystemExit("stations.csv is empty or does not contain station_id.")
lookup = {}
for _, row in inventory.iterrows():
    try: lookup[int(row["sensor_id"])] = row.to_dict()
    except (ValueError, TypeError, KeyError): pass
headers = {"X-API-Key": API_KEY}
records, errors = [], []
limit = int(os.getenv("OPENAQ_MAX_LOCATIONS_PER_BATCH", "60"))
valid = stations.dropna(subset=["station_id"]).drop_duplicates("station_id").head(limit)
print(f"Fetching latest real observations for {len(valid)} OpenAQ locations...")
for i, (_, station) in enumerate(valid.iterrows(), 1):
    location_id = int(station["station_id"])
    try:
        r = requests.get(f"{BASE}/locations/{location_id}/latest", headers=headers, params={"limit":100,"page":1}, timeout=25)
        r.raise_for_status()
        fetched_at = datetime.now(timezone.utc).isoformat()
        for item in r.json().get("results", []):
            sensor_id = item.get("sensorsId")
            sensor = lookup.get(int(sensor_id), {}) if sensor_id is not None else {}
            dt = item.get("datetime") or {}; coords = item.get("coordinates") or {}
            records.append({
                "station_id": location_id,
                "station_name": station.get("station_name", f"Location {location_id}"),
                "locality": station.get("locality", ""),
                "latitude": coords.get("latitude", station.get("latitude")),
                "longitude": coords.get("longitude", station.get("longitude")),
                "sensor_id": sensor_id,
                "pollutant": str(sensor.get("pollutant", "unknown")).lower(),
                "unit": sensor.get("unit", ""),
                "value": item.get("value"),
                "datetime": dt.get("local") or dt.get("utc"),
                "fetched_at_utc": fetched_at,
            })
    except requests.RequestException as exc:
        errors.append(f"{station.get('station_name', location_id)}: {exc}")
    if i % 10 == 0: print(f"  Checked {i}/{len(valid)} locations; observations collected: {len(records):,}")
    time.sleep(0.06)
result = pd.DataFrame(records)
if result.empty:
    print("No measurements returned. Check API key, connectivity, and inventory.")
else:
    result["value"] = pd.to_numeric(result["value"], errors="coerce")
    result["datetime"] = pd.to_datetime(result["datetime"], errors="coerce", utc=True)
    result["latitude"] = pd.to_numeric(result["latitude"], errors="coerce")
    result["longitude"] = pd.to_numeric(result["longitude"], errors="coerce")
    result = result.dropna(subset=["value", "datetime"])
    outcome = persist_observations(result)
    print("\nBatch complete")
    print(f"Valid rows fetched:       {outcome['incoming_valid']:,}")
    print(f"New unique observations:  {outcome['new_records']:,}")
    print(f"Repeated rows removed:    {outcome['duplicates_removed']:,}")
    print(f"Total stored observations:{outcome['total_records']:>8,}")
    print(f"Parquet warehouse:        {os.path.join(DATA, 'warehouse', 'measurements')}")
if errors:
    print(f"\nLocation errors ({len(errors)}):")
    for error in errors[:15]: print(" -", error)
