"""Download Mumbai-region OpenAQ station and sensor metadata (not historical readings)."""
import os, sys, time, requests, pandas as pd
from dotenv import load_dotenv
ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
load_dotenv(os.path.join(ROOT, ".env"))
KEY = os.getenv("OPENAQ_API_KEY", "").strip()
if not KEY:
    raise SystemExit("OPENAQ_API_KEY missing. Add it to .env in this project folder.")
BASE = "https://api.openaq.org/v3"
HEADERS = {"X-API-Key": KEY}
OUT = os.path.join(ROOT, "data")
os.makedirs(OUT, exist_ok=True)

def get(path, params=None):
    r = requests.get(BASE + path, headers=HEADERS, params=params, timeout=30)
    r.raise_for_status()
    return r.json()

print("Fetching station inventory within 25 km of central Mumbai...")
locations = get("/locations", {"coordinates": "19.0760,72.8777", "radius": 25000, "iso": "IN", "limit": 1000, "page": 1}).get("results", [])
stations, sensors = [], []
for i, loc in enumerate(locations, 1):
    coords = loc.get("coordinates") or {}
    lid = loc.get("id")
    name = loc.get("name") or f"OpenAQ location {lid}"
    base_row = {"station_id": lid, "station_name": name, "locality": loc.get("locality") or "", "latitude": coords.get("latitude"), "longitude": coords.get("longitude")}
    stations.append(base_row)
    try:
        for sensor in get(f"/locations/{lid}/sensors", {"limit": 100, "page": 1}).get("results", []):
            p = sensor.get("parameter") or {}
            pollutant = str(p.get("name") or "unknown").lower()
            sensors.append({**base_row, "sensor_id": sensor.get("id"), "pollutant": pollutant, "unit": p.get("units") or ""})
    except requests.RequestException as exc:
        print(f"Sensor inventory skipped for {name}: {exc}")
    if i % 10 == 0: print(f"Checked {i}/{len(locations)} locations")
    time.sleep(0.05)
pd.DataFrame(stations).to_csv(os.path.join(OUT, "stations.csv"), index=False)
pd.DataFrame(sensors).to_csv(os.path.join(OUT, "sensor_inventory.csv"), index=False)
print(f"Saved {len(stations)} stations and {len(sensors)} sensors.")
print("Done. Run start_all.bat (or python api.py) to launch AirScope Mumbai.")
