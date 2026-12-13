"""Real-time streaming pipeline for AirScope Mumbai.

Provides a continuous Server-Sent Events (SSE) simulated telemetry stream for Mumbai air quality stations.
Emits autocorrelated AR(1) sensor observations seeded from saved Mumbai station snapshots, pushes them
to connected browsers via SSE, and micro-batches them into the isolated Parquet stream warehouse
(`data/warehouse/stream_measurements`) so the real OpenAQ historical warehouse remains unpolluted.
"""
from __future__ import annotations

import logging
import math
import os
import queue
import random
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set

import pandas as pd

from bda_pipeline import STREAM_SOURCE_LABEL, persist_stream_observations

ROOT = Path(__file__).resolve().parent
DATA_DIR = ROOT / "data"

logger = logging.getLogger("airscope.stream")

# Baseline reasonable ranges for Mumbai pollutants
POLLUTANT_PROFILES = {
    "pm25": {"unit": "µg/m³", "mean": 65.0, "min": 12.0, "max": 240.0, "sigma": 4.5},
    "pm10": {"unit": "µg/m³", "mean": 130.0, "min": 25.0, "max": 380.0, "sigma": 7.0},
    "no2":  {"unit": "µg/m³", "mean": 32.0, "min": 6.0,  "max": 110.0, "sigma": 2.5},
    "so2":  {"unit": "µg/m³", "mean": 15.0, "min": 3.0,  "max": 65.0,  "sigma": 1.5},
    "co":   {"unit": "mg/m³", "mean": 1.2,  "min": 0.2,  "max": 4.5,   "sigma": 0.15},
    "o3":   {"unit": "µg/m³", "mean": 38.0, "min": 5.0,  "max": 140.0, "sigma": 3.0},
}


class StreamEngine:
    def __init__(self, interval: float = 2.0, auto_start: bool = True):
        self.interval = max(0.5, min(30.0, float(interval)))
        self.running = bool(auto_start)
        self.events_emitted = 0
        self.events_persisted = 0
        self.microbatch_buffer: List[Dict[str, Any]] = []
        self._lock = threading.Lock()
        self._subscribers: Set[queue.Queue] = set()
        self._thread: Optional[threading.Thread] = None
        self._sensors: List[Dict[str, Any]] = []
        self._current_values: Dict[int, float] = {}
        self._load_sensor_catalog()
        if auto_start:
            self.start()

    def _load_sensor_catalog(self):
        """Load available Mumbai stations and sensors from data CSVs."""
        inventory_file = DATA_DIR / "sensor_inventory.csv"
        latest_file = DATA_DIR / "latest_measurements.csv"

        sensors = []
        seen = set()

        # Primary source: latest measurements which has valid coordinates and names
        if latest_file.exists():
            try:
                df = pd.read_csv(latest_file)
                for _, row in df.iterrows():
                    sid = row.get("sensor_id")
                    pol = str(row.get("pollutant", "")).strip().lower()
                    if pd.notna(sid) and pol in POLLUTANT_PROFILES and sid not in seen:
                        seen.add(sid)
                        val = row.get("value")
                        initial_val = (
                            float(val)
                            if pd.notna(val) and math.isfinite(float(val))
                            else POLLUTANT_PROFILES[pol]["mean"]
                        )
                        unit = POLLUTANT_PROFILES[pol]["unit"]
                        sensors.append({
                            "station_id": int(row["station_id"]),
                            "station_name": str(row.get("station_name") or f"Station {row['station_id']}"),
                            "locality": str(row.get("locality") or ""),
                            "latitude": float(row["latitude"]) if pd.notna(row.get("latitude")) else 19.0760,
                            "longitude": float(row["longitude"]) if pd.notna(row.get("longitude")) else 72.8777,
                            "sensor_id": int(sid),
                            "pollutant": pol,
                            "unit": unit,
                            "baseline": initial_val,
                        })
                        self._current_values[int(sid)] = initial_val
            except Exception as e:
                logger.warning("Could not read latest_measurements: %s", e)

        # Fallback to sensor_inventory.csv if needed
        if not sensors and inventory_file.exists():
            try:
                df = pd.read_csv(inventory_file)
                for _, row in df.iterrows():
                    sid = row.get("sensor_id")
                    pol = str(row.get("pollutant", "")).strip().lower()
                    if pd.notna(sid) and pol in POLLUTANT_PROFILES and sid not in seen:
                        seen.add(sid)
                        unit = POLLUTANT_PROFILES[pol]["unit"]
                        base = POLLUTANT_PROFILES[pol]["mean"]
                        sensors.append({
                            "station_id": int(row.get("station_id", 0)),
                            "station_name": str(row.get("station_name") or f"Station {row.get('station_id')}"),
                            "locality": str(row.get("locality") or ""),
                            "latitude": float(row["latitude"]) if pd.notna(row.get("latitude")) else 19.0760,
                            "longitude": float(row["longitude"]) if pd.notna(row.get("longitude")) else 72.8777,
                            "sensor_id": int(sid),
                            "pollutant": pol,
                            "unit": unit,
                            "baseline": base,
                        })
                        self._current_values[int(sid)] = base
            except Exception as e:
                logger.warning("Could not read sensor_inventory: %s", e)

        self._sensors = sensors
        logger.info("Loaded %d active sensor streams across Mumbai.", len(self._sensors))

    def start(self):
        """Start the background streaming worker."""
        self.running = True
        if self._thread is None or not self._thread.is_alive():
            self._thread = threading.Thread(target=self._worker, daemon=True, name="AirScopeStreamWorker")
            self._thread.start()
            logger.info("AirScope streaming engine started.")

    def pause(self):
        """Pause emitting events."""
        self.running = False
        logger.info("AirScope streaming engine paused.")

    def resume(self):
        """Resume emitting events."""
        self.start()

    def set_interval(self, seconds: float):
        """Adjust stream interval (frequency)."""
        self.interval = max(0.5, min(30.0, float(seconds)))

    def subscribe(self) -> queue.Queue:
        """Subscribe a new client to the real-time event stream."""
        q = queue.Queue(maxsize=120)
        with self._lock:
            self._subscribers.add(q)
        if self.running and (self._thread is None or not self._thread.is_alive()):
            self.start()
        return q

    def unsubscribe(self, q: queue.Queue):
        """Unsubscribe a client queue."""
        with self._lock:
            self._subscribers.discard(q)

    def _broadcast(self, event: Dict[str, Any]):
        """Push an event to all connected subscriber queues without blocking."""
        with self._lock:
            dead = set()
            for q in self._subscribers:
                try:
                    q.put_nowait(event)
                except queue.Full:
                    try:
                        # Drop the oldest to prevent memory accumulation on slow clients
                        q.get_nowait()
                        q.put_nowait(event)
                    except Exception:
                        dead.add(q)
            self._subscribers.difference_update(dead)

    def _flush_microbatch(self):
        """Persist accumulated streaming records into the isolated stream Parquet warehouse."""
        with self._lock:
            if not self.microbatch_buffer:
                return
            batch = list(self.microbatch_buffer)
            self.microbatch_buffer.clear()
        try:
            df = pd.DataFrame(batch)
            outcome = persist_stream_observations(df)
            self.events_persisted += int(outcome.get("new_records", 0))
            logger.debug("Micro-batched %d streamed observations to stream Parquet warehouse.", len(batch))
        except Exception as e:
            logger.error("Failed to micro-batch to stream warehouse: %s", e)

    def _next_observation(self) -> Optional[Dict[str, Any]]:
        """Simulate the next real-time reading from an active sensor using an AR(1) process."""
        if not self._sensors:
            return None

        sensor = random.choice(self._sensors)
        sid = sensor["sensor_id"]
        pol = sensor["pollutant"]
        profile = POLLUTANT_PROFILES.get(pol, POLLUTANT_PROFILES["pm25"])

        prev = self._current_values.get(sid, profile["mean"])

        # Autoregressive step: AR(1) mean-reverting random walk
        noise = random.gauss(0, profile["sigma"])
        new_val = (prev * 0.88) + (profile["mean"] * 0.12) + noise
        new_val = max(profile["min"], min(profile["max"], new_val))
        new_val = round(new_val, 2) if pol == "co" else round(new_val, 1)

        self._current_values[sid] = new_val
        now_iso = datetime.now(timezone.utc).isoformat()

        return {
            "station_id": sensor["station_id"],
            "station_name": sensor["station_name"],
            "locality": "" if str(sensor["locality"]).lower() == "nan" else str(sensor["locality"]),
            "latitude": sensor["latitude"],
            "longitude": sensor["longitude"],
            "sensor_id": sid,
            "pollutant": pol,
            "unit": profile.get("unit", "µg/m³"),
            "value": new_val,
            "datetime": now_iso,
            "fetched_at_utc": now_iso,
            "source": STREAM_SOURCE_LABEL,
            "is_stream": True,
        }

    def _worker(self):
        """Background daemon thread that continuously generates and delivers events."""
        last_flush = time.time()
        while self.running:
            try:
                obs = self._next_observation()
                if obs:
                    self.events_emitted += 1
                    self._broadcast(obs)
                    with self._lock:
                        self.microbatch_buffer.append(obs)
                        buf_len = len(self.microbatch_buffer)

                    # Flush micro-batches to the isolated stream warehouse every 15 records or 25s
                    if buf_len >= 15 or (time.time() - last_flush) > 25:
                        self._flush_microbatch()
                        last_flush = time.time()
            except Exception as e:
                logger.error("Error in streaming worker: %s", e)

            time.sleep(self.interval)

        # Flush remaining on pause/shutdown
        self._flush_microbatch()

    def get_status(self) -> Dict[str, Any]:
        """Return operational statistics for the streaming engine."""
        with self._lock:
            buf_len = len(self.microbatch_buffer)
            clients = len(self._subscribers)
        return {
            "running": self.running,
            "mode": "simulated_ar1",
            "interval_seconds": self.interval,
            "events_emitted": self.events_emitted,
            "events_persisted": self.events_persisted,
            "active_clients": clients,
            "sensors_monitored": len(self._sensors),
            "warehouse_buffer": buf_len,
            "stream_warehouse": "data/warehouse/stream_measurements",
        }


def _env_flag(name: str, default: bool = True) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() not in ("0", "false", "no", "off")


# Global singleton instance (disabled cleanly when ENABLE_STREAM_ENGINE=false, e.g. during tests)
stream_engine = StreamEngine(
    interval=float(os.getenv("STREAM_INTERVAL_SECONDS", "2.0")),
    auto_start=_env_flag("ENABLE_STREAM_ENGINE", default=True),
)
