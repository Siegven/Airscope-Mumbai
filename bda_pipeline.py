"""Local Big Data Analytics pipeline for AirScope Mumbai.

Stores genuine OpenAQ observations in a date-partitioned Apache Parquet warehouse
(`data/warehouse/measurements`) and keeps simulated telemetry stream micro-batches
isolated in `data/warehouse/stream_measurements`. Repeated polling of an unchanged
latest value is deduplicated by (sensor_id, datetime, source).
"""
from __future__ import annotations

import hashlib
import json
import os
import tempfile
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Iterable

import duckdb
import pandas as pd

ROOT = Path(__file__).resolve().parent
DATA_DIR = ROOT / "data"
WAREHOUSE_DIR = DATA_DIR / "warehouse" / "measurements"
STREAM_WAREHOUSE_DIR = DATA_DIR / "warehouse" / "stream_measurements"
STREAM_SOURCE_LABEL = "AirScope Real-Time Stream"

KEY_COLUMNS = ["sensor_id", "datetime", "source"]
COLUMNS = [
    "station_id", "station_name", "locality", "latitude", "longitude",
    "sensor_id", "pollutant", "unit", "value", "datetime",
    "fetched_at_utc", "observation_date", "source",
]

_CANONICAL_POLLUTANT_SQL = """
CASE replace(replace(replace(lower(trim(coalesce(pollutant, ''))), ' ', ''), '_', ''), '.', '')
    WHEN 'carbonmonoxide' THEN 'co'
    WHEN 'ozone' THEN 'o3'
    ELSE replace(replace(replace(lower(trim(coalesce(pollutant, ''))), ' ', ''), '_', ''), '.', '')
END
""".strip()

_CACHE_LOCK = threading.Lock()
_FILES_CACHE: dict[str, tuple[float, list[str], tuple[int, int, int], int]] = {}
_FILES_CACHE_TTL_SEC = 30.0
_COMPACTED_META: dict[str, tuple[tuple[int, int, int], Path]] = {}


def invalidate_warehouse_cache() -> None:
    """Clear in-memory file listing and compacted cache metadata after warehouse writes."""
    with _CACHE_LOCK:
        _FILES_CACHE.clear()
        _COMPACTED_META.clear()


def canonical_pollutant(value: object) -> str:
    """Normalize common OpenAQ pollutant aliases."""
    p = str(value or "").strip().lower().replace(" ", "").replace("_", "").replace(".", "")
    aliases = {
        "pm25": "pm25",
        "pm2.5": "pm25",
        "pm10": "pm10",
        "co": "co",
        "carbonmonoxide": "co",
        "no2": "no2",
        "so2": "so2",
        "o3": "o3",
        "ozone": "o3",
        "nh3": "nh3",
    }
    return aliases.get(p, p)


@contextmanager
def _duckdb_con():
    con = duckdb.connect(database=":memory:")
    try:
        yield con
    finally:
        con.close()


def _sql_quote(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def _file_list_sql(files: Iterable[str]) -> str:
    return "[" + ",".join(_sql_quote(f) for f in files) + "]"


def _source_filter_sql(include_stream: bool = False) -> str:
    if include_stream:
        return "1=1"
    return f"coalesce(source, '') <> {_sql_quote(STREAM_SOURCE_LABEL)}"


def _normalize(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame(columns=COLUMNS)
    df = df.copy()
    for col in COLUMNS:
        if col not in df.columns:
            df[col] = None
    df["sensor_id"] = pd.to_numeric(df["sensor_id"], errors="coerce")
    df["station_id"] = pd.to_numeric(df["station_id"], errors="coerce")
    df["value"] = pd.to_numeric(df["value"], errors="coerce")
    df["latitude"] = pd.to_numeric(df["latitude"], errors="coerce")
    df["longitude"] = pd.to_numeric(df["longitude"], errors="coerce")
    df["datetime"] = pd.to_datetime(df["datetime"], errors="coerce", utc=True)
    df["fetched_at_utc"] = pd.to_datetime(df["fetched_at_utc"], errors="coerce", utc=True)
    missing_fetch = df["fetched_at_utc"].isna()
    df.loc[missing_fetch, "fetched_at_utc"] = pd.Timestamp.now(tz="UTC")
    df = df.dropna(subset=["sensor_id", "station_id", "value", "datetime"])
    if df.empty:
        return pd.DataFrame(columns=COLUMNS)
    df["sensor_id"] = df["sensor_id"].astype("int64")
    df["station_id"] = df["station_id"].astype("int64")
    df["pollutant"] = df["pollutant"].fillna("unknown").astype(str).str.lower()
    df["unit"] = df["unit"].fillna("").astype(str)
    df["station_name"] = df["station_name"].fillna("Unknown station").astype(str)
    df["locality"] = df["locality"].fillna("").astype(str)
    df["source"] = df["source"].fillna("").astype(str).str.strip()
    df.loc[df["source"] == "", "source"] = "OpenAQ API v3 latest"
    df["observation_date"] = df["datetime"].dt.strftime("%Y-%m-%d")
    return df[COLUMNS].sort_values("fetched_at_utc")


def persist_observations(observations: pd.DataFrame, warehouse_dir: Path | str | None = None) -> dict:
    """Append incoming observations to date partitions and deduplicate safely."""
    target_dir = Path(warehouse_dir) if warehouse_dir is not None else WAREHOUSE_DIR
    is_stream = target_dir == STREAM_WAREHOUSE_DIR
    clean = _normalize(observations)
    if clean.empty:
        return {
            "incoming_valid": 0,
            "new_records": 0,
            "duplicates_removed": 0,
            "total_records": get_dataset_stats(warehouse_dir=target_dir, include_stream=is_stream).get("records", 0),
        }

    target_dir.mkdir(parents=True, exist_ok=True)
    incoming_valid = len(clean)
    new_records = 0
    duplicates_removed = 0

    for date_key, batch in clean.groupby("observation_date", dropna=True):
        partition = target_dir / f"date={date_key}"
        partition.mkdir(parents=True, exist_ok=True)
        target = partition / "measurements.parquet"

        existing_keys: set[tuple[int, pd.Timestamp, str]] = set()
        if target.exists():
            old = pd.read_parquet(target)
            old_keys = old.dropna(subset=KEY_COLUMNS)
            if not old_keys.empty:
                existing_keys = set(
                    zip(
                        old_keys["sensor_id"].astype("int64"),
                        pd.to_datetime(old_keys["datetime"], utc=True),
                        old_keys["source"].astype(str),
                    )
                )
            combined = pd.concat([old, batch], ignore_index=True)
        else:
            combined = batch.copy()

        batch_keys = set(
            zip(
                batch["sensor_id"].astype("int64"),
                pd.to_datetime(batch["datetime"], utc=True),
                batch["source"].astype(str),
            )
        )
        new_records += len(batch_keys - existing_keys)

        before = len(combined)
        combined["datetime"] = pd.to_datetime(combined["datetime"], errors="coerce", utc=True)
        combined["fetched_at_utc"] = pd.to_datetime(combined["fetched_at_utc"], errors="coerce", utc=True)
        combined = combined.sort_values("fetched_at_utc").drop_duplicates(KEY_COLUMNS, keep="last")
        duplicates_removed += before - len(combined)
        combined[COLUMNS].to_parquet(target, index=False, compression="snappy")

    if not is_stream:
        invalidate_warehouse_cache()

    stats = get_dataset_stats(warehouse_dir=target_dir, include_stream=is_stream)
    return {
        "incoming_valid": incoming_valid,
        "new_records": new_records,
        "duplicates_removed": duplicates_removed,
        "total_records": stats.get("records", 0),
    }


def persist_stream_observations(observations: pd.DataFrame) -> dict:
    """Persist simulated telemetry stream micro-batches into the isolated stream warehouse."""
    return persist_observations(observations, warehouse_dir=STREAM_WAREHOUSE_DIR)


def _discover_historical_files() -> list[str]:
    if WAREHOUSE_DIR.exists():
        fast_files: list[str] = []
        fallback_needed = False
        with os.scandir(WAREHOUSE_DIR) as entries:
            for entry in entries:
                if entry.is_dir(follow_symlinks=False):
                    candidate = os.path.join(entry.path, "measurements.parquet")
                    if os.path.isfile(candidate):
                        fast_files.append(candidate)
                    else:
                        fallback_needed = True
                elif entry.name.endswith(".parquet"):
                    fallback_needed = True
        if fast_files and not fallback_needed:
            return sorted(fast_files)
        files = sorted(str(p) for p in WAREHOUSE_DIR.rglob("*.parquet") if p.is_file())
        if files:
            return files

    legacy_local = DATA_DIR / "warehouse"
    if legacy_local.exists():
        files = sorted(
            str(p) for p in legacy_local.rglob("*.parquet")
            if p.is_file() and STREAM_WAREHOUSE_DIR not in p.parents
        )
        if files:
            return files

    parent = ROOT.parent
    for candidate in sorted(parent.glob("airscope_mumbai_bda_v5*")):
        legacy_root = candidate / "data" / "warehouse"
        if legacy_root.exists():
            legacy_files = sorted(str(p) for p in legacy_root.rglob("*.parquet") if p.is_file())
            if legacy_files:
                return legacy_files
    return []


def _files_fingerprint(files: list[str]) -> tuple[tuple[int, int, int], int]:
    total_bytes = 0
    max_mtime = 0
    for f in files:
        st = os.stat(f)
        total_bytes += st.st_size
        if st.st_mtime_ns > max_mtime:
            max_mtime = st.st_mtime_ns
    return (len(files), total_bytes, max_mtime), total_bytes


def _historical_snapshot() -> tuple[list[str], tuple[int, int, int], int]:
    cache_key = str(WAREHOUSE_DIR)
    now = time.monotonic()
    with _CACHE_LOCK:
        cached = _FILES_CACHE.get(cache_key)
        if cached and (now - cached[0]) < _FILES_CACHE_TTL_SEC:
            return cached[1], cached[2], cached[3]

    files = _discover_historical_files()
    sig, total_bytes = _files_fingerprint(files)
    with _CACHE_LOCK:
        _FILES_CACHE[cache_key] = (now, files, sig, total_bytes)
    return files, sig, total_bytes


def warehouse_fingerprint() -> tuple[int, int, int]:
    """Return cached (file_count, total_bytes, max_mtime_ns) for historical Parquet files."""
    return _historical_snapshot()[1]


def parquet_files(warehouse_dir: Path | str | None = None) -> list[str]:
    """Find Parquet files for the historical OpenAQ warehouse (excluding isolated stream data)."""
    if warehouse_dir is not None:
        root = Path(warehouse_dir)
        if not root.exists():
            return []
        return sorted(str(p) for p in root.rglob("*.parquet") if p.is_file())

    return _historical_snapshot()[0]


def stream_parquet_files() -> list[str]:
    """Find Parquet files stored by the isolated real-time telemetry stream."""
    return parquet_files(STREAM_WAREHOUSE_DIR)


def _compacted_parquet_path(files: list[str], sig: tuple[int, int, int] | None = None) -> Path | None:
    """Compact many small daily Parquet partitions into one local temp file for fast DuckDB scans."""
    if len(files) <= 20:
        return None
    cache_key = str(WAREHOUSE_DIR.resolve())
    if sig is None:
        sig = _historical_snapshot()[1]
    digest = hashlib.sha1(cache_key.encode("utf-8")).hexdigest()[:12]
    target = Path(tempfile.gettempdir()) / f"airscope_warehouse_{digest}.parquet"
    meta_path = target.with_suffix(".meta.json")

    with _CACHE_LOCK:
        entry = _COMPACTED_META.get(cache_key)
        if entry and entry[0] == sig and entry[1].exists():
            return entry[1]

        if target.exists() and meta_path.exists():
            try:
                saved = tuple(json.loads(meta_path.read_text(encoding="utf-8")))
                if saved == sig:
                    _COMPACTED_META[cache_key] = (sig, target)
                    return target
            except Exception:
                pass

        # Build under lock so concurrent requests don't duplicate work
        file_list = _file_list_sql(files)
        tmp_target = target.with_suffix(".tmp.parquet")
        with _duckdb_con() as con:
            con.execute(
                f"COPY (SELECT * FROM read_parquet({file_list}) WHERE {_source_filter_sql(include_stream=False)}) "
                f"TO {_sql_quote(str(tmp_target))} (FORMAT PARQUET, COMPRESSION SNAPPY)"
            )
        os.replace(tmp_target, target)
        meta_path.write_text(json.dumps(list(sig)), encoding="utf-8")
        _COMPACTED_META[cache_key] = (sig, target)
        return target


def _historical_read_target(files: list[str], sig: tuple[int, int, int] | None = None) -> str:
    compacted = _compacted_parquet_path(files, sig=sig)
    if compacted is not None:
        return _sql_quote(str(compacted))
    return _file_list_sql(files)


def get_dataset_stats(warehouse_dir: Path | str | None = None, include_stream: bool = False) -> dict:
    if warehouse_dir is None and not include_stream:
        files, sig, bytes_total = _historical_snapshot()
        if not files:
            return {
                "records": 0, "stations": 0, "sensors": 0, "pollutants": 0,
                "first_date": None, "last_date": None, "missing_coordinates": 0,
                "stale_records": 0, "duplicates": 0, "file_count": 0, "bytes": 0,
            }
        read_target = _historical_read_target(files, sig=sig)
        where_clause = "1=1" if len(files) > 20 else _source_filter_sql(include_stream=False)
    else:
        files = parquet_files(warehouse_dir=warehouse_dir)
        if not files:
            return {
                "records": 0, "stations": 0, "sensors": 0, "pollutants": 0,
                "first_date": None, "last_date": None, "missing_coordinates": 0,
                "stale_records": 0, "duplicates": 0, "file_count": 0, "bytes": 0,
            }
        read_target = _file_list_sql(files)
        where_clause = _source_filter_sql(include_stream=include_stream)
        bytes_total = sum(os.path.getsize(f) for f in files)

    with _duckdb_con() as con:
        row = con.execute(
            "SELECT count(*) AS records, "
            "count(DISTINCT station_id) AS stations, "
            "count(DISTINCT sensor_id) AS sensors, "
            "count(DISTINCT pollutant) AS pollutants, "
            "CAST(min(datetime) AS VARCHAR) AS first_date, "
            "CAST(max(datetime) AS VARCHAR) AS last_date, "
            "sum(CASE WHEN latitude IS NULL OR longitude IS NULL THEN 1 ELSE 0 END) AS missing_coordinates, "
            "sum(CASE WHEN CAST(datetime AS TIMESTAMPTZ) < current_timestamp - INTERVAL 24 HOUR THEN 1 ELSE 0 END) AS stale_records "
            f"FROM read_parquet({read_target}) WHERE {where_clause}"
        ).fetchone()
    count = int(row[0] or 0)
    return {
        "records": count,
        "stations": int(row[1] or 0),
        "sensors": int(row[2] or 0),
        "pollutants": int(row[3] or 0),
        "first_date": row[4],
        "last_date": row[5],
        "missing_coordinates": int(row[6] or 0),
        "stale_records": int(row[7] or 0),
        "duplicates": 0,
        "file_count": len(files),
        "bytes": bytes_total,
    }


def load_history(pollutant: str | None = None, include_stream: bool = False) -> pd.DataFrame:
    """Load Parquet history via Dask DataFrame, optionally filtering synthetic stream rows."""
    files = parquet_files()
    if not files:
        return pd.DataFrame(columns=COLUMNS)
    import dask.dataframe as dd
    compacted = None if include_stream else _compacted_parquet_path(files)
    source_paths: str | list[str] = str(compacted) if compacted is not None else files
    ddf = dd.read_parquet(source_paths, engine="pyarrow")
    if not include_stream and compacted is None:
        ddf = ddf[ddf["source"].fillna("") != STREAM_SOURCE_LABEL]
    df = ddf.compute()
    if pollutant:
        target = canonical_pollutant(pollutant)
        df = df[df["pollutant"].map(canonical_pollutant) == target]
    if df.empty:
        return pd.DataFrame(columns=COLUMNS)
    return df.sort_values("datetime").reset_index(drop=True)


def duckdb_available_pollutants() -> list[str]:
    """Return sorted distinct canonical pollutant identifiers in the historical warehouse."""
    files = parquet_files()
    if not files:
        return []
    read_target = _historical_read_target(files)
    where_clause = "1=1" if len(files) > 20 else _source_filter_sql(include_stream=False)
    with _duckdb_con() as con:
        rows = con.execute(
            f"SELECT DISTINCT ({_CANONICAL_POLLUTANT_SQL}) AS p "
            f"FROM read_parquet({read_target}) "
            f"WHERE {where_clause}"
        ).fetchall()
    return sorted(str(r[0]) for r in rows if r[0] and str(r[0]) not in ("unknown", "nan"))


def duckdb_dataset_summary(preview_limit: int = 100) -> dict:
    """Compute warehouse statistics, data quality checks, pollutants, and preview via DuckDB."""
    files, sig, bytes_total = _historical_snapshot()
    if not files:
        return {
            "stats": {
                "records": 0, "stations": 0, "sensors": 0, "pollutants": 0,
                "first_date": None, "last_date": None, "missing_coordinates": 0,
                "stale_records": 0, "duplicates": 0, "file_count": 0, "bytes": 0,
            },
            "quality": {
                "rows_processed": 0,
                "missing_values": 0,
                "missing_coordinates": 0,
                "duplicate_keys": 0,
            },
            "pollutants": [],
            "history_preview": pd.DataFrame(columns=COLUMNS),
        }

    read_target = _historical_read_target(files, sig=sig)
    where_clause = "1=1" if len(files) > 20 else _source_filter_sql(include_stream=False)
    with _duckdb_con() as con:
        srow = con.execute(
            "SELECT count(*) AS records, "
            "count(DISTINCT station_id) AS stations, "
            "count(DISTINCT sensor_id) AS sensors, "
            "count(DISTINCT pollutant) AS pollutants, "
            "CAST(min(datetime) AS VARCHAR) AS first_date, "
            "CAST(max(datetime) AS VARCHAR) AS last_date, "
            "sum(CASE WHEN latitude IS NULL OR longitude IS NULL THEN 1 ELSE 0 END) AS missing_coordinates, "
            "sum(CASE WHEN CAST(datetime AS TIMESTAMPTZ) < current_timestamp - INTERVAL 24 HOUR THEN 1 ELSE 0 END) AS stale_records, "
            "sum(CASE WHEN value IS NULL THEN 1 ELSE 0 END) AS missing_values, "
            "count(*) - count(DISTINCT (sensor_id, datetime, source)) AS duplicate_keys "
            f"FROM read_parquet({read_target}) WHERE {where_clause}"
        ).fetchone()
        prows = con.execute(
            f"SELECT DISTINCT ({_CANONICAL_POLLUTANT_SQL}) AS p "
            f"FROM read_parquet({read_target}) WHERE {where_clause}"
        ).fetchall()
        preview_df = con.execute(
            f"SELECT * FROM read_parquet({read_target}) "
            f"WHERE {where_clause} "
            f"ORDER BY datetime DESC LIMIT {int(max(1, preview_limit))}"
        ).df()

    stats = {
        "records": int(srow[0] or 0),
        "stations": int(srow[1] or 0),
        "sensors": int(srow[2] or 0),
        "pollutants": int(srow[3] or 0),
        "first_date": srow[4],
        "last_date": srow[5],
        "missing_coordinates": int(srow[6] or 0),
        "stale_records": int(srow[7] or 0),
        "duplicates": 0,
        "file_count": len(files),
        "bytes": bytes_total,
    }
    quality = {
        "rows_processed": int(srow[0] or 0),
        "missing_values": int(srow[8] or 0),
        "missing_coordinates": int(srow[6] or 0),
        "duplicate_keys": int(max(0, srow[9] or 0)),
    }
    pollutants = sorted(str(r[0]) for r in prows if r[0] and str(r[0]) not in ("unknown", "nan"))
    return {
        "stats": stats,
        "quality": quality,
        "pollutants": pollutants,
        "history_preview": preview_df,
    }


def _daily_average_source_clause(con: duckdb.DuckDBPyConnection, read_target: str, target_pollutant: str, already_filtered_stream: bool) -> str:
    """Prefer historical daily-average OpenAQ records when present for a pollutant."""
    stream_clause = "1=1" if already_filtered_stream else _source_filter_sql(include_stream=False)
    base_where = f"{stream_clause} AND ({_CANONICAL_POLLUTANT_SQL}) = {_sql_quote(target_pollutant)}"
    daily_count = con.execute(
        f"SELECT COUNT(*) FROM read_parquet({read_target}) "
        f"WHERE {base_where} AND lower(coalesce(source, '')) LIKE '%daily average%'"
    ).fetchone()[0]
    if daily_count:
        return f"{base_where} AND lower(coalesce(source, '')) LIKE '%daily average%'"
    return base_where


def duckdb_daily_trend(pollutant: str) -> pd.DataFrame:
    files = parquet_files()
    if not files:
        return pd.DataFrame(columns=["day", "avg_value", "max_value", "records"])
    read_target = _historical_read_target(files)
    target = canonical_pollutant(pollutant)
    with _duckdb_con() as con:
        where_clause = _daily_average_source_clause(con, read_target, target, already_filtered_stream=(len(files) > 20))
        return con.execute(
            "SELECT CAST(CAST(datetime AS TIMESTAMPTZ) AS DATE) AS day, "
            "AVG(value) AS avg_value, MAX(value) AS max_value, COUNT(*) AS records "
            f"FROM read_parquet({read_target}) WHERE {where_clause} "
            "GROUP BY 1 ORDER BY 1"
        ).df()


def duckdb_daily_series(pollutant: str) -> pd.DataFrame:
    """Return daily mean time series directly from DuckDB for forecasting."""
    files = parquet_files()
    if not files:
        return pd.DataFrame(columns=["day", "value"])
    read_target = _historical_read_target(files)
    target = canonical_pollutant(pollutant)
    with _duckdb_con() as con:
        where_clause = _daily_average_source_clause(con, read_target, target, already_filtered_stream=(len(files) > 20))
        df = con.execute(
            "SELECT CAST(date_trunc('day', CAST(datetime AS TIMESTAMPTZ) AT TIME ZONE 'UTC') AS TIMESTAMP) AS day, "
            "AVG(value) AS value "
            f"FROM read_parquet({read_target}) WHERE {where_clause} AND value IS NOT NULL "
            "GROUP BY 1 ORDER BY 1"
        ).df()
    if not df.empty:
        df["day"] = pd.to_datetime(df["day"])
    return df


def duckdb_hotspots(pollutant: str) -> pd.DataFrame:
    files = parquet_files()
    if not files:
        return pd.DataFrame(columns=["station_name", "avg_value", "records", "last_observed"])
    read_target = _historical_read_target(files)
    target = canonical_pollutant(pollutant)
    with _duckdb_con() as con:
        where_clause = _daily_average_source_clause(con, read_target, target, already_filtered_stream=(len(files) > 20))
        return con.execute(
            "SELECT station_name, AVG(value) AS avg_value, COUNT(*) AS records, MAX(datetime) AS last_observed "
            f"FROM read_parquet({read_target}) WHERE {where_clause} "
            "GROUP BY station_name HAVING COUNT(*) > 0 ORDER BY avg_value DESC LIMIT 20"
        ).df()


def duckdb_pollutant_observations(pollutant: str) -> pd.DataFrame:
    """Push pollutant and non-stream filtering down to DuckDB for risk screening."""
    files = parquet_files()
    if not files:
        return pd.DataFrame(columns=["station_name", "locality", "latitude", "longitude", "pollutant", "value", "source"])
    read_target = _historical_read_target(files)
    target = canonical_pollutant(pollutant)
    with _duckdb_con() as con:
        where_clause = _daily_average_source_clause(con, read_target, target, already_filtered_stream=(len(files) > 20))
        return con.execute(
            "SELECT station_name, locality, latitude, longitude, pollutant, value, source "
            f"FROM read_parquet({read_target}) WHERE {where_clause} AND value IS NOT NULL"
        ).df()


def duckdb_history_rows(limit: int = 500, offset: int = 0, pollutant: str | None = None) -> pd.DataFrame:
    """Fetch paginated historical rows via DuckDB SQL."""
    files = parquet_files()
    if not files:
        return pd.DataFrame(columns=COLUMNS)
    read_target = _historical_read_target(files)
    clauses = ["1=1" if len(files) > 20 else _source_filter_sql(include_stream=False)]
    if pollutant:
        clauses.append(f"({_CANONICAL_POLLUTANT_SQL}) = {_sql_quote(canonical_pollutant(pollutant))}")
    where_clause = " AND ".join(clauses)
    limit_sql = f" LIMIT {int(limit)} OFFSET {int(max(0, offset))}" if limit and limit > 0 else ""
    with _duckdb_con() as con:
        return con.execute(
            f"SELECT * FROM read_parquet({read_target}) WHERE {where_clause} ORDER BY datetime DESC{limit_sql}"
        ).df()
