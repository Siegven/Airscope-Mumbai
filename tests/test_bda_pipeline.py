import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import pandas as pd

os.environ.setdefault("ENABLE_STREAM_ENGINE", "false")

import bda_pipeline  # noqa: E402


class TestBdaPipeline(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        self.root = Path(self.tmpdir.name)
        self.data_dir = self.root / "data"
        self.warehouse_dir = self.data_dir / "warehouse" / "measurements"
        self.stream_dir = self.data_dir / "warehouse" / "stream_measurements"

        self.patches = [
            patch.object(bda_pipeline, "ROOT", self.root),
            patch.object(bda_pipeline, "DATA_DIR", self.data_dir),
            patch.object(bda_pipeline, "WAREHOUSE_DIR", self.warehouse_dir),
            patch.object(bda_pipeline, "STREAM_WAREHOUSE_DIR", self.stream_dir),
        ]
        for p in self.patches:
            p.start()

    def tearDown(self):
        for p in reversed(self.patches):
            p.stop()
        self.tmpdir.cleanup()

    def test_persist_observations_deduplicates_keeping_latest_fetch(self):
        df1 = pd.DataFrame([
            {
                "station_id": 101,
                "station_name": "Bandra",
                "locality": "Mumbai",
                "latitude": 19.06,
                "longitude": 72.83,
                "sensor_id": 5001,
                "pollutant": "PM2.5",
                "unit": "µg/m³",
                "value": 55.0,
                "datetime": "2026-05-01T10:00:00Z",
                "fetched_at_utc": "2026-05-01T10:05:00Z",
                "source": "OpenAQ API v3 latest",
            },
            {
                "station_id": 101,
                "station_name": "Bandra",
                "locality": "Mumbai",
                "latitude": 19.06,
                "longitude": 72.83,
                "sensor_id": 5001,
                "pollutant": "PM2.5",
                "unit": "µg/m³",
                "value": 60.0,
                "datetime": "2026-05-01T10:00:00Z",
                "fetched_at_utc": "2026-05-01T10:15:00Z",
                "source": "OpenAQ API v3 latest",
            },
        ])
        res1 = bda_pipeline.persist_observations(df1)
        self.assertEqual(res1["incoming_valid"], 2)
        self.assertEqual(res1["new_records"], 1)
        self.assertEqual(res1["duplicates_removed"], 1)
        self.assertEqual(res1["total_records"], 1)

        # Re-ingesting the same key updates value without increasing record count
        df2 = pd.DataFrame([
            {
                "station_id": 101,
                "station_name": "Bandra",
                "locality": "Mumbai",
                "latitude": 19.06,
                "longitude": 72.83,
                "sensor_id": 5001,
                "pollutant": "pm25",
                "unit": "µg/m³",
                "value": 62.5,
                "datetime": "2026-05-01T10:00:00Z",
                "fetched_at_utc": "2026-05-01T10:30:00Z",
                "source": "OpenAQ API v3 latest",
            }
        ])
        res2 = bda_pipeline.persist_observations(df2)
        self.assertEqual(res2["new_records"], 0)
        self.assertEqual(res2["duplicates_removed"], 1)
        self.assertEqual(res2["total_records"], 1)

        loaded = bda_pipeline.load_history()
        self.assertEqual(len(loaded), 1)
        self.assertAlmostEqual(float(loaded.iloc[0]["value"]), 62.5)

    def test_stream_warehouse_is_isolated_from_historical_queries(self):
        real_df = pd.DataFrame([
            {
                "station_id": 101,
                "station_name": "Colaba",
                "locality": "South Mumbai",
                "latitude": 18.91,
                "longitude": 72.81,
                "sensor_id": 7001,
                "pollutant": "pm25",
                "unit": "µg/m³",
                "value": 42.0,
                "datetime": "2026-05-02T00:00:00Z",
                "fetched_at_utc": "2026-05-02T01:00:00Z",
                "source": "OpenAQ API v3 days (daily average)",
            }
        ])
        stream_df = pd.DataFrame([
            {
                "station_id": 102,
                "station_name": "Sion",
                "locality": "Central Mumbai",
                "latitude": 19.04,
                "longitude": 72.86,
                "sensor_id": 7002,
                "pollutant": "no2",
                "unit": "µg/m³",
                "value": 99.0,
                "datetime": "2026-05-02T12:00:00Z",
                "fetched_at_utc": "2026-05-02T12:00:00Z",
                "source": bda_pipeline.STREAM_SOURCE_LABEL,
            }
        ])

        bda_pipeline.persist_observations(real_df)
        stream_res = bda_pipeline.persist_stream_observations(stream_df)
        self.assertEqual(stream_res["total_records"], 1)

        # Historical files/stats/DuckDB queries must exclude the isolated stream warehouse
        self.assertEqual(len(bda_pipeline.parquet_files()), 1)
        self.assertEqual(len(bda_pipeline.stream_parquet_files()), 1)

        stats = bda_pipeline.get_dataset_stats()
        self.assertEqual(stats["records"], 1)
        self.assertEqual(bda_pipeline.duckdb_available_pollutants(), ["pm25"])

        summary = bda_pipeline.duckdb_dataset_summary()
        self.assertEqual(summary["quality"]["rows_processed"], 1)
        self.assertEqual(summary["quality"]["duplicate_keys"], 0)

        trend = bda_pipeline.duckdb_daily_trend("pm25")
        self.assertEqual(len(trend), 1)
        self.assertAlmostEqual(float(trend.iloc[0]["avg_value"]), 42.0)

        hotspots = bda_pipeline.duckdb_hotspots("pm25")
        self.assertEqual(list(hotspots["station_name"]), ["Colaba"])


if __name__ == "__main__":
    unittest.main()
