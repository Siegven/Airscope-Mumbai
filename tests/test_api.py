import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import numpy as np
import pandas as pd

os.environ["ENABLE_STREAM_ENGINE"] = "false"

import api  # noqa: E402
import bda_pipeline  # noqa: E402


class TestApiEndpoints(unittest.TestCase):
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
            patch.object(api, "DATA", self.data_dir),
        ]
        for p in self.patches:
            p.start()

        api._ANALYTICS_CACHE.clear()
        api._CACHE_SIGNATURE = None
        self.client = api.app.test_client()

    def tearDown(self):
        for p in reversed(self.patches):
            p.stop()
        self.tmpdir.cleanup()

    def test_health_endpoint(self):
        resp = self.client.get("/api/health")
        self.assertEqual(resp.status_code, 200)
        self.assertTrue(resp.get_json()["ok"])

    def test_assessment_unit_conversions_and_validation(self):
        # 0.05 mg/m³ PM2.5 == 50 µg/m³ -> Satisfactory
        r1 = self.client.get("/api/assessment?pollutant=pm25&value=0.05&unit=mg/m³")
        self.assertEqual(r1.status_code, 200)
        d1 = r1.get_json()
        self.assertEqual(d1["category"], "Satisfactory")
        self.assertFalse(d1["is_official_aqi"])

        # Negative reading -> Not assessed
        r2 = self.client.get("/api/assessment?pollutant=pm25&value=-5&unit=µg/m³")
        self.assertEqual(r2.status_code, 200)
        self.assertEqual(r2.get_json()["category"], "Not assessed")

        # Unknown unit -> Not assessed
        r3 = self.client.get("/api/assessment?pollutant=no2&value=20&unit=widgets")
        self.assertEqual(r3.status_code, 200)
        self.assertEqual(r3.get_json()["category"], "Not assessed")

    def test_stream_status_and_control(self):
        status = self.client.get("/api/stream/status")
        self.assertEqual(status.status_code, 200)
        body = status.get_json()
        self.assertEqual(body["mode"], "simulated_ar1")
        self.assertFalse(body["running"])

        bad = self.client.post("/api/stream/control", json={"action": "pause", "interval": "invalid"})
        self.assertEqual(bad.status_code, 400)

    def test_analytics_validation_and_cache_keeps_multiple_pollutants(self):
        dates = pd.date_range("2026-01-01", periods=35, freq="D", tz="UTC")
        df = pd.DataFrame([
            {
                "station_id": 1,
                "station_name": "Bandra",
                "locality": "Mumbai",
                "latitude": 19.06,
                "longitude": 72.83,
                "sensor_id": 11,
                "pollutant": "pm25",
                "unit": "µg/m³",
                "value": float(50 + i % 10),
                "datetime": dt,
                "fetched_at_utc": dt,
                "source": "OpenAQ API v3 days (daily average)",
            }
            for i, dt in enumerate(dates)
        ] + [
            {
                "station_id": 1,
                "station_name": "Bandra",
                "locality": "Mumbai",
                "latitude": 19.06,
                "longitude": 72.83,
                "sensor_id": 12,
                "pollutant": "no2",
                "unit": "µg/m³",
                "value": float(30 + i % 5),
                "datetime": dt,
                "fetched_at_utc": dt,
                "source": "OpenAQ API v3 days (daily average)",
            }
            for i, dt in enumerate(dates)
        ])
        bda_pipeline.persist_observations(df)

        bad_horizon = self.client.get("/api/analytics/forecast?pollutant=pm25&horizon=abc")
        self.assertEqual(bad_horizon.status_code, 400)

        bad_risk = self.client.get("/api/analytics/risk?pollutant=pm25&threshold=notanumber")
        self.assertEqual(bad_risk.status_code, 400)

        f1 = self.client.get("/api/analytics/forecast?pollutant=pm25&horizon=3")
        f2 = self.client.get("/api/analytics/forecast?pollutant=no2&horizon=3")
        self.assertEqual(f1.status_code, 200)
        self.assertEqual(f2.status_code, 200)
        self.assertEqual(len(f1.get_json()["forecast"]), 3)
        self.assertEqual(len(f2.get_json()["forecast"]), 3)

        # Both cache keys should coexist for the same warehouse signature
        self.assertIn(("forecast", "pm25", 3), api._ANALYTICS_CACHE)
        self.assertIn(("forecast", "no2", 3), api._ANALYTICS_CACHE)

        # Stream warehouse writes must NOT invalidate historical analytics cache
        sig_before = api.warehouse_signature()
        bda_pipeline.persist_stream_observations(df.assign(source=bda_pipeline.STREAM_SOURCE_LABEL))
        sig_after = api.warehouse_signature()
        self.assertEqual(sig_before, sig_after)

        # Summary, trend, and hotspots endpoints should return DuckDB aggregations cleanly
        summary_res = self.client.get("/api/analytics/summary")
        self.assertEqual(summary_res.status_code, 200)
        self.assertEqual(summary_res.get_json()["quality"]["rows_processed"], 70)

        trend_res = self.client.get("/api/analytics/trend?pollutant=pm25")
        self.assertEqual(trend_res.status_code, 200)
        self.assertEqual(len(trend_res.get_json()["rows"]), 35)

        hotspots_res = self.client.get("/api/analytics/hotspots?pollutant=pm25")
        self.assertEqual(hotspots_res.status_code, 200)
        self.assertEqual(hotspots_res.get_json()["rows"][0]["station_name"], "Bandra")


if __name__ == "__main__":
    unittest.main()
