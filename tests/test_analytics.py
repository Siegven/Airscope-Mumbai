import os
import unittest

import numpy as np
import pandas as pd

os.environ.setdefault("ENABLE_STREAM_ENGINE", "false")

from advanced_analytics import forecast_pollutant, high_risk_locations  # noqa: E402
from bda_pipeline import canonical_pollutant  # noqa: E402


class TestAdvancedAnalytics(unittest.TestCase):
    def test_canonical_pollutant_aliases(self):
        self.assertEqual(canonical_pollutant("PM2.5"), "pm25")
        self.assertEqual(canonical_pollutant("pm_25"), "pm25")
        self.assertEqual(canonical_pollutant("Carbon Monoxide"), "co")
        self.assertEqual(canonical_pollutant("ozone"), "o3")

    def test_forecast_requires_minimum_daily_observations(self):
        dates = pd.date_range("2026-01-01", periods=10, freq="D", tz="UTC")
        df = pd.DataFrame({"pollutant": "pm25", "datetime": dates, "value": np.linspace(40, 60, 10)})
        result = forecast_pollutant(df, "pm25", horizon=7)
        self.assertTrue(result["forecast"].empty)
        self.assertIsNone(result["metrics"])
        self.assertIn("at least 30", result["status"])

    def test_forecast_produces_horizon_and_metrics(self):
        dates = pd.date_range("2026-01-01", periods=45, freq="D", tz="UTC")
        values = 60.0 + 10.0 * np.sin(np.arange(45) * 0.3)
        df = pd.DataFrame({
            "pollutant": "pm25",
            "datetime": dates,
            "value": values,
            "source": "OpenAQ API v3 days (daily average)",
        })
        result = forecast_pollutant(df, "pm25", horizon=5)
        self.assertEqual(len(result["forecast"]), 5)
        self.assertIsNotNone(result["metrics"])
        self.assertGreaterEqual(result["metrics"]["MAE"], 0.0)
        self.assertGreaterEqual(result["metrics"]["RMSE"], 0.0)
        self.assertGreater(result["metrics"]["test_days"], 0)

    def test_high_risk_locations_ranking_and_thresholds(self):
        rows = []
        for i in range(4):
            rows.append({
                "station_name": "HighStation",
                "locality": "Chembur",
                "latitude": 19.05,
                "longitude": 72.89,
                "pollutant": "pm25",
                "value": 120.0 + i,
                "source": "OpenAQ API v3 days (daily average)",
            })
            rows.append({
                "station_name": "LowStation",
                "locality": "Colaba",
                "latitude": 18.91,
                "longitude": 72.81,
                "pollutant": "pm25",
                "value": 30.0 + i,
                "source": "OpenAQ API v3 days (daily average)",
            })
        # Below min_observations=3 -> should be filtered out
        rows.append({
            "station_name": "SparseStation",
            "locality": "Bandra",
            "latitude": 19.06,
            "longitude": 72.83,
            "pollutant": "pm25",
            "value": 250.0,
            "source": "OpenAQ API v3 days (daily average)",
        })

        ranked = high_risk_locations(pd.DataFrame(rows), "pm25", min_observations=3, threshold=80.0)
        self.assertEqual(list(ranked["station_name"]), ["HighStation", "LowStation"])
        self.assertEqual(ranked.iloc[0]["risk_level"], "High (relative)")
        self.assertEqual(ranked.iloc[1]["risk_level"], "Lower (relative)")
        self.assertAlmostEqual(float(ranked.iloc[0]["exceedance_pct"]), 100.0)
        self.assertAlmostEqual(float(ranked.iloc[1]["exceedance_pct"]), 0.0)


if __name__ == "__main__":
    unittest.main()
