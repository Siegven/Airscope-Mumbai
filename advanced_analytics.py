"""Forecasting and relative high-risk location analytics for AirScope.

Forecasts are based only on collected observations. They are exploratory estimates,
not official air-quality forecasts or health advisories.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

from bda_pipeline import canonical_pollutant as _canonical_pollutant


def _daily_series(history: pd.DataFrame, pollutant: str) -> pd.DataFrame:
    """Build one daily series, preferring historical daily-average source records."""
    if history is None or history.empty:
        return pd.DataFrame(columns=["day", "value"])
    df = history.copy()
    required = {"pollutant", "datetime", "value"}
    if not required.issubset(df.columns):
        return pd.DataFrame(columns=["day", "value"])
    df["pollutant"] = df["pollutant"].map(_canonical_pollutant)
    df = df[df["pollutant"] == _canonical_pollutant(pollutant)].copy()
    if df.empty:
        return pd.DataFrame(columns=["day", "value"])
    df["datetime"] = pd.to_datetime(df["datetime"], errors="coerce", utc=True)
    df["value"] = pd.to_numeric(df["value"], errors="coerce")
    df = df.dropna(subset=["datetime", "value"])
    if df.empty:
        return pd.DataFrame(columns=["day", "value"])
    if "source" in df.columns:
        daily = df[df["source"].astype(str).str.contains("daily average", case=False, na=False)]
        if not daily.empty:
            df = daily
    df["day"] = df["datetime"].dt.floor("D").dt.tz_localize(None)
    # Average sensor readings within each day so the model learns a daily series.
    return df.groupby("day", as_index=False)["value"].mean().sort_values("day").reset_index(drop=True)


def forecast_from_daily(daily: pd.DataFrame, pollutant: str, horizon: int = 7) -> dict:
    """Train Random Forest regression on an aggregated daily series and forecast recursively."""
    if daily is None or daily.empty or not {"day", "value"}.issubset(daily.columns):
        daily = pd.DataFrame(columns=["day", "value"])
    else:
        daily = daily[["day", "value"]].copy()
        daily["day"] = pd.to_datetime(daily["day"], errors="coerce").dt.tz_localize(None)
        daily["value"] = pd.to_numeric(daily["value"], errors="coerce")
        daily = daily.dropna(subset=["day", "value"]).sort_values("day").reset_index(drop=True)

    if len(daily) < 30:
        return {
            "status": f"Need at least 30 distinct daily observations for {pollutant.upper()} to create a useful forecast; currently have {len(daily)}.",
            "daily": daily,
            "forecast": pd.DataFrame(),
            "metrics": None,
            "model_name": "Random Forest regression",
        }
    try:
        from sklearn.ensemble import RandomForestRegressor
        from sklearn.metrics import mean_absolute_error, mean_squared_error
    except ImportError:
        return {
            "status": "Forecast dependency is missing. Install requirements.txt to enable the Random Forest forecasting module.",
            "daily": daily,
            "forecast": pd.DataFrame(),
            "metrics": None,
            "model_name": "Random Forest regression",
        }

    # Use an uninterrupted daily index; interpolate only short gaps (up to 3 days).
    series = daily.set_index("day")["value"].sort_index()
    full_index = pd.date_range(series.index.min(), series.index.max(), freq="D")
    series = series.reindex(full_index).interpolate(limit=3, limit_area="inside").dropna()
    if len(series) < 30:
        return {
            "status": f"Not enough usable daily observations after handling gaps ({len(series)} available).",
            "daily": daily,
            "forecast": pd.DataFrame(),
            "metrics": None,
            "model_name": "Random Forest regression",
        }

    frame = pd.DataFrame({"target": series})
    for lag in (1, 2, 3, 7, 14):
        frame[f"lag_{lag}"] = frame["target"].shift(lag)
    frame["rolling_mean_7"] = frame["target"].shift(1).rolling(7).mean()
    frame["rolling_mean_14"] = frame["target"].shift(1).rolling(14).mean()
    frame["day_of_week"] = frame.index.dayofweek
    frame["day_of_year"] = frame.index.dayofyear
    frame = frame.dropna()
    if len(frame) < 20:
        return {
            "status": "Not enough training rows remain after creating lag features.",
            "daily": daily,
            "forecast": pd.DataFrame(),
            "metrics": None,
            "model_name": "Random Forest regression",
        }

    features = [c for c in frame.columns if c != "target"]
    split = max(int(len(frame) * 0.8), len(frame) - 14)
    split = min(split, len(frame) - 5)
    train, test = frame.iloc[:split], frame.iloc[split:]

    model = RandomForestRegressor(
        n_estimators=250, max_depth=8, min_samples_leaf=2, random_state=42, n_jobs=-1
    )
    model.fit(train[features], train["target"])
    test_pred = model.predict(test[features])
    mae = float(mean_absolute_error(test["target"], test_pred))
    rmse = float(np.sqrt(mean_squared_error(test["target"], test_pred)))
    denom = np.maximum(np.abs(test["target"].to_numpy()), 1e-6)
    mape = float(np.mean(np.abs((test["target"].to_numpy() - test_pred) / denom)) * 100)
    metrics = {"MAE": mae, "RMSE": rmse, "MAPE": mape, "test_days": int(len(test))}

    # Refit on all available observations and forecast recursively.
    final_model = RandomForestRegressor(
        n_estimators=250, max_depth=8, min_samples_leaf=2, random_state=42, n_jobs=-1
    )
    final_model.fit(frame[features], frame["target"])
    history_values = list(series.astype(float).to_numpy())
    future_rows = []
    last_day = series.index.max()
    for step in range(1, max(1, min(int(horizon), 14)) + 1):
        next_day = last_day + pd.Timedelta(days=step)
        vals = np.asarray(history_values, dtype=float)
        row = {
            "lag_1": vals[-1],
            "lag_2": vals[-2],
            "lag_3": vals[-3],
            "lag_7": vals[-7],
            "lag_14": vals[-14],
            "rolling_mean_7": float(np.mean(vals[-7:])),
            "rolling_mean_14": float(np.mean(vals[-14:])),
            "day_of_week": next_day.dayofweek,
            "day_of_year": next_day.dayofyear,
        }
        prediction = float(final_model.predict(pd.DataFrame([row])[features])[0])
        future_rows.append({"day": next_day, "predicted_value": prediction})
        history_values.append(prediction)
    return {
        "status": "Forecast generated from collected observations.",
        "daily": daily,
        "forecast": pd.DataFrame(future_rows),
        "metrics": metrics,
        "model_name": "Random Forest regression",
    }


def forecast_pollutant(history: pd.DataFrame, pollutant: str, horizon: int = 7) -> dict:
    """Return forecast, chronological holdout metrics and a status message."""
    daily = _daily_series(history, pollutant)
    return forecast_from_daily(daily, pollutant, horizon=horizon)


def high_risk_locations(
    history: pd.DataFrame,
    pollutant: str,
    min_observations: int = 3,
    threshold: float | None = None,
) -> pd.DataFrame:
    """Rank stations by relative pollutant level and threshold-exceedance frequency."""
    cols = [
        "station_name", "locality", "latitude", "longitude", "avg_value",
        "max_value", "observations", "threshold", "exceedance_pct", "risk_score", "risk_level",
    ]
    if history is None or history.empty or "pollutant" not in history.columns:
        return pd.DataFrame(columns=cols)
    df = history.copy()
    df["pollutant"] = df["pollutant"].map(_canonical_pollutant)
    df = df[df["pollutant"] == _canonical_pollutant(pollutant)].copy()
    if df.empty:
        return pd.DataFrame(columns=cols)
    df["value"] = pd.to_numeric(df["value"], errors="coerce")
    df = df.dropna(subset=["value"])
    if df.empty:
        return pd.DataFrame(columns=cols)
    if "source" in df.columns:
        daily = df[df["source"].astype(str).str.contains("daily average", case=False, na=False)]
        if not daily.empty:
            df = daily
    for col in ("station_name", "locality"):
        if col not in df.columns:
            df[col] = "Unknown"
        df[col] = df[col].fillna("Unknown").astype(str)
    for col in ("latitude", "longitude"):
        if col not in df.columns:
            df[col] = np.nan
        df[col] = pd.to_numeric(df[col], errors="coerce")
    grouped = df.groupby(["station_name", "locality"], dropna=False).agg(
        avg_value=("value", "mean"),
        max_value=("value", "max"),
        observations=("value", "count"),
        latitude=("latitude", "mean"),
        longitude=("longitude", "mean"),
    ).reset_index()
    grouped = grouped[grouped["observations"] >= int(min_observations)].copy()
    if grouped.empty:
        return pd.DataFrame(columns=cols)
    if threshold is None:
        # Explicit relative screening: 75th percentile of station-level averages.
        threshold = float(grouped["avg_value"].quantile(0.75))
    threshold = float(threshold)
    df["_over_threshold"] = df["value"] > threshold
    exceed = df.groupby(["station_name", "locality"], dropna=False)["_over_threshold"].mean().mul(100)
    grouped["exceedance_pct"] = [
        float(exceed.get((r.station_name, r.locality), 0.0)) for r in grouped.itertuples()
    ]
    # Combine relative average rank and exceedance frequency; not an official health-risk index.
    avg_min, avg_max = grouped["avg_value"].min(), grouped["avg_value"].max()
    if avg_max > avg_min:
        grouped["_avg_score"] = (grouped["avg_value"] - avg_min) / (avg_max - avg_min) * 100
    else:
        grouped["_avg_score"] = 50.0
    grouped["risk_score"] = (0.65 * grouped["_avg_score"] + 0.35 * grouped["exceedance_pct"]).round(1)
    grouped["risk_level"] = np.select(
        [grouped["risk_score"] >= 70, grouped["risk_score"] >= 40],
        ["High (relative)", "Moderate (relative)"],
        default="Lower (relative)",
    )
    grouped["threshold"] = threshold
    return grouped.sort_values(["risk_score", "avg_value"], ascending=False)[cols].reset_index(drop=True)
