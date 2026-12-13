import React, { useCallback, useEffect, useState } from 'react';
import { TrendingUp } from 'lucide-react';
import { fmt, get } from '../api';
import { Card, Empty, PageHeader, PlotBox, Select, Stat, Table } from '../components/UI';
import { pageResultCache } from '../hooks/useAppData';

export default function Forecast({ boot }) {
  const choices = boot.analytics_pollutants?.length
    ? boot.analytics_pollutants
    : boot.pollutants || ['pm25'];
  const [poll, setPoll] = useState(() => (choices.includes('pm25') ? 'pm25' : choices[0] || 'pm25'));
  const [horizon, setHorizon] = useState('7');
  const key = `${poll}|${horizon}`;
  const [result, setResult] = useState(() => pageResultCache.forecast.get(key) || null);
  const [err, setErr] = useState('');
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    if (choices.length && !choices.includes(poll)) {
      setPoll(choices.includes('pm25') ? 'pm25' : choices[0]);
    }
  }, [choices.join('|'), poll]);

  const run = useCallback(
    async (force = false) => {
      const cacheKey = `${poll}|${horizon}`;
      if (!force && pageResultCache.forecast.has(cacheKey)) {
        setResult(pageResultCache.forecast.get(cacheKey));
        setErr('');
        return;
      }
      setBusy(true);
      setErr('');
      try {
        const r = await get('/analytics/forecast', { pollutant: poll, horizon });
        pageResultCache.forecast.set(cacheKey, r);
        setResult(r);
      } catch (e) {
        const msg =
          e.code === 'ECONNABORTED'
            ? 'Forecast timed out while training the model. Try again; the backend may still be processing.'
            : e.response?.data?.error ||
              `Could not reach the Flask API (${e.message || 'network error'}). Confirm the backend server is running.`;
        setErr(msg);
      } finally {
        setBusy(false);
      }
    },
    [poll, horizon]
  );

  useEffect(() => {
    const k = `${poll}|${horizon}`;
    if (pageResultCache.forecast.has(k)) {
      setResult(pageResultCache.forecast.get(k));
      setErr('');
    } else {
      run(false);
    }
  }, [poll, horizon, run]);

  const daily = result?.daily || [];
  const fc = result?.forecast || [];

  return (
    <>
      <PageHeader
        eyebrow="PREDICTIVE ANALYTICS"
        title="Air-quality forecasting"
        description="Exploratory daily forecasts from collected OpenAQ observations using a Random Forest regression model. Forecasts are estimates, not official AQI predictions or health advice."
      />
      <div className="filters-row">
        <Select label="Pollutant to forecast" value={poll} onChange={setPoll} options={choices} />
        <Select
          label="Forecast horizon"
          value={horizon}
          onChange={setHorizon}
          options={['3', '5', '7', '14'].map((v) => ({ value: v, label: `${v} days` }))}
        />
        <button className="btn btn-primary align-end" onClick={() => run(true)} disabled={busy}>
          <TrendingUp size={16} />
          {busy ? 'Calculating…' : 'Run forecast'}
        </button>
      </div>

      {busy && (
        <div className="alert alert-info">
          Calculating forecast from the historical warehouse. Cached results will be reused on subsequent visits.
        </div>
      )}
      {err && (
        <div className="alert alert-error">
          {err}
          <button className="btn btn-secondary btn-sm" onClick={() => run(true)}>
            Retry
          </button>
        </div>
      )}

      {result && (
        <>
          <div className={`alert ${fc.length ? 'alert-info' : 'alert-warn'}`}>{result.status}</div>
          {result.metrics && (
            <div className="stats-grid three">
              <Stat
                label="HOLDOUT MAE"
                value={fmt(result.metrics.MAE, 3)}
                detail="Mean absolute error in source units"
              />
              <Stat
                label="HOLDOUT RMSE"
                value={fmt(result.metrics.RMSE, 3)}
                detail="Penalizes larger errors"
              />
              <Stat
                label="HOLDOUT DAYS"
                value={fmt(result.metrics.test_days, 0)}
                detail="Chronological test window"
              />
            </div>
          )}
          <Card>
            <div className="card-heading">
              <div>
                <h3>Observed values and forecast</h3>
                <p>Daily historical values with recursive predictions for the selected horizon.</p>
              </div>
              <span className="badge badge-teal">{result.model_name || 'Forecast model'}</span>
            </div>
            {fc.length ? (
              <PlotBox
                data={[
                  {
                    type: 'scatter',
                    mode: 'lines',
                    x: daily.map((r) => String(r.day).slice(0, 10)),
                    y: daily.map((r) => r.value),
                    name: 'Observed daily average',
                    line: { color: '#57e3c2', width: 2 },
                  },
                  {
                    type: 'scatter',
                    mode: 'lines+markers',
                    x: fc.map((r) => String(r.day).slice(0, 10)),
                    y: fc.map((r) => r.predicted_value),
                    name: 'Forecast',
                    line: { color: '#f0b75e', width: 3, dash: 'dash' },
                    marker: { size: 7 },
                  },
                ]}
                layout={{
                  height: 440,
                  xaxis: { title: 'Date' },
                  yaxis: { title: 'Concentration (source unit)' },
                  legend: { orientation: 'h', y: 1.12 },
                }}
              />
            ) : (
              <Empty
                message={
                  result.status ||
                  'Forecast is unavailable until enough distinct daily observations are available.'
                }
              />
            )}
          </Card>
          <Card>
            <div className="card-heading">
              <h3>Forecast values</h3>
            </div>
            <Table
              rows={fc.map((r) => ({ ...r, day: String(r.day).slice(0, 10) }))}
              columns={[
                { key: 'day', label: 'Forecast date' },
                { key: 'predicted_value', label: 'Predicted concentration', render: (v) => fmt(v, 4) },
              ]}
            />
            <div className="note-strip">
              Model performance can be unreliable when historical data is sparse or irregular. Forecasts use only collected observations and are not official AQI predictions.
            </div>
          </Card>
        </>
      )}
    </>
  );
}
