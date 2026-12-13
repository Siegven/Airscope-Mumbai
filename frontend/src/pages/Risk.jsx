import React, { useCallback, useEffect, useState } from 'react';
import { Download, ShieldAlert } from 'lucide-react';
import { downloadUrl, fmt, get } from '../api';
import RiskMap from '../components/RiskMap';
import { Card, Empty, PageHeader, Select, Stat, Table } from '../components/UI';
import { pageResultCache } from '../hooks/useAppData';

export default function Risk({ boot }) {
  const choices = boot.analytics_pollutants?.length
    ? boot.analytics_pollutants
    : boot.pollutants || ['pm25'];
  const [poll, setPoll] = useState(() => (choices.includes('pm25') ? 'pm25' : choices[0] || 'pm25'));
  const [minObs, setMinObs] = useState('3');
  const [threshold, setThreshold] = useState('');
  const keyFor = (p0, m0, t0) => `${p0}|${m0}|${t0 === '' ? 'default' : t0}`;
  const [result, setResult] = useState(() => pageResultCache.risk.get(keyFor(poll, '3', '')) || null);
  const [err, setErr] = useState('');
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    if (choices.length && !choices.includes(poll)) {
      setPoll(choices.includes('pm25') ? 'pm25' : choices[0]);
    }
  }, [choices.join('|'), poll]);

  const run = useCallback(
    async (reset = false, force = false) => {
      const cacheKey = keyFor(poll, minObs, reset ? '' : threshold);
      if (!force && pageResultCache.risk.has(cacheKey)) {
        setResult(pageResultCache.risk.get(cacheKey));
        setErr('');
        return;
      }
      setBusy(true);
      setErr('');
      try {
        const params = { pollutant: poll, min_observations: minObs };
        if (!reset && threshold !== '') params.threshold = threshold;
        const r = await get('/analytics/risk', params);
        const actualKey = keyFor(poll, minObs, params.threshold === undefined ? '' : String(params.threshold));
        pageResultCache.risk.set(actualKey, r);
        setResult(r);
        if (reset || threshold === '') {
          setThreshold(r.default_threshold == null ? '' : String(r.default_threshold));
        }
      } catch (e) {
        setErr(
          e.response?.data?.error ||
            `High-risk analysis failed: ${e.message || 'API unavailable'}. Confirm Flask is running.`
        );
      } finally {
        setBusy(false);
      }
    },
    [poll, minObs, threshold]
  );

  useEffect(() => {
    const cached = pageResultCache.risk.get(keyFor(poll, minObs, ''));
    if (cached) {
      setResult(cached);
      setErr('');
      setThreshold(cached.default_threshold == null ? '' : String(cached.default_threshold));
    } else {
      run(true, false);
    }
  }, [poll, minObs]);

  const rows = result?.rows || [];

  return (
    <>
      <PageHeader
        eyebrow="RELATIVE RISK SCREENING"
        title="High-risk location analysis"
        description="Rank locations using recorded concentration and the frequency of readings above a screening threshold. This is a relative score, not an official AQI or medical risk classification."
        actions={
          <a
            className="btn btn-secondary"
            href={downloadUrl('/download/risk.csv', {
              pollutant: poll,
              min_observations: minObs,
              threshold,
            })}
          >
            <Download size={16} /> Export CSV
          </a>
        }
      />

      <div className="filters-row">
        <Select
          label="Pollutant for screening"
          value={poll}
          onChange={(v) => {
            setPoll(v);
            setThreshold('');
          }}
          options={choices}
        />
        <label className="field">
          <span>Minimum observations per location</span>
          <input
            type="number"
            min="1"
            max="100"
            value={minObs}
            onChange={(e) =>
              setMinObs(String(Math.max(1, Math.min(100, Number(e.target.value) || 1))))
            }
          />
        </label>
        <label className="field">
          <span>Screening threshold</span>
          <input
            type="number"
            step="any"
            value={threshold}
            onChange={(e) => setThreshold(e.target.value)}
          />
        </label>
        <button className="btn btn-primary align-end" onClick={() => run(false, true)} disabled={busy}>
          <ShieldAlert size={16} />
          {busy ? 'Calculating…' : 'Apply threshold'}
        </button>
      </div>

      {busy && (
        <div className="alert alert-info">
          Loading cached risk analysis or calculating it from the historical warehouse…
        </div>
      )}
      {err && (
        <div className="alert alert-error">
          {err}
          <button className="btn btn-secondary btn-sm" onClick={() => run(false, true)}>
            Retry
          </button>
        </div>
      )}

      {result && (
        <>
          {result.message && <div className="alert alert-warn">{result.message}</div>}
          <div className="stats-grid three">
            <Stat
              label="LOCATIONS RANKED"
              value={fmt(rows.length, 0)}
              detail="After minimum-observation filter"
            />
            <Stat
              label="SCREENING THRESHOLD"
              value={fmt(result.threshold ?? result.default_threshold, 3)}
              detail="Pollutant source units apply"
            />
            <Stat
              label="HIGH RELATIVE RISK"
              value={fmt(rows.filter((r) => String(r.risk_level).startsWith('High')).length, 0)}
              detail="Stations in highest relative band"
            />
          </div>

          <Card>
            <div className="card-heading">
              <div>
                <h3>Relative risk across locations</h3>
                <p>
                  Real OpenStreetMap road, coastline and place detail. Marker colour shows relative
                  screening level; click a marker for details.
                </p>
              </div>
            </div>
            {rows.some((r) => r.latitude != null && r.longitude != null) ? (
              <RiskMap rows={rows} />
            ) : (
              <Empty message="No locations with coordinates are available for mapping." />
            )}
          </Card>

          <Card>
            <div className="card-heading">
              <div>
                <h3>Locations ranked by relative screening score</h3>
                <p>Average concentration (65%) + threshold exceedance frequency (35%).</p>
              </div>
            </div>
            <Table
              rows={rows}
              columns={[
                { key: 'station_name', label: 'Station' },
                { key: 'locality', label: 'Locality' },
                { key: 'avg_value', label: 'Average', render: (v) => fmt(v, 3) },
                { key: 'max_value', label: 'Maximum', render: (v) => fmt(v, 3) },
                { key: 'observations', label: 'Observations' },
                { key: 'exceedance_pct', label: 'Above threshold %', render: (v) => `${fmt(v, 1)}%` },
                { key: 'risk_score', label: 'Risk score', render: (v) => <strong>{fmt(v, 1)}</strong> },
                {
                  key: 'risk_level',
                  label: 'Relative level',
                  render: (v) => (
                    <span
                      className={`risk-tag ${
                        String(v).startsWith('High')
                          ? 'risk-high'
                          : String(v).startsWith('Moderate')
                            ? 'risk-mid'
                            : 'risk-low'
                      }`}
                    >
                      {v}
                    </span>
                  ),
                },
              ]}
            />
            <div className="note-strip">
              Default threshold is the 75th percentile of station-average values. Compare stations only when units and time coverage are reasonably consistent.
            </div>
          </Card>
        </>
      )}
    </>
  );
}
