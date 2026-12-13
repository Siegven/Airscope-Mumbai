import React, { useCallback, useEffect, useState } from 'react';
import { CalendarRange, CheckCircle2, Database, Download, HardDrive, RefreshCw } from 'lucide-react';
import { downloadUrl, fmt, get, label } from '../api';
import { Card, Empty, PageHeader, PlotBox, Select, Stat, Table } from '../components/UI';
import { pageResultCache } from '../hooks/useAppData';

export default function History({ boot }) {
  const choices = boot.analytics_pollutants?.length
    ? boot.analytics_pollutants
    : boot.pollutants || ['pm25'];
  const [poll, setPoll] = useState(() => (choices.includes('pm25') ? 'pm25' : choices[0] || 'pm25'));
  const [summary, setSummary] = useState(() => pageResultCache.historySummary);
  const [pollData, setPollData] = useState(() => pageResultCache.historyByPollutant.get(poll) || null);
  const [busy, setBusy] = useState(false);
  const [err, setErr] = useState('');

  useEffect(() => {
    if (choices.length && !choices.includes(poll)) {
      setPoll(choices.includes('pm25') ? 'pm25' : choices[0]);
    }
  }, [choices.join('|'), poll]);

  const loadSummary = useCallback(async (force = false) => {
    if (!force && pageResultCache.historySummary) {
      setSummary(pageResultCache.historySummary);
      return;
    }
    try {
      const s = await get('/analytics/summary');
      pageResultCache.historySummary = s;
      setSummary(s);
    } catch (e) {
      setErr(e.response?.data?.error || 'Could not load Parquet warehouse summary from DuckDB.');
    }
  }, []);

  const loadPollutant = useCallback(
    async (force = false) => {
      if (!force && pageResultCache.historyByPollutant.has(poll)) {
        setPollData(pageResultCache.historyByPollutant.get(poll));
        setErr('');
        return;
      }
      setBusy(true);
      setErr('');
      try {
        const [trendRes, hotspotsRes] = await Promise.all([
          get('/analytics/trend', { pollutant: poll }),
          get('/analytics/hotspots', { pollutant: poll }),
        ]);
        const next = {
          trend: trendRes.rows || [],
          hotspots: hotspotsRes.rows || [],
        };
        pageResultCache.historyByPollutant.set(poll, next);
        setPollData(next);
      } catch (e) {
        setErr(
          e.response?.data?.error ||
            `Failed to query historical analytics for ${label(poll)}.`
        );
      } finally {
        setBusy(false);
      }
    },
    [poll]
  );

  useEffect(() => {
    loadSummary(false);
  }, [loadSummary]);

  useEffect(() => {
    loadPollutant(false);
  }, [loadPollutant]);

  const stats = summary?.stats || {};
  const quality = summary?.quality || {};
  const trend = pollData?.trend || [];
  const hotspots = pollData?.hotspots || [];
  const sizeMb = stats.bytes ? (Number(stats.bytes) / (1024 * 1024)).toFixed(2) : '0.00';

  return (
    <>
      <PageHeader
        eyebrow="PARQUET LAKEHOUSE / DUCKDB SQL"
        title="Historical lakehouse"
        description="Inspect multi-year OpenAQ observations stored in date-partitioned Apache Parquet files, aggregated directly via in-memory DuckDB SQL."
        actions={
          <a className="btn btn-secondary" href={downloadUrl('/download/history.csv')}>
            <Download size={16} /> Export full CSV
          </a>
        }
      />

      {err && (
        <div className="alert alert-error">
          {err}
          <button
            className="btn btn-secondary btn-sm"
            onClick={() => {
              loadSummary(true);
              loadPollutant(true);
            }}
          >
            Retry
          </button>
        </div>
      )}

      <div className="stats-grid four">
        <Stat
          label="WAREHOUSE RECORDS"
          value={fmt(stats.records || 0, 0)}
          detail={`${fmt(stats.stations || 0, 0)} stations · ${fmt(stats.sensors || 0, 0)} sensors`}
          icon={Database}
        />
        <Stat
          label="PARQUET PARTITIONS"
          value={fmt(stats.file_count || 0, 0)}
          detail={`${sizeMb} MB Snappy-compressed`}
          icon={HardDrive}
        />
        <Stat
          label="COVERAGE WINDOW"
          value={stats.first_date ? String(stats.first_date).slice(0, 10) : '—'}
          detail={`Through ${stats.last_date ? String(stats.last_date).slice(0, 10) : '—'}`}
          icon={CalendarRange}
        />
        <Stat
          label="DUPLICATE KEYS"
          value={fmt(quality.duplicate_keys ?? 0, 0)}
          detail={`Null values: ${fmt(quality.missing_values ?? 0, 0)} · Missing coords: ${fmt(quality.missing_coordinates ?? 0, 0)}`}
          icon={CheckCircle2}
        />
      </div>

      {summary && (
        <div className="coverage-row">
          <span>
            <strong>Warehouse source:</strong> {summary.warehouse_source}
          </span>
          <span>
            <strong>Canonical pollutants:</strong> {(summary.pollutants || []).length}
          </span>
          <span>
            <strong>Rows audited:</strong> {fmt(quality.rows_processed || 0, 0)}
          </span>
        </div>
      )}

      <div className="filters-row">
        <Select label="Pollutant" value={poll} onChange={setPoll} options={choices} />
        <button
          className="btn btn-secondary align-end"
          onClick={() => {
            loadSummary(true);
            loadPollutant(true);
          }}
          disabled={busy}
        >
          <RefreshCw size={15} /> {busy ? 'Querying DuckDB…' : 'Refresh DuckDB'}
        </button>
      </div>

      <Card>
        <div className="card-heading">
          <div>
            <h3>Long-term daily trend ({label(poll)})</h3>
            <p>
              Daily mean and daily peak concentration across Mumbai stations, computed directly over
              Parquet partitions by DuckDB.
            </p>
          </div>
          <span className="badge badge-teal">{fmt(trend.length, 0)} days</span>
        </div>
        {trend.length ? (
          <PlotBox
            data={[
              {
                type: 'scatter',
                mode: 'lines',
                x: trend.map((r) => String(r.day).slice(0, 10)),
                y: trend.map((r) => r.max_value),
                name: 'Daily max',
                line: { color: 'rgba(240, 183, 94, 0.45)', width: 1.2 },
              },
              {
                type: 'scatter',
                mode: 'lines',
                x: trend.map((r) => String(r.day).slice(0, 10)),
                y: trend.map((r) => r.avg_value),
                name: 'Daily mean',
                line: { color: '#57e3c2', width: 2.2 },
              },
            ]}
            layout={{
              height: 410,
              xaxis: { title: 'Observation date' },
              yaxis: { title: `${label(poll)} (source units)` },
              legend: { orientation: 'h', y: 1.12 },
            }}
          />
        ) : (
          <Empty message="No historical daily trend rows found for this pollutant." />
        )}
      </Card>

      <div className="history-grid">
        <Card>
          <div className="card-heading">
            <div>
              <h3>Top station hotspots ({label(poll)})</h3>
              <p>Top 20 Mumbai stations ranked by long-term mean concentration.</p>
            </div>
          </div>
          {hotspots.length ? (
            <PlotBox
              data={[
                {
                  type: 'bar',
                  orientation: 'h',
                  y: [...hotspots].reverse().map((r) => r.station_name),
                  x: [...hotspots].reverse().map((r) => r.avg_value),
                  marker: {
                    color: [...hotspots].reverse().map((r) => r.avg_value),
                    colorscale: [
                      [0, '#57e3c2'],
                      [0.5, '#f0b75e'],
                      [1, '#ed6b70'],
                    ],
                  },
                  hovertemplate: '%{y}<br>Mean: %{x:.2f}<extra></extra>',
                },
              ]}
              layout={{
                height: 460,
                margin: { l: 170, r: 24, t: 20, b: 44 },
                xaxis: { title: `Mean ${label(poll)}` },
              }}
            />
          ) : (
            <Empty message="No station hotspot data available for this pollutant." />
          )}
        </Card>

        <Card>
          <div className="card-heading">
            <div>
              <h3>Hotspot summary table</h3>
              <p>Observation counts and latest recorded date per station.</p>
            </div>
          </div>
          <Table
            rows={hotspots.map((r) => ({
              ...r,
              last_observed: r.last_observed ? String(r.last_observed).slice(0, 10) : '—',
            }))}
            columns={[
              { key: 'station_name', label: 'Station' },
              { key: 'avg_value', label: 'Mean', render: (v) => fmt(v, 2) },
              { key: 'records', label: 'Records', render: (v) => fmt(v, 0) },
              { key: 'last_observed', label: 'Last observed' },
            ]}
          />
        </Card>
      </div>
    </>
  );
}
