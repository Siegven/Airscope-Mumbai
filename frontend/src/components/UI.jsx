import React from 'react';
import Plot from 'react-plotly.js';
import { Activity, Database, Radio } from 'lucide-react';
import { fmt, label } from '../api';

export const plotLayout = {
  paper_bgcolor: 'rgba(0,0,0,0)',
  plot_bgcolor: 'rgba(0,0,0,0)',
  font: { family: 'DM Sans, sans-serif', color: '#dce9ee' },
  margin: { l: 44, r: 24, t: 48, b: 50 },
  autosize: true,
};

export function PageHeader({ eyebrow, title, description, actions }) {
  return (
    <div className="page-header">
      <div>
        <div className="eyebrow">{eyebrow}</div>
        <h1>{title}</h1>
        <p>{description}</p>
      </div>
      {actions && <div className="page-actions">{actions}</div>}
    </div>
  );
}

export function Card({ children, className = '' }) {
  return <section className={`card ${className}`}>{children}</section>;
}

export function Stat({ label: lab, value, detail, icon: Icon }) {
  return (
    <div className="stat-card">
      <div className="stat-top">
        <span>{lab}</span>
        {Icon && <Icon size={17} />}
      </div>
      <div className="stat-value">{value ?? '—'}</div>
      <div className="stat-detail">{detail}</div>
    </div>
  );
}

export function Select({ label: lab, value, onChange, options }) {
  return (
    <label className="field">
      <span>{lab}</span>
      <select value={value} onChange={(e) => onChange(e.target.value)}>
        {options.map((o) => {
          const v = typeof o === 'string' ? o : o.value;
          const t = typeof o === 'string' ? label(o) : o.label;
          return (
            <option key={v} value={v}>
              {t}
            </option>
          );
        })}
      </select>
    </label>
  );
}

export function Empty({ message }) {
  return (
    <div className="empty-state">
      <Database size={25} />
      <strong>{message}</strong>
    </div>
  );
}

export function Table({ rows, columns, emptyText = 'No records available.' }) {
  return (
    <div className="table-wrap">
      {rows?.length ? (
        <table>
          <thead>
            <tr>
              {columns.map((c) => (
                <th key={c.key}>{c.label}</th>
              ))}
            </tr>
          </thead>
          <tbody>
            {rows.map((r, i) => (
              <tr key={r.sensor_id ? `${r.sensor_id}-${i}` : i} className={r._justUpdated ? 'row-flash' : ''}>
                {columns.map((c) => (
                  <td key={c.key}>
                    {c.render
                      ? c.render(r[c.key], r)
                      : r[c.key] === null || r[c.key] === undefined
                        ? '—'
                        : typeof r[c.key] === 'number'
                          ? fmt(r[c.key], 3)
                          : String(r[c.key])}
                  </td>
                ))}
              </tr>
            ))}
          </tbody>
        </table>
      ) : (
        <div className="empty-state">
          <Database size={25} />
          <strong>{emptyText}</strong>
        </div>
      )}
    </div>
  );
}

export function PlotBox({ data, layout = {}, config = {} }) {
  return (
    <div className="plot-wrap">
      <Plot
        data={data}
        layout={{ ...plotLayout, ...layout }}
        config={{
          responsive: true,
          displaylogo: false,
          modeBarButtonsToRemove: ['lasso2d', 'select2d'],
          ...config,
        }}
        useResizeHandler
        style={{ width: '100%', height: '100%' }}
      />
    </div>
  );
}

export function StatusBanner({ boot, streaming, streamCount, lastStreamedItem }) {
  return (
    <div className="status-banner">
      <div className="status-icon">
        <Activity size={20} />
      </div>
      <div className="status-copy">
        <strong>LIVE DATA STATUS</strong>
        <span>
          {streaming
            ? `SIMULATED REAL-TIME STREAM ACTIVE (${streamCount} events received)`
            : boot.api_status || (boot.live?.length ? 'SAVED SNAPSHOT AVAILABLE' : 'WAITING FOR FIRST FETCH')}
        </span>
        <small>
          {lastStreamedItem
            ? `Latest stream packet: ${lastStreamedItem.station_name} • ${label(lastStreamedItem.pollutant)}: ${fmt(lastStreamedItem.value)} ${lastStreamedItem.unit} at ${new Date(lastStreamedItem.datetime).toLocaleTimeString()}`
            : `Last API fetch: ${boot.last_fetch || 'Not fetched'} · Latest sensor observation: ${boot.latest_observation || 'No measurement timestamp available'}`}
        </small>
      </div>
      <div className="status-source">
        {streaming ? (
          <span style={{ color: '#57e3c2', fontWeight: 700 }}>● Streaming (SSE)</span>
        ) : (
          'OpenAQ API v3'
        )}
        <small>AR(1) Simulated Telemetry</small>
      </div>
    </div>
  );
}

export function StreamTicker({ streaming, lastStreamedItem, streamCount, messagePrefix = 'Incoming Telemetry Stream' }) {
  if (!streaming || !lastStreamedItem) return null;
  return (
    <div className="stream-ticker">
      <Radio size={15} style={{ color: '#57e3c2', flexShrink: 0 }} />
      <span>
        {messagePrefix}: <strong>{lastStreamedItem.station_name}</strong> reported{' '}
        <strong>
          {fmt(lastStreamedItem.value)} {lastStreamedItem.unit}
        </strong>{' '}
        for <strong>{label(lastStreamedItem.pollutant)}</strong> at{' '}
        {new Date(lastStreamedItem.datetime).toLocaleTimeString()} ({streamCount} packets received)
      </span>
    </div>
  );
}
