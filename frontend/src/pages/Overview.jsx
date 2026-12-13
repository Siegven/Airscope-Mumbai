import React, { useEffect, useState } from 'react';
import { NavLink } from 'react-router-dom';
import {
  Activity,
  AirVent,
  BarChart3,
  ChevronRight,
  Clock3,
  Database,
  Globe2,
  History,
  MapPinned,
  RefreshCw,
  ShieldAlert,
  TrendingUp,
} from 'lucide-react';
import { fmt, get, label } from '../api';
import LiveLeafletMap from '../components/LiveLeafletMap';
import { Card, Empty, PageHeader, Select, Stat, StatusBanner } from '../components/UI';

const FEATURES = [
  { to: '/live-map', icon: Globe2, title: 'Geographic view', desc: 'Explore live sensor readings on OpenStreetMap.' },
  { to: '/comparison', icon: BarChart3, title: 'Location comparison', desc: 'Compare reported values across stations.' },
  { to: '/history', icon: History, title: 'Historical lakehouse', desc: 'Query multi-year DuckDB trends & quality checks.' },
  { to: '/forecast', icon: TrendingUp, title: 'Forecasting', desc: 'Explore Random Forest daily estimates.' },
  { to: '/risk', icon: ShieldAlert, title: 'High-risk locations', desc: 'Rank stations using relative screening scores.' },
];

export default function Overview({
  boot,
  selectedStation,
  setSelectedStation,
  pollutant,
  setPollutant,
  refresh,
  streaming,
  streamCount,
  lastStreamedItem,
}) {
  const live = boot.live || [];
  const view = live.filter((r) => String(r.pollutant).toLowerCase() === pollutant);
  const focus = view
    .filter((r) => r.station_name === selectedStation)
    .sort((a, b) => new Date(a.datetime) - new Date(b.datetime));
  const latest = focus.at(-1);
  const stationCount = new Set(live.map((r) => r.station_id)).size;
  const stats = boot.data_stats || {};
  const [assessment, setAssessment] = useState(null);

  useEffect(() => {
    let active = true;
    if (!latest) {
      setAssessment(null);
      return;
    }
    get('/assessment', { pollutant, value: latest.value, unit: latest.unit || '' })
      .then((r) => {
        if (active) setAssessment(r);
      })
      .catch(() => {
        if (active) {
          setAssessment({
            category: 'Not assessed',
            reading_label: `${fmt(latest.value)} ${latest.unit || ''}`,
            color: '#9eb2bd',
            advice: 'Assessment is temporarily unavailable. This single reading is not an official AQI.',
          });
        }
      });
    return () => {
      active = false;
    };
  }, [pollutant, latest?.value, latest?.unit, latest?.datetime]);

  return (
    <>
      <PageHeader
        eyebrow="LIVE MONITORING / MUMBAI REGION"
        title={
          <>
            Air quality, <em>in focus.</em>
          </>
        }
        description="Monitor simulated real-time sensor readings, explore historical OpenAQ patterns, and identify locations that may need attention."
        actions={
          <button className="btn btn-primary" onClick={refresh}>
            <RefreshCw size={16} /> Refresh observations
          </button>
        }
      />

      <StatusBanner
        boot={boot}
        streaming={streaming}
        streamCount={streamCount}
        lastStreamedItem={lastStreamedItem}
      />

      <div className="filters-row">
        <Select
          label="Focus location"
          value={selectedStation || ''}
          onChange={setSelectedStation}
          options={boot.station_names?.length ? boot.station_names : ['All locations']}
        />
        <Select
          label="Pollutant"
          value={pollutant}
          onChange={setPollutant}
          options={boot.pollutants || ['pm25']}
        />
        <div className="freshness-note">
          <Clock3 size={16} /> Click any map marker to focus that station.
        </div>
      </div>

      <div className="stats-grid four">
        <Stat
          label="LIVE SENSOR READINGS"
          value={fmt(live.length, 0)}
          detail="Active sensor snapshot count"
          icon={Activity}
        />
        <Stat
          label="LOCATIONS WITH DATA"
          value={fmt(stationCount, 0)}
          detail="Unique station locations"
          icon={MapPinned}
        />
        <Stat
          label="SELECTED POLLUTANT"
          value={label(pollutant)}
          detail="Change the filter above"
          icon={AirVent}
        />
        <Stat
          label="STORED RECORDS"
          value={fmt(stats.records || 0, 0)}
          detail="Historical OpenAQ Parquet warehouse"
          icon={Database}
        />
      </div>

      <div className="overview-grid">
        <Card>
          <div className="card-heading">
            <div>
              <span className="eyebrow">GEOGRAPHIC SNAPSHOT</span>
              <h3>Pollution across checked locations</h3>
            </div>
            <NavLink to="/live-map" className="text-link">
              Explore full map <ChevronRight size={15} />
            </NavLink>
          </div>
          {view.length ? (
            <LiveLeafletMap
              rows={view}
              pollutant={pollutant}
              lastStreamedItem={lastStreamedItem}
              variant="compact"
              onSelectStation={setSelectedStation}
            />
          ) : (
            <Empty message="No readings for this pollutant. Fetch latest data to populate the map." />
          )}
        </Card>

        <Card>
          <div className="card-heading">
            <div>
              <span className="eyebrow">FOCUS LOCATION</span>
              <h3>{selectedStation || 'Select a location'}</h3>
            </div>
            <span className="badge badge-teal">{latest ? 'Latest reading' : 'No reading'}</span>
          </div>
          {latest ? (
            <>
              <div className="reading-number">
                {fmt(latest.value)} <small>{latest.unit}</small>
              </div>
              <div className="reading-meta">
                <span>
                  <Clock3 size={14} /> {new Date(latest.datetime).toLocaleString()}
                </span>
                <span>
                  <Activity size={14} /> {new Set(focus.map((x) => x.sensor_id)).size} sensor(s)
                </span>
              </div>
              <div
                className="insight-box"
                style={{ borderLeft: `5px solid ${assessment?.color || '#47616c'}` }}
              >
                <strong>WHAT THIS MEANS FOR YOUR SELECTED LOCATION</strong>
                {assessment ? (
                  <>
                    <div
                      style={{
                        display: 'flex',
                        alignItems: 'baseline',
                        gap: 12,
                        flexWrap: 'wrap',
                        marginTop: 10,
                      }}
                    >
                      <strong style={{ fontSize: 26, color: assessment.color }}>
                        {assessment.category}
                      </strong>
                      <span>{assessment.reading_label}</span>
                    </div>
                    <p>{assessment.advice}</p>
                  </>
                ) : (
                  <p>Calculating an indicative concentration band…</p>
                )}
              </div>
            </>
          ) : (
            <Empty message="No latest reading is available for this location and pollutant." />
          )}
          <div className="quick-links">
            <NavLink to="/history">
              View historical trends <ChevronRight size={15} />
            </NavLink>
            <NavLink to="/forecast">
              View forecast <ChevronRight size={15} />
            </NavLink>
            <NavLink to="/risk">
              Explore high-risk locations <ChevronRight size={15} />
            </NavLink>
          </div>
        </Card>
      </div>

      <div className="section-title">
        <div>
          <span className="eyebrow">EXPLORE THE WORKSPACE</span>
          <h2>Analytics, organized around your workflow</h2>
        </div>
      </div>

      <div className="feature-grid">
        {FEATURES.map((f) => (
          <NavLink className="feature-card" to={f.to} key={f.to}>
            <div className="feature-icon">
              <f.icon size={19} />
            </div>
            <strong>{f.title}</strong>
            <p>{f.desc}</p>
            <ChevronRight size={16} className="feature-arrow" />
          </NavLink>
        ))}
      </div>
    </>
  );
}
