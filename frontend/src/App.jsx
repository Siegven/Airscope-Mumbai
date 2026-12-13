import React, { useEffect, useState } from 'react';
import { NavLink, Route, Routes, useLocation } from 'react-router-dom';
import {
  BarChart3,
  ChevronRight,
  Globe2,
  History as HistoryIcon,
  LayoutDashboard,
  Menu,
  Pause,
  Play,
  RefreshCw,
  ShieldAlert,
  Table2,
  TrendingUp,
  Wind,
  X,
} from 'lucide-react';
import { post } from './api';
import { useAppData } from './hooks/useAppData';
import Overview from './pages/Overview';
import LiveMap from './pages/LiveMap';
import Comparison from './pages/Comparison';
import Readings from './pages/Readings';
import History from './pages/History';
import Forecast from './pages/Forecast';
import Risk from './pages/Risk';

const NAV_ITEMS = [
  { to: '/', title: 'Overview', icon: LayoutDashboard },
  { to: '/live-map', title: 'Live geographic view', icon: Globe2 },
  { to: '/comparison', title: 'Location comparison', icon: BarChart3 },
  { to: '/readings', title: 'Latest readings', icon: Table2 },
  { to: '/history', title: 'Historical lakehouse', icon: HistoryIcon },
  { to: '/forecast', title: 'Air-quality forecasting', icon: TrendingUp },
  { to: '/risk', title: 'High-risk locations', icon: ShieldAlert },
];

export default function App() {
  const data = useAppData();
  const [selectedStation, setSelectedStation] = useState('');
  const [pollutant, setPollutant] = useState('pm25');
  const [mobileOpen, setMobileOpen] = useState(false);
  const loc = useLocation();

  useEffect(() => {
    if (data.boot.station_names.length && !selectedStation) {
      setSelectedStation(data.boot.station_names[0]);
    }
  }, [data.boot.station_names, selectedStation]);

  useEffect(() => {
    if (data.boot.pollutants.length && !data.boot.pollutants.includes(pollutant)) {
      setPollutant(data.boot.pollutants.includes('pm25') ? 'pm25' : data.boot.pollutants[0]);
    }
  }, [data.boot.pollutants, pollutant]);

  const refresh = async () => {
    try {
      const r = await post('/refresh', { max_locations: 44 });
      data.setBoot((b) => ({
        ...b,
        live: r.live,
        last_fetch: r.last_fetch,
        api_status: 'API FETCH SUCCEEDED THIS SESSION',
        data_stats: r.data_stats,
      }));
      alert(
        `${r.message}\nAdded ${r.ingest?.new_records ?? 0} new historical records; ${r.ingest?.duplicates_removed ?? 0} repeated records removed.`
      );
    } catch (e) {
      alert(e.response?.data?.error || 'Refresh failed. Check the API key and backend terminal.');
    }
  };

  const context = {
    ...data,
    selectedStation,
    setSelectedStation,
    pollutant,
    setPollutant,
    refresh,
  };

  return (
    <div className="app-shell">
      <aside className={`sidebar ${mobileOpen ? 'open' : ''}`}>
        <div className="brand">
          <div className="brand-mark">
            <Wind size={23} />
          </div>
          <div>
            <div className="brand-name">
              AirScope <span>Mumbai</span>
            </div>
            <div className="brand-sub">ENVIRONMENTAL INTELLIGENCE</div>
          </div>
          <button className="icon-btn mobile-close" onClick={() => setMobileOpen(false)}>
            <X />
          </button>
        </div>

        <div className="side-label">WORKSPACE</div>
        <nav>
          {NAV_ITEMS.map((n) => {
            const Icon = n.icon;
            return (
              <NavLink
                end={n.to === '/'}
                key={n.to}
                to={n.to}
                onClick={() => setMobileOpen(false)}
                className={({ isActive }) => `nav-item ${isActive ? 'active' : ''}`}
              >
                <Icon size={18} />
                <span>{n.title}</span>
                {loc.pathname === n.to && <ChevronRight size={15} className="nav-chevron" />}
              </NavLink>
            );
          })}
        </nav>

        <div className="sidebar-bottom">
          <div className="source-chip">
            <span className={`dot ${data.streaming ? '' : 'muted-dot'}`} />
            <div>
              <strong>{data.streaming ? 'Live Stream: Streaming' : 'Stream Paused'}</strong>
              <small>{data.streamCount} events received</small>
            </div>
          </div>
          <div className="sidebar-foot">
            Local analytics workspace
            <br />
            Dask · DuckDB · Parquet
          </div>
        </div>
      </aside>

      <main className="main-area">
        <header className="topbar">
          <button className="icon-btn mobile-menu" onClick={() => setMobileOpen(true)}>
            <Menu />
          </button>
          <div className="crumb">
            AirScope <span>/</span> {NAV_ITEMS.find((n) => n.to === loc.pathname)?.title || 'Analytics'}
          </div>
          <div className="top-actions">
            <div
              className={`stream-pill ${data.streaming ? '' : 'paused'}`}
              title="Simulated AR(1) Telemetry Stream status"
            >
              <span className={`stream-pulse-dot ${data.streaming ? '' : 'paused'}`} />
              <span>{data.streaming ? 'STREAMING LIVE' : 'STREAM PAUSED'}</span>
              <span className="stream-counter">{data.streamCount} events</span>
            </div>
            <button
              className="stream-toggle-btn"
              onClick={data.toggleStreaming}
              title={data.streaming ? 'Pause real-time stream' : 'Resume real-time stream'}
            >
              {data.streaming ? (
                <>
                  <Pause size={13} /> Pause
                </>
              ) : (
                <>
                  <Play size={13} /> Resume
                </>
              )}
            </button>
            <button className="btn btn-primary btn-sm" onClick={refresh} disabled={data.loading}>
              <RefreshCw size={15} /> Fetch latest data
            </button>
          </div>
        </header>

        <div className="page-wrap">
          {data.error && (
            <div className="alert alert-error">
              {data.error}
              <button className="btn btn-secondary btn-sm" onClick={data.reload}>
                Retry
              </button>
            </div>
          )}
          {data.loading && (
            <div className="loading-line">
              <span /> Loading AirScope workspace…
            </div>
          )}
          <Routes>
            <Route path="/" element={<Overview {...context} />} />
            <Route path="/live-map" element={<LiveMap {...context} />} />
            <Route path="/comparison" element={<Comparison {...context} />} />
            <Route path="/readings" element={<Readings {...context} />} />
            <Route path="/history" element={<History {...context} />} />
            <Route path="/forecast" element={<Forecast {...context} />} />
            <Route path="/risk" element={<Risk {...context} />} />
          </Routes>
          <footer className="footer">
            AirScope Mumbai <span>•</span> Simulated AR(1) Stream + OpenAQ API v3{' '}
            <span>•</span> Indicative analytics, not an official AQI service
          </footer>
        </div>
      </main>
    </div>
  );
}
