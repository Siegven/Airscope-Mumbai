import { useCallback, useEffect, useState } from 'react';
import { controlStream, get, STREAM_URL } from '../api';

export const pageResultCache = {
  forecast: new Map(),
  risk: new Map(),
  historySummary: null,
  historyByPollutant: new Map(),
};

const EMPTY_BOOT = {
  stations: [],
  station_names: [],
  pollutants: ['pm25'],
  live: [],
  api_key_configured: false,
  last_fetch: 'Not fetched',
  latest_observation: '—',
  data_stats: {},
};

export function useAppData() {
  const [boot, setBoot] = useState(EMPTY_BOOT);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState('');
  const [streaming, setStreaming] = useState(true);
  const [streamCount, setStreamCount] = useState(0);
  const [lastStreamedItem, setLastStreamedItem] = useState(null);

  const reload = useCallback(async () => {
    setLoading(true);
    try {
      const data = await get('/bootstrap');
      setBoot(data);
      setError('');
    } catch (e) {
      setError(
        e.response?.data?.error ||
          'Cannot connect to the AirScope API. Start the backend server first.'
      );
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    reload();
  }, [reload]);

  useEffect(() => {
    if (!streaming) return;
    let es = null;
    try {
      es = new EventSource(STREAM_URL);
      es.onmessage = (event) => {
        try {
          const payload = JSON.parse(event.data);
          if (payload.type === 'reading' && payload.data) {
            const r = payload.data;
            setLastStreamedItem(r);
            setStreamCount((c) => c + 1);
            setBoot((prev) => {
              const live = prev.live ? [...prev.live] : [];
              const idx = live.findIndex((x) => Number(x.sensor_id) === Number(r.sensor_id));
              if (idx >= 0) {
                live[idx] = { ...live[idx], ...r, _justUpdated: true };
              } else {
                live.unshift({ ...r, _justUpdated: true });
              }
              return {
                ...prev,
                live,
                latest_observation: `${new Date(r.datetime).toLocaleTimeString()} (live stream)`,
                api_status: 'REAL-TIME TELEMETRY STREAM ACTIVE',
              };
            });
          }
        } catch {
          // Ignore keepalive heartbeats
        }
      };
      es.onerror = () => {
        // EventSource handles reconnection automatically
      };
    } catch (e) {
      console.warn('SSE stream error:', e);
    }
    return () => {
      if (es) es.close();
    };
  }, [streaming]);

  const toggleStreaming = useCallback(async () => {
    const nextState = !streaming;
    setStreaming(nextState);
    try {
      await controlStream(nextState ? 'resume' : 'pause');
    } catch (err) {
      console.warn('Could not update stream control state on backend:', err);
    }
  }, [streaming]);

  return {
    boot,
    setBoot,
    loading,
    error,
    reload,
    streaming,
    streamCount,
    lastStreamedItem,
    toggleStreaming,
  };
}
