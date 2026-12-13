import axios from 'axios';

const rawOrigin = import.meta.env.VITE_API_URL;
export const API_BASE =
  rawOrigin === undefined
    ? 'http://127.0.0.1:5000/api'
    : `${String(rawOrigin).replace(/\/+$/, '')}/api`;

export const api = axios.create({ baseURL: API_BASE, timeout: 300000 });

export async function get(path, params = {}) {
  const { data } = await api.get(path, { params });
  return data;
}

export async function post(path, body = {}) {
  const { data } = await api.post(path, body);
  return data;
}

export function downloadUrl(path, params = {}) {
  const cleanPath = path.startsWith('/') ? path : `/${path}`;
  const query = new URLSearchParams();
  Object.entries(params).forEach(([k, v]) => {
    if (v !== undefined && v !== null && v !== '') {
      query.set(k, String(v));
    }
  });
  const qs = query.toString();
  return `${API_BASE}${cleanPath}${qs ? `?${qs}` : ''}`;
}

export const fmt = (v, digits = 2) =>
  v === null || v === undefined || Number.isNaN(Number(v))
    ? '—'
    : Number(v).toLocaleString(undefined, { maximumFractionDigits: digits });

export const label = (s) =>
  String(s || '')
    .replace(/pm25/gi, 'PM2.5')
    .replace(/pm10/gi, 'PM10')
    .replace(/so2/gi, 'SO₂')
    .replace(/no2/gi, 'NO₂')
    .replace(/co/gi, 'CO')
    .toUpperCase();

export const STREAM_URL = `${API_BASE}/stream`;

export async function controlStream(action, interval) {
  const body = { action };
  if (interval !== undefined) body.interval = interval;
  return post('/stream/control', body);
}

export async function getStreamStatus() {
  return get('/stream/status');
}
