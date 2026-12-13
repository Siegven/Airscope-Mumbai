import React from 'react';
import { CircleMarker, MapContainer, Popup, TileLayer } from 'react-leaflet';
import { fmt } from '../api';

export default function RiskMap({ rows }) {
  const points = rows.filter(
    (r) => Number.isFinite(Number(r.latitude)) && Number.isFinite(Number(r.longitude))
  );
  const center = points.length
    ? [
        points.reduce((s, r) => s + Number(r.latitude), 0) / points.length,
        points.reduce((s, r) => s + Number(r.longitude), 0) / points.length,
      ]
    : [19.076, 72.8777];

  return (
    <div className="leaflet-risk-map">
      <MapContainer center={center} zoom={10} scrollWheelZoom={true} className="leaflet-map">
        <TileLayer
          attribution='&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> contributors'
          url="https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png"
        />
        {points.map((r, i) => {
          const level = String(r.risk_level || '').toLowerCase();
          const color = level.startsWith('high')
            ? '#ed6b70'
            : level.startsWith('moderate')
              ? '#f0b75e'
              : '#57e3c2';
          const radius = Math.max(7, Math.min(18, 7 + Number(r.risk_score || 0) / 10));
          return (
            <CircleMarker
              key={`${r.station_name}-${r.locality}-${i}`}
              center={[Number(r.latitude), Number(r.longitude)]}
              radius={radius}
              pathOptions={{ color: '#f1f7f8', weight: 1.5, fillColor: color, fillOpacity: 0.88 }}
            >
              <Popup>
                <div className="risk-map-popup">
                  <strong>{r.station_name}</strong>
                  <br />
                  Relative level: {r.risk_level}
                  <br />
                  Risk score: {fmt(r.risk_score, 1)}
                  <br />
                  Average: {fmt(r.avg_value, 3)}
                  <br />
                  Maximum: {fmt(r.max_value, 3)}
                  <br />
                  Above threshold: {fmt(r.exceedance_pct, 1)}%
                </div>
              </Popup>
            </CircleMarker>
          );
        })}
      </MapContainer>
      <div className="map-legend">
        <span>
          <i className="legend-high" />
          High relative risk
        </span>
        <span>
          <i className="legend-mid" />
          Moderate relative risk
        </span>
        <span>
          <i className="legend-low" />
          Lower relative risk
        </span>
      </div>
    </div>
  );
}
