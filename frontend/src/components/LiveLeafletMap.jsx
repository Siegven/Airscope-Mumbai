import React from 'react';
import { CircleMarker, MapContainer, Popup, TileLayer } from 'react-leaflet';
import { fmt, label } from '../api';

export default function LiveLeafletMap({
  rows,
  pollutant,
  lastStreamedItem,
  variant = 'full',
  onSelectStation,
}) {
  const points = rows.filter(
    (r) =>
      Number.isFinite(Number(r.latitude)) &&
      Number.isFinite(Number(r.longitude)) &&
      Number.isFinite(Number(r.value))
  );

  const values = points.map((r) => Number(r.value)).sort((a, b) => a - b);
  const lowCut = values.length ? values[Math.floor(values.length * 0.33)] : 0;
  const highCut = values.length ? values[Math.floor(values.length * 0.66)] : 0;

  const center = points.length
    ? [
        points.reduce((s, r) => s + Number(r.latitude), 0) / points.length,
        points.reduce((s, r) => s + Number(r.longitude), 0) / points.length,
      ]
    : [19.076, 72.8777];

  return (
    <div className={`leaflet-live-map ${variant}`}>
      <MapContainer center={center} zoom={variant === 'compact' ? 10 : 11} scrollWheelZoom={true} className="leaflet-map">
        <TileLayer
          attribution='&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> contributors'
          url="https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png"
        />
        {points.map((r, i) => {
          const val = Number(r.value);
          const color =
            val >= highCut && highCut > lowCut
              ? '#ed6b70'
              : val >= lowCut && highCut > lowCut
                ? '#f0b75e'
                : '#57e3c2';
          const isJustStreamed =
            lastStreamedItem && Number(lastStreamedItem.sensor_id) === Number(r.sensor_id);
          const radius = Math.max(7, Math.min(20, Math.sqrt(Math.abs(val || 1)) * 1.6));

          return (
            <CircleMarker
              key={`${r.sensor_id || r.station_id}-${i}`}
              center={[Number(r.latitude), Number(r.longitude)]}
              radius={isJustStreamed ? radius + 4 : radius}
              pathOptions={{
                color: isJustStreamed ? '#ffffff' : '#0b161e',
                weight: isJustStreamed ? 3 : 1.5,
                fillColor: color,
                fillOpacity: isJustStreamed ? 0.98 : 0.85,
              }}
              eventHandlers={
                onSelectStation
                  ? {
                      click: () => onSelectStation(r.station_name),
                    }
                  : undefined
              }
            >
              <Popup>
                <div className="risk-map-popup">
                  <strong>{r.station_name}</strong>
                  {r.locality ? (
                    <>
                      <br />
                      Locality: {r.locality}
                    </>
                  ) : null}
                  <br />
                  {label(pollutant)}: <strong>{fmt(r.value, 2)} {r.unit || ''}</strong>
                  <br />
                  Sensor ID: {r.sensor_id ?? '—'}
                  <br />
                  Observed: {r.datetime ? new Date(r.datetime).toLocaleString() : '—'}
                  {isJustStreamed ? (
                    <>
                      <br />
                      <em style={{ color: '#57e3c2' }}>● Latest live stream packet</em>
                    </>
                  ) : null}
                </div>
              </Popup>
            </CircleMarker>
          );
        })}
      </MapContainer>
      <div className="map-legend">
        <span>
          <i className="legend-low" />
          Lower third
        </span>
        <span>
          <i className="legend-mid" />
          Middle third
        </span>
        <span>
          <i className="legend-high" />
          Upper third
        </span>
      </div>
    </div>
  );
}
