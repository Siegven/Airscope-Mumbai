import React from 'react';
import { ChevronRight, MapPinned } from 'lucide-react';
import { label } from '../api';
import LiveLeafletMap from '../components/LiveLeafletMap';
import { Card, Empty, PageHeader, Select, StreamTicker } from '../components/UI';

export default function LiveMap({
  boot,
  pollutant,
  setPollutant,
  streaming,
  streamCount,
  lastStreamedItem,
}) {
  const rows = (boot.live || []).filter(
    (r) =>
      String(r.pollutant).toLowerCase() === pollutant &&
      r.latitude != null &&
      r.longitude != null
  );

  return (
    <>
      <PageHeader
        eyebrow="LIVE OBSERVATIONS"
        title="Geographic view"
        description="Explore real-time streaming pollutant values across Mumbai on OpenStreetMap. Newly streamed sensor packets are highlighted in real time."
      />
      <StreamTicker
        streaming={streaming}
        lastStreamedItem={lastStreamedItem}
        streamCount={streamCount}
      />
      <div className="filters-row">
        <Select
          label="Pollutant"
          value={pollutant}
          onChange={setPollutant}
          options={boot.pollutants || ['pm25']}
        />
        <div className="freshness-note">
          <MapPinned size={16} />
          {rows.length} mapped readings
        </div>
      </div>
      <Card>
        <div className="card-heading">
          <div>
            <h3>{label(pollutant)} across Mumbai monitoring stations</h3>
            <p>
              Real OpenStreetMap street, bay and suburb detail. Marker size and colour represent
              concentration; white ring marks the latest streamed sensor.
            </p>
          </div>
          <a
            className="text-link"
            href="https://docs.openaq.org/resources/latest"
            target="_blank"
            rel="noreferrer"
          >
            Data source <ChevronRight size={15} />
          </a>
        </div>
        {rows.length ? (
          <LiveLeafletMap
            rows={rows}
            pollutant={pollutant}
            lastStreamedItem={lastStreamedItem}
            variant="full"
          />
        ) : (
          <Empty message="No geolocated observations available for this pollutant. Refresh data or update station metadata." />
        )}
      </Card>
      <div className="note-strip">
        Latest observations update dynamically as simulated telemetry packets arrive from Mumbai stations.
      </div>
    </>
  );
}
