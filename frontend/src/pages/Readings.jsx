import React, { useState } from 'react';
import { Download } from 'lucide-react';
import { downloadUrl, fmt, label } from '../api';
import { Card, PageHeader, Select, StreamTicker, Table } from '../components/UI';

export default function Readings({
  boot,
  pollutant,
  setPollutant,
  streaming,
  streamCount,
  lastStreamedItem,
}) {
  const [search, setSearch] = useState('');
  const rows = (boot.live || [])
    .filter(
      (r) =>
        String(r.pollutant).toLowerCase() === pollutant &&
        `${r.station_name} ${r.locality} ${r.sensor_id}`
          .toLowerCase()
          .includes(search.toLowerCase())
    )
    .sort((a, b) => new Date(b.datetime) - new Date(a.datetime));

  return (
    <>
      <PageHeader
        eyebrow="RAW SENSOR SNAPSHOT"
        title="Latest readings"
        description="Search and inspect raw observations returned by OpenAQ and the live telemetry stream. Export the selected pollutant's snapshot for further analysis."
        actions={
          <a className="btn btn-secondary" href={downloadUrl('/download/latest.csv', { pollutant })}>
            <Download size={16} /> Export CSV
          </a>
        }
      />
      <StreamTicker
        streaming={streaming}
        lastStreamedItem={lastStreamedItem}
        streamCount={streamCount}
        messagePrefix="Real-Time Stream Active"
      />
      <div className="filters-row">
        <Select
          label="Pollutant"
          value={pollutant}
          onChange={setPollutant}
          options={boot.pollutants || ['pm25']}
        />
        <label className="field">
          <span>Search stations</span>
          <input
            placeholder="Search by station, locality or sensor ID…"
            value={search}
            onChange={(e) => setSearch(e.target.value)}
          />
        </label>
        <div className="freshness-note">{rows.length} rows</div>
      </div>
      <Card>
        <Table
          rows={rows}
          columns={[
            { key: 'datetime', label: 'Observation time' },
            { key: 'station_name', label: 'Station' },
            { key: 'locality', label: 'Locality' },
            { key: 'pollutant', label: 'Pollutant', render: (v) => label(v) },
            { key: 'value', label: 'Value', render: (v) => fmt(v, 4) },
            { key: 'unit', label: 'Unit' },
            { key: 'sensor_id', label: 'Sensor ID' },
            { key: 'latitude', label: 'Latitude' },
            { key: 'longitude', label: 'Longitude' },
          ]}
          emptyText="No readings match your filters."
        />
      </Card>
      <div className="note-strip">
        Fetch time is when the dashboard requested data. Live stream records update the table continuously without page reload.
      </div>
    </>
  );
}
