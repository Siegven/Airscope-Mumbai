import React from 'react';
import { Download } from 'lucide-react';
import { downloadUrl, label } from '../api';
import { Card, Empty, PageHeader, PlotBox, Select, Table } from '../components/UI';

export default function Comparison({ boot, pollutant, setPollutant }) {
  const rows = (boot.live || []).filter(
    (r) => String(r.pollutant).toLowerCase() === pollutant && Number.isFinite(Number(r.value))
  );

  const summary = Object.values(
    rows.reduce((acc, r) => {
      const k = r.station_name || 'Unknown';
      acc[k] ??= {
        station_name: k,
        readings: 0,
        mean_value: 0,
        latest_time: r.datetime,
        latitude: r.latitude,
        longitude: r.longitude,
        _sum: 0,
      };
      acc[k].readings++;
      acc[k]._sum += Number(r.value);
      if (new Date(r.datetime) > new Date(acc[k].latest_time)) {
        acc[k].latest_time = r.datetime;
      }
      return acc;
    }, {})
  )
    .map((r) => ({ ...r, mean_value: r._sum / r.readings }))
    .sort((a, b) => b.mean_value - a.mean_value);

  return (
    <>
      <PageHeader
        eyebrow="STATION-LEVEL EXPLORATION"
        title="Location comparison"
        description="Compare the current snapshot across stations. Values may have different observation timestamps and are not official AQI values."
      />
      <div className="filters-row">
        <Select
          label="Pollutant"
          value={pollutant}
          onChange={setPollutant}
          options={boot.pollutants || ['pm25']}
        />
        <div className="freshness-note">{summary.length} stations with values</div>
      </div>
      <Card>
        <div className="card-heading">
          <div>
            <h3>Highest reported values</h3>
            <p>Stations sorted by their mean of available latest readings.</p>
          </div>
        </div>
        {summary.length ? (
          <PlotBox
            data={[
              {
                type: 'bar',
                x: summary.slice(0, 25).map((r) => r.station_name),
                y: summary.slice(0, 25).map((r) => r.mean_value),
                marker: {
                  color: summary.slice(0, 25).map((r) => r.mean_value),
                  colorscale: [
                    [0, '#57e3c2'],
                    [0.5, '#ffd166'],
                    [1, '#e84f72'],
                  ],
                },
                hovertemplate: '%{x}<br>Value: %{y:.3f}<extra></extra>',
              },
            ]}
            layout={{
              height: 440,
              xaxis: { tickangle: -40, title: 'Station' },
              yaxis: { title: `${label(pollutant)} reported value` },
            }}
          />
        ) : (
          <Empty message="No values available to compare." />
        )}
      </Card>
      <Card>
        <div className="card-heading">
          <h3>Station summary</h3>
          <a className="text-link" href={downloadUrl('/download/latest.csv', { pollutant })}>
            Export CSV <Download size={15} />
          </a>
        </div>
        <Table
          rows={summary}
          columns={[
            { key: 'station_name', label: 'Station' },
            { key: 'readings', label: 'Readings' },
            { key: 'mean_value', label: 'Mean value' },
            { key: 'latest_time', label: 'Latest sensor time' },
            { key: 'latitude', label: 'Latitude' },
            { key: 'longitude', label: 'Longitude' },
          ]}
        />
      </Card>
    </>
  );
}
