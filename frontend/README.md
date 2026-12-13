# AirScope Mumbai — React Frontend

React 18 + Vite analytical dashboard for the AirScope Mumbai Flask + DuckDB/Dask backend.

## Pages
- **Overview** (`/`)
- **Live geographic view** (`/live-map`)
- **Location comparison** (`/comparison`)
- **Latest readings** (`/readings`)
- **Historical lakehouse** (`/history`)
- **Air-quality forecasting** (`/forecast`)
- **High-risk locations** (`/risk`)

## Local Development

```powershell
cd frontend
npm install
npm run dev
```

Configure the backend URL (defaults to `http://127.0.0.1:5000`) via `frontend/.env`:

```env
VITE_API_URL=http://127.0.0.1:5000
```

## Production Build

```powershell
npm run build
```
