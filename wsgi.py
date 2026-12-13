"""Production WSGI entrypoint for AirScope Mumbai using Waitress.

Waitress runs as a single multi-threaded process, keeping the in-process
StreamEngine SSE broadcaster and subscriber queues consistent.
"""
from __future__ import annotations

import os
import threading

from api import app, cached_analytics, _bootstrap_warehouse_meta


def _warm_warehouse_cache() -> None:
    try:
        cached_analytics(("bootstrap_meta",), _bootstrap_warehouse_meta)
    except Exception:
        pass


def main() -> None:
    host = os.getenv("HOST", "0.0.0.0")
    port = int(os.getenv("PORT", "5000"))
    threads = int(os.getenv("WSGI_THREADS", "16"))
    threading.Thread(target=_warm_warehouse_cache, daemon=True, name="WarehouseWarmup").start()
    try:
        from waitress import serve

        print(f"Serving AirScope Mumbai API via Waitress on http://{host}:{port} (threads={threads})")
        serve(app, host=host, port=port, threads=threads)
    except ImportError:
        print("waitress not installed; falling back to Flask dev server. Run: pip install -r requirements.txt")
        app.run(host=host, port=port, debug=False, threaded=True)


if __name__ == "__main__":
    main()
