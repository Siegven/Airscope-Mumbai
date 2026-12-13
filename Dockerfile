FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    HOST=0.0.0.0 \
    PORT=5000 \
    WSGI_THREADS=16

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY api.py bda_pipeline.py stream_pipeline.py advanced_analytics.py wsgi.py ./
COPY scripts ./scripts
COPY data/stations.csv data/sensor_inventory.csv ./data/

EXPOSE 5000

CMD ["python", "wsgi.py"]
