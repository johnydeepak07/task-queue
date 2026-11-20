FROM python:3.12-slim

WORKDIR /app

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

# Copy requirements first — Docker caches this layer, so dependency
# installs are skipped on rebuilds where only source changed.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY taskqueue/ ./taskqueue/
COPY worker/    ./worker/
COPY monitor/   ./monitor/
COPY api/       ./api/

EXPOSE 8000
# Shell form so $PORT (set by Render and similar hosts) is expanded.
CMD uvicorn api.main:app --host 0.0.0.0 --port ${PORT:-8000}
