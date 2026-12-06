FROM python:3.11-slim

WORKDIR /app

# Create non-root application user
RUN groupadd --gid 10001 appuser \
    && useradd --uid 10001 --gid 10001 --create-home --shell /usr/sbin/nologin appuser

# Install system dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    libpq-dev \
    curl \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY --chown=appuser:appuser src/ ./src/
COPY --chown=appuser:appuser sql/ ./sql/
COPY --chown=appuser:appuser scripts/ ./scripts/
COPY --chown=appuser:appuser airflow/ ./airflow/

ENV PYTHONPATH=/app

USER appuser

CMD ["python", "-m", "src.worker.reconciliation_worker"]
