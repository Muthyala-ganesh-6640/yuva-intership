FROM python:3.10-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    libpq-dev gcc \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY sql/ /app/sql/
COPY src/ /app/src/
COPY dags/ /app/dags/
COPY scripts/ /app/scripts/
COPY pyproject.toml README.md /app/

RUN pip install --no-cache-dir --no-deps -e .

CMD ["python", "-m", "hotel_etl.cli", "init-db"]
