FROM python:3.12-slim-bookworm AS base
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=/app HOME=/tmp
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
FROM base AS runtime
COPY . .
USER 10001

FROM base AS ui
COPY requirements-ui.txt .
RUN pip install --no-cache-dir -r requirements-ui.txt
COPY . .
USER 10001
