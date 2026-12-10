FROM python:3.12-slim AS base

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1

WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install . && useradd --create-home ingest

USER ingest
ENTRYPOINT ["bcb-ingest"]
CMD ["sgs", "--target", "local", "--root", "/data"]
