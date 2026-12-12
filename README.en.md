# bcb-pix-data-pipeline

🇺🇸 English | [🇧🇷 Português](README.md)

Daily data pipeline for Brazilian Central Bank open data (Selic, IPCA, USD/BRL and PIX statistics), built on Databricks with a medallion architecture.

> Status: work in progress. Ingestion of SGS series is done; the Databricks pipeline, PIX ingestion and dashboard are next.

## Architecture

```
BCB APIs (SGS, Olinda PIX)
   │  Python ingestor in Docker, scheduled by GitHub Actions
   ▼
Unity Catalog Volume (raw JSON Lines + watermark state)
   │  Lakeflow Job → Spark Declarative Pipeline
   ▼
bronze  (Auto Loader, raw + lineage columns)
silver  (typed, deduplicated, data quality expectations)
gold    (real interest rate, FX, PIX by month and state)
   │
   ▼
AI/BI dashboard
```

### Why ingestion runs outside Databricks
Free Edition restricts outbound traffic to a list of trusted domains, so this had to be tested. In December 2026 a Free Edition serverless notebook reached both the SGS API (`api.bcb.gov.br`) and the PIX Olinda service (`olinda.bcb.gov.br`) with HTTP 200. **Network access is therefore not the reason.** The test lives in `infra/` and can be repeated.

Ingestion stays outside Databricks by design:
- **Raw layer decoupled from compute.** Raw files in the Volume can be reprocessed at any time without calling the API again, and ingestion does not use Free Edition serverless quota.
- **Testable, portable ingestion.** A tested Python package, shipped as a Docker image, behaves the same locally, in CI and on the scheduler.
- **End-to-end CI/CD.** Scheduling and delivery go through GitHub Actions instead of being tied to the workspace.

The cost is more moving parts (container, workflow and a Databricks token stored in GitHub) than a job inside the workspace.

### Design decisions
- **Incremental with watermark.** Each series stores the last observation date. Every run re-reads a 10-day lookback window because the BCB revises recent values; deduplication happens in silver.
- **API limits handled in the client.** SGS rejects ranges over 10 years, so backfills are split into windows. Retries with exponential backoff cover the API's frequent 5xx and timeouts. A 404 means "no observations in range".
- **Raw first.** Values land as strings exactly as the API returns them, plus lineage columns (`_ingested_at`, `_request_start`, `_request_end`, `_source`). Typing happens in silver.
- **State saved last.** The watermark file is written only after every data file has landed, so a failed run is safely retried.

## Series

| SGS code | Name | Frequency |
|---|---|---|
| 432 | Selic target rate (% p.a.) | daily |
| 433 | IPCA (% monthly change) | monthly |
| 1 | USD/BRL PTAX, sell | daily |

## Run locally

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e '.[dev]'
pytest
bcb-ingest sgs --target local --root ./landing
```

With Docker:

```bash
docker build -t bcb-ingest .
docker run --rm -v "$PWD/landing:/data" bcb-ingest
```

## Scheduled ingestion

`.github/workflows/ingest.yml` runs on weekdays at 22:00 UTC. It needs, in a GitHub environment called `prod`:
- secrets `DATABRICKS_HOST` and `DATABRICKS_TOKEN`
- variable `BCB_LANDING_VOLUME`, e.g. `/Volumes/bcb/landing/raw`

## Data source
Banco Central do Brasil, [Portal de Dados Abertos](https://dadosabertos.bcb.gov.br). Public data.
