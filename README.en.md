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
- **Python (PySpark) pipeline, not SQL.** Transformation logic lives in pure functions (`pipelines/bcb_medallion/utilities/logic.py`) tested with local Spark in CI; the files in `transformations/` only declare tables. SQL would be terser for expectations and AUTO CDC, but would leave the logic (12-month IPCA windows, volatility) untested outside Databricks.
- **Expectations with an explicit policy.** Unknown series and invalid dates **fail** the pipeline (they signal a config error or an API format change); a non-numeric value is **dropped** and counted in the event log so one bad observation does not stop the other series. There is no range check: monthly IPCA can be negative.
- **Silver with AUTO CDC (SCD type 1).** Key (`series_code`, `obs_date`), sequenced by `_ingested_at`: the lookback re-read and BCB revisions overwrite the old value.
- **Gold.** 12-month IPCA = `exp(Σ ln(1+m/100)) − 1`, only with 12 consecutive months. Ex-post real rate = (1 + target Selic on the last day of the month) / (1 + 12m IPCA) − 1 (using month-end hides intra-month changes). USD/BRL volatility = standard deviation of daily log returns, also annualized (×√252).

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

## Dashboard

AI/BI dashboard versioned at `dashboards/bcb_overview.lvdash.json` and deployed by the bundle, with three
pages: interest rates, inflation and FX; PIX by state (individual/company filter, per capita); and data
quality and freshness (violations per expectation, read from the event log published to
`gold.pipeline_event_log`, and last update per series). Changes made in the UI must be exported back to
the file, otherwise the next deploy rejects or overwrites them.

## Data source
Banco Central do Brasil, [Portal de Dados Abertos](https://dadosabertos.bcb.gov.br). Public data.
