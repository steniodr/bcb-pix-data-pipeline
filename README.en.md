# bcb-pix-data-pipeline

🇺🇸 English | [🇧🇷 Português](README.md)

Daily data pipeline over Brazilian Central Bank open data (Selic, IPCA, USD/BRL and PIX) plus IBGE state population, built on **Databricks Free Edition**: incremental ingestion, medallion architecture, data quality, orchestration, CI/CD, infrastructure as code and a dashboard for a general audience.

> Status: ingestion, medallion pipeline, job, deployment and dashboard are done and checked in prod. The dashboard itself is in Portuguese.

## Architecture

```mermaid
flowchart LR
    subgraph sources[Public sources]
        SGS[BCB SGS<br/>Selic, IPCA, PTAX]
        PIX[BCB Olinda<br/>PIX by municipality]
        IBGE[IBGE<br/>population by state]
    end
    ING[Python ingestor in Docker<br/>GitHub Actions]
    VOL[(Unity Catalog Volume<br/>JSON Lines + watermark)]
    subgraph dbx[Databricks: Lakeflow Job + Spark Declarative Pipeline]
        B[bronze<br/>Auto Loader] --> S[silver<br/>typed, deduplicated,<br/>expectations] --> G[gold<br/>indicators]
        EL[event log]
    end
    DASH[AI/BI dashboard]
    SGS --> ING
    PIX --> ING
    IBGE --> ING
    ING --> VOL --> B
    G --> DASH
    EL --> DASH
```

## What was built, phase by phase

| Phase | Delivery |
|---|---|
| **0. API verification** | SGS ingestor with watermark, 10-year windows, retries and tests, checked against the real API. Real responses became fixtures. |
| **1. Workspace** | CLI setup, serverless network test, catalog, schemas and volume in idempotent SQL, credentials stored as GitHub secrets. |
| **2. Scheduled ingestion** | GitHub Actions workflow writing to the Volume. Full backfill, then only the recent window, without duplicates. |
| **3. Medallion pipeline** | bronze, silver and gold in PySpark. AUTO CDC for BCB revisions, expectations, and logic tested with local Spark. |
| **4. Bundle, job and CD** | Databricks Asset Bundle with `dev` and `prod` targets, file-arrival triggered job, failure e-mail, validation in CI and deploy on merge. |
| **5. PIX** | Monthly ingestion from the Olinda API by municipality since Nov 2020, gold by state and per capita using IBGE population. |
| **6. Dashboard and publication** | AI/BI dashboard versioned in the bundle, individual/company filter, data quality and freshness panel. |

Detailed tracking, including what was and was not verified, is in [docs/ROADMAP.md](docs/ROADMAP.md) (Portuguese).

## Dashboard

Defined in `dashboards/bcb_overview.lvdash.json` and deployed by the bundle.

| Page | What it answers |
|---|---|
| **Interest, inflation and dollar** | Current Selic, IPCA, real rate and exchange rate; what changed over 1 and 5 years; the last 10 years. |
| **PIX in Brazil** | How much moves, who pays (individuals vs companies), where the money comes from, map by state, biggest rises and falls. Month and individual/company menus. |
| **Quality and freshness** | How current each dataset is, how many records were checked and dropped, and each rule's result in plain language. |

### Interest, inflation and dollar
![Selic, IPCA, real rate and exchange rate, compared with 1 and 5 years ago](docs/images/economia-1.png)
![Interest vs inflation, real rate by year and exchange rate over the last 10 years](docs/images/economia-2.png)

### PIX in Brazil
![Month and individual/company menus, monthly figures and shares by payer and region](docs/images/pix-1.png)
![Monthly volume, map by state and top 10 by value per capita](docs/images/pix-2.png)
![Biggest rises and falls in the month and table by state](docs/images/pix-3.png)

### Quality and freshness
![Last update, records checked and dropped, freshness of each dataset and verified rules](docs/images/qualidade.png)

Changes made in the UI must be copied back to the file, otherwise the next deploy overwrites or rejects them.

## Data

| Source | Content | Frequency |
|---|---|---|
| BCB SGS 432 | Selic target rate (% p.a.) | daily |
| BCB SGS 433 | IPCA (% monthly change) | monthly |
| BCB SGS 1 | USD/BRL PTAX, sell | daily |
| BCB Olinda, `TransacoesPixPorMunicipio` | PIX value and count by municipality, individuals and companies | monthly |
| IBGE, tables 6579 and 4709 | Population by state (estimates and 2022 Census) | yearly |

Main gold tables: `selic_daily`, `ipca_12m`, `real_interest_monthly`, `usdbrl_monthly`, `pix_state_monthly`, `pix_state_payer_monthly` and `series_freshness`.

## Data quality

Every rule has an explicit consequence. **Structural problems stop the update** (an unreadable key or unknown series signals a config error or an API change). **An isolated bad row is dropped** and counted, so it does not stop the rest.

| Data | Stops the update | Drops the row |
|---|---|---|
| SGS series | unknown series, invalid date | non-numeric value |
| PIX | invalid month, municipality without code | negative or missing value or count |
| Population | unreadable state or year | non-positive population |

Results come from the pipeline event log, published to `gold.pipeline_event_log`. There is no range check on the series: monthly IPCA can be negative.

## Design decisions

### Why ingestion runs outside Databricks
Free Edition restricts outbound traffic to a list of trusted domains, so this had to be tested. In December 2026 a serverless notebook reached both the SGS API (`api.bcb.gov.br`) and the Olinda service (`olinda.bcb.gov.br`) with HTTP 200. **Network access is therefore not the reason.** The test is in `infra/network_test.py`.

Ingestion stays outside by design:
- **Raw layer decoupled from compute.** Files in the Volume can be reprocessed without calling the API again, and ingestion does not use serverless quota.
- **Testable, portable ingestion.** A tested Python package in Docker that behaves the same locally, in CI and on the scheduler.
- **End-to-end CI/CD** through GitHub Actions.

The cost is more moving parts (container, workflow and a Databricks token in GitHub) than a job inside the workspace.

### Ingestion
- **Incremental with watermark.** SGS re-reads 10 days and PIX 2 months, because recent values may be revised; deduplication happens in silver.
- **API limits handled in the client.** SGS rejects ranges over 10 years (backfills are split) and returns 404 when there is no data. Olinda fails on `$skip` pagination, so one month is fetched per request.
- **Raw first.** Values are stored as strings, with lineage columns. Typing happens in silver.
- **Watermark saved last**, so a failed run can be safely retried.

### Transformation
- **PySpark rather than SQL.** Logic lives in pure functions (`pipelines/bcb_medallion/utilities/logic.py`) tested with local Spark in CI; the files in `transformations/` only declare tables.
- **AUTO CDC (SCD type 1)** in silver: the latest revision overwrites the old value.
- **PIX from the payer side.** Adding payer and receiver would count each transaction twice. The row without municipality (`N/D`), worth billions, becomes an "unassigned" bucket instead of being dropped.
- **Materialized `Total` row** next to individuals and companies, because percentage growth does not add up.
- **Indicators.** 12-month IPCA = `exp(Σ ln(1+m/100)) − 1`, only with 12 consecutive months. Ex-post real rate = (1 + month-end Selic) / (1 + 12m IPCA) − 1. Exchange rate volatility = standard deviation of daily log returns, annualized (×√252), excluding the July 1994 currency change.

## Free Edition limits and how the design handles them

| Limit | Design response |
|---|---|
| Outbound network restricted to trusted domains | Ingestion outside Databricks (see above) |
| Serverless only | Serverless pipeline and job, no cluster settings |
| One 2X-Small SQL warehouse | Indicators precomputed in gold; the dashboard runs light queries |
| One active pipeline per type | A single pipeline for SGS, PIX and IBGE |
| Up to 5 concurrent tasks | Single-task job, no concurrent runs |

## How to run

### Locally
Requires Python 3.11+. Transformation tests also need Java 17+.

```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -e '.[dev,spark]'
ruff check . && ruff format --check . && pytest
bcb-ingest sgs  --target local --root ./landing
bcb-ingest pix  --target local --root ./landing     # the first load takes several minutes
bcb-ingest ibge --target local --root ./landing
```

On Windows, if Spark cannot find Python, point `PYSPARK_PYTHON` to the venv's `python.exe`.

With Docker:

```bash
docker build -t bcb-ingest .
docker run --rm -v "$PWD/landing:/data" bcb-ingest
```

### On Databricks
1. Authenticate the CLI: `databricks auth login`.
2. Run `infra/setup.sql` (prod) or `infra/setup_dev.sql` (dev) in the SQL Editor.
3. Send the data to the Volume with the three commands above, using `--target volume --root /Volumes/bcb_dev/landing/raw`.
4. Set the alert e-mail in the `BUNDLE_VAR_alert_email` environment variable.
5. Deploy and run:

```bash
databricks bundle deploy -t dev
databricks bundle run -t dev bcb_medallion
```

## CI/CD and scheduling

| Workflow | When | What it does |
|---|---|---|
| `ci.yml` | PR and push to `main` | lint, tests, `bundle validate` (dev and prod), image build |
| `deploy.yml` | push to `main` | `bundle deploy -t prod` |
| `ingest.yml` | 00:00 Brasília time (03:00 UTC), Tuesday to Saturday | writes SGS, PIX and IBGE to the Volume; the job triggers when SGS files arrive |

The workflows use the `bcb-ingest-github` GitHub environment, with secrets `DATABRICKS_HOST`, `DATABRICKS_TOKEN` and `ALERT_EMAIL` and variable `BCB_LANDING_VOLUME`.

## Next steps
- Second version: PIX fraud statistics (`EstatisticasFraudesPix`).

## License
MIT. See [LICENSE](LICENSE).

## Sources
Banco Central do Brasil, [Portal de Dados Abertos](https://dadosabertos.bcb.gov.br), and IBGE, [aggregates API](https://servicodados.ibge.gov.br/api/docs/agregados). Public data.
