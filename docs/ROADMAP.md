# Roadmap

Mark each item `[x]` when done. Stop at the end of each phase, summarize for the owner and wait.

## Phase 0: local setup and real-API check (done, PR #1)
- [x] SGS ingestor (Selic 432, IPCA 433, PTAX 1) with watermark, 10-year windows, retries, tests, Dockerfile, CI
- [x] Create venv, install, run `pytest`, `ruff`
- [x] Run `bcb-ingest sgs --target local --root ./landing` against the REAL API. Check that the payload
      format matches the tests (fields `data`, `valor`; 404 on empty range). Save 2-3 small real responses
      as fixtures in `tests/fixtures/` and add a test that parses them. Fix the client if the API differs.
- [ ] `docker build` and `docker run` locally (not confirmed in PR #1; CI builds the image)
- [x] Push to `main`, confirm the `ci` workflow is green

## Phase 1: Databricks workspace setup
- [ ] Install Databricks CLI, `databricks auth login` with a profile (never commit the config)
- [ ] Network test in a serverless notebook: `requests.get` on api.bcb.gov.br. Record the result in the
      README ("Why ingestion runs outside Databricks")
- [ ] Create catalog `bcb` (if Free Edition does not allow it, use the workspace default catalog and
      make the catalog name a bundle variable), schemas `landing`, `bronze`, `silver`, `gold`,
      managed volume `bcb.landing.raw`. Put this in an idempotent SQL file `infra/setup.sql`
- [ ] Personal access token (or OAuth M2M service principal if available) saved as GitHub `prod`
      environment secrets; `BCB_LANDING_VOLUME` as environment variable

## Phase 2: scheduled ingestion into the Volume
- [ ] Run `ingest` workflow manually (workflow_dispatch). Full backfill lands in the Volume
- [ ] Run again: only the lookback window is fetched, watermark advances, no duplicate history
- [ ] Add a step summary to the workflow (records per series) using `$GITHUB_STEP_SUMMARY`

## Phase 3: medallion pipeline (Spark Declarative Pipelines)
- [ ] `pipelines/` folder, SQL or Python (pick one and justify in the README)
- [ ] bronze: streaming table with Auto Loader / `read_files` over `/Volumes/.../sgs/`, all columns as
      string, plus `_metadata.file_path`
- [ ] silver: typed observations (`obs_date DATE`, `value DECIMAL`), keyed by (`series_code`, `obs_date`).
      Use AUTO CDC (SCD type 1, sequenced by `_ingested_at`) so BCB revisions overwrite old values.
      Expectations: valid date, numeric value, known series code (drop or fail, justify each)
- [ ] gold (materialized views): daily Selic, IPCA 12-month accumulated, ex-post real interest rate
      (Selic vs IPCA 12m), USD/BRL monthly average and volatility
- [ ] Unit tests for transformation logic that can run without Databricks (pure functions or a local
      Spark session in CI if cheap enough; otherwise document the trade-off)

## Phase 4: bundle, job and CD
- [ ] `databricks.yml` with the pipeline and a Lakeflow Job (trigger: file arrival on the Volume if
      Free Edition supports it, else a daily schedule after the ingest workflow), targets `dev` and `prod`
- [ ] `databricks bundle validate` in CI on every PR; `deploy` workflow to `prod` on merge to `main`
- [ ] Job failure notification by email

## Phase 5: PIX statistics (Olinda OData API)
- [ ] Discover the `Pix_DadosAbertos` service from its `$metadata` (do not guess entity names)
- [ ] New source in `bcb_ingest` with OData pagination (`$top`/`$skip`), monthly incremental by
      reference date, tests
- [ ] bronze/silver/gold for PIX: transactions by month and state, value and count, per-capita if a
      public population table is easy to add

## Phase 6: dashboard and publication
- [ ] AI/BI dashboard (Selic vs IPCA, real rate, FX, PIX growth by state), versioned in the bundle
- [ ] README: architecture diagram (Mermaid), design decisions, data quality section, screenshots,
      "how to run", Free Edition limits and how the design deals with them
- [ ] Owner reviews, then makes the repo public
