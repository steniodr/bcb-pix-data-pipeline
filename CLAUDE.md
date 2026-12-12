# CLAUDE.md

Portfolio project: a daily data pipeline for Brazilian Central Bank (BCB) open data on Databricks Free Edition.
Goal: show, in public, real data engineering practice (incremental ingestion, medallion architecture,
data quality, orchestration, CI/CD, IaC). Read `docs/ROADMAP.md` for the phases and where we are.

## Owner context
- The owner works daily with Databricks, PySpark, Lakeflow Jobs, SAS and Git CI/CD (dev/hom/prod).
  Do not explain basics; explain design decisions and trade-offs.
- Talk to the owner in Brazilian Portuguese. Code comments, docstrings, log messages and CLI help are in
  Portuguese (owner decision in PR #1). Identifiers (names of functions, variables, tables, columns) stay
  in English. README is bilingual: `README.md` (pt-BR) and `README.en.md` (en); keep both in sync.

## Architecture (do not change without asking)
- Ingestion runs OUTSIDE Databricks: `src/bcb_ingest` (Python, Docker) scheduled by GitHub Actions,
  writing raw JSON Lines + a watermark file to a Unity Catalog Volume via the Files API.
  Reason: Free Edition only allows outbound traffic to a closed list of trusted domains.
- Databricks side: Spark Declarative Pipeline (bronze/silver/gold) run by a Lakeflow Job,
  deployed with a Databricks Asset Bundle (`databricks.yml`), targets `dev` and `prod`.
- Dashboard: AI/BI dashboard on the gold tables.

## Rules
- Never commit secrets, tokens, hostnames of the workspace or `.databrickscfg`. Secrets live in GitHub
  environment `prod` and in the local Databricks CLI profile.
- No real or internal data from any employer. Only public BCB data.
- Every change in `src/` comes with pytest tests. Run `ruff check . && ruff format --check . && pytest`
  before each commit. Mock HTTP with `responses`; keep a few real API samples in `tests/fixtures/`.
- Raw layer keeps API values as strings. Typing, dedup and quality checks belong to silver.
- Small commits with clear messages. Work on a branch per phase and open a PR to `main`.
- Ask before anything destructive or hard to undo in Databricks (dropping tables, deleting volumes,
  full refresh of a pipeline in prod) or in GitHub (force push, deleting branches, making the repo public).
- Free Edition limits: serverless only, 1 SQL warehouse 2X-Small, max 5 concurrent job tasks,
  1 active pipeline per type. Design within them.
- When unsure about a Databricks feature in Free Edition, check the official docs or test it
  instead of guessing, and say what you verified.

## Commands
```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -e '.[dev]'
pytest
bcb-ingest sgs --target local --root ./landing
bcb-ingest sgs --target volume --root /Volumes/bcb/landing/raw   # needs Databricks auth
docker build -t bcb-ingest . && docker run --rm -v "$PWD/landing:/data" bcb-ingest
```
