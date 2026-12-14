"""Ingestão incremental do SGS: watermark, busca, landing em JSON Lines, novo watermark."""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

import requests

from bcb_ingest.config import (
    LOOKBACK_DAYS,
    PIX_BACKFILL_START,
    PIX_ENTITY,
    PIX_LOOKBACK_MONTHS,
    SGS_SERIES,
    SgsSeries,
)
from bcb_ingest.ibge import POPULATION_PATH, fetch_population
from bcb_ingest.ibge import to_jsonl as population_to_jsonl
from bcb_ingest.landing import LandingWriter
from bcb_ingest.olinda import fetch_month, month_range, shift_month
from bcb_ingest.sgs import fetch_series, parse_sgs_date

log = logging.getLogger(__name__)

STATE_PATH = "_state/sgs_watermarks.json"


@dataclass
class RunResult:
    series_code: int
    window_start: date
    window_end: date
    records: int
    file: str | None
    watermark: str | None = None  # watermark da série depois da execução


def load_watermarks(writer: LandingWriter) -> dict[str, str]:
    raw = writer.read_text(STATE_PATH)
    return json.loads(raw) if raw else {}


def window_for(series: SgsSeries, watermarks: dict[str, str], today: date) -> tuple[date, date]:
    last = watermarks.get(str(series.code))
    if last is None:
        return series.backfill_start, today
    start = date.fromisoformat(last) - timedelta(days=LOOKBACK_DAYS)
    return max(start, series.backfill_start), today


def to_jsonl(
    series: SgsSeries, records: list[dict], start: date, end: date, ingested_at: datetime
) -> str:
    """Uma linha por observação, valores brutos como string, mais metadados de linhagem."""
    meta = {
        "series_code": series.code,
        "series_name": series.name,
        "_request_start": start.isoformat(),
        "_request_end": end.isoformat(),
        "_ingested_at": ingested_at.isoformat(),
        "_source": "bcb_sgs",
    }
    return "".join(json.dumps({**r, **meta}, ensure_ascii=False) + "\n" for r in records)


def run_sgs(
    writer: LandingWriter,
    session: requests.Session,
    codes: list[int] | None = None,
    today: date | None = None,
    now: datetime | None = None,
) -> list[RunResult]:
    today = today or date.today()
    now = now or datetime.now(UTC)
    watermarks = load_watermarks(writer)
    results: list[RunResult] = []

    for code in codes or list(SGS_SERIES):
        series = SGS_SERIES[code]
        start, end = window_for(series, watermarks, today)
        records = fetch_series(session, code, start, end)
        file = None
        if records:
            stamp = now.strftime("%Y%m%dT%H%M%SZ")
            rel = (
                f"sgs/series_code={code}/ingest_date={now.date().isoformat()}/{code}_{stamp}.jsonl"
            )
            file = writer.write_text(rel, to_jsonl(series, records, start, end, now))
            max_obs = max(parse_sgs_date(r["data"]) for r in records)
            watermarks[str(code)] = max_obs.isoformat()
        log.info("série %s: %d registros [%s, %s] -> %s", code, len(records), start, end, file)
        results.append(RunResult(code, start, end, len(records), file, watermarks.get(str(code))))

    # Os watermarks só são salvos depois que todos os arquivos foram gravados,
    # então uma execução com falha é simplesmente repetida.
    writer.write_text(STATE_PATH, json.dumps(watermarks, indent=2, sort_keys=True))
    return results


def render_summary(results: list[RunResult]) -> str:
    """Tabela markdown (registros por série) para o `$GITHUB_STEP_SUMMARY`."""
    lines = [
        "## Ingestão SGS",
        "",
        "| Série | Janela buscada | Registros | Watermark |",
        "|---|---|---:|---|",
    ]
    for r in results:
        lines.append(
            f"| {r.series_code} | {r.window_start} → {r.window_end} | {r.records} "
            f"| {r.watermark or '—'} |"
        )
    lines += ["", f"**Total:** {sum(r.records for r in results)} registros", ""]
    return "\n".join(lines)


# --- PIX (Olinda) ---------------------------------------------------------------------------

PIX_STATE_PATH = "_state/pix_watermarks.json"


@dataclass
class PixRunResult:
    month: int
    records: int
    file: str | None


def pix_months(watermarks: dict[str, str], today: date) -> list[int]:
    """Meses a buscar: do watermark menos o lookback (ou do início do PIX) até o mês corrente."""
    current = today.year * 100 + today.month
    last = watermarks.get(PIX_ENTITY)
    start = PIX_BACKFILL_START
    if last is not None:
        start = max(shift_month(int(last), -PIX_LOOKBACK_MONTHS), PIX_BACKFILL_START)
    return list(month_range(start, current))


def pix_to_jsonl(rows: list[dict], month: int, ingested_at: datetime) -> str:
    """Uma linha por município/mês, valores brutos (strings) mais metadados de linhagem."""
    meta = {
        "_request_month": str(month),
        "_ingested_at": ingested_at.isoformat(),
        "_source": "bcb_olinda_pix",
    }
    return "".join(
        json.dumps(
            {k: None if v is None else str(v) for k, v in r.items()} | meta, ensure_ascii=False
        )
        + "\n"
        for r in rows
    )


def run_pix(
    writer: LandingWriter,
    session: requests.Session,
    today: date | None = None,
    now: datetime | None = None,
) -> list[PixRunResult]:
    today = today or date.today()
    now = now or datetime.now(UTC)
    raw = writer.read_text(PIX_STATE_PATH)
    watermarks: dict[str, str] = json.loads(raw) if raw else {}
    results: list[PixRunResult] = []

    for month in pix_months(watermarks, today):
        rows = fetch_month(session, month)
        file = None
        if rows:
            stamp = now.strftime("%Y%m%dT%H%M%SZ")
            rel = f"pix/{PIX_ENTITY}/ingest_date={now.date().isoformat()}/{month}_{stamp}.jsonl"
            file = writer.write_text(rel, pix_to_jsonl(rows, month, now))
            watermarks[PIX_ENTITY] = str(max(month, int(watermarks.get(PIX_ENTITY, 0))))
        results.append(PixRunResult(month, len(rows), file))

    writer.write_text(PIX_STATE_PATH, json.dumps(watermarks, indent=2, sort_keys=True))
    return results


def render_pix_summary(results: list[PixRunResult]) -> str:
    lines = ["## Ingestão PIX", "", "| Mês | Registros |", "|---|---:|"]
    lines += [f"| {r.month} | {r.records} |" for r in results]
    lines += ["", f"**Total:** {sum(r.records for r in results)} registros", ""]
    return "\n".join(lines)


# --- IBGE: população por UF ------------------------------------------------------------------


def run_population(
    writer: LandingWriter, session: requests.Session, now: datetime | None = None
) -> int:
    """Grava um snapshot completo (~200 linhas): é pequeno e as estimativas são revisadas, então
    não há watermark; a silver fica com a linha mais recente de cada (UF, ano)."""
    now = now or datetime.now(UTC)
    rows = fetch_population(session)
    rel = POPULATION_PATH.format(date=now.date().isoformat(), stamp=now.strftime("%Y%m%dT%H%M%SZ"))
    writer.write_text(rel, population_to_jsonl(rows, now))
    return len(rows)
