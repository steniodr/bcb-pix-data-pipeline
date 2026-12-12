"""Ingestão incremental do SGS: watermark, busca, landing em JSON Lines, novo watermark."""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

import requests

from bcb_ingest.config import LOOKBACK_DAYS, SGS_SERIES, SgsSeries
from bcb_ingest.landing import LandingWriter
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
