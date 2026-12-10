"""Incremental SGS ingestion: watermark, fetch, JSON Lines landing, new watermark."""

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
    """One line per observation, raw values kept as strings, plus lineage metadata for bronze."""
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
        log.info("series %s: %d records [%s, %s] -> %s", code, len(records), start, end, file)
        results.append(RunResult(code, start, end, len(records), file))

    # Watermarks are saved only after every file landed, so a failed run is simply retried.
    writer.write_text(STATE_PATH, json.dumps(watermarks, indent=2, sort_keys=True))
    return results
