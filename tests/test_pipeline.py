import json
from datetime import UTC, date, datetime
from pathlib import Path

import responses

from bcb_ingest.config import SGS_SERIES
from bcb_ingest.pipeline import STATE_PATH, run_sgs, window_for

SELIC_URL = "https://api.bcb.gov.br/dados/serie/bcdata.sgs.432/dados"
NOW = datetime(2026, 12, 10, 9, 0, tzinfo=UTC)
TODAY = date(2026, 12, 10)


def test_first_run_backfills_from_series_start():
    start, end = window_for(SGS_SERIES[432], {}, TODAY)
    assert start == SGS_SERIES[432].backfill_start
    assert end == TODAY


def test_next_runs_reread_lookback_window():
    start, _ = window_for(SGS_SERIES[432], {"432": "2026-12-09"}, TODAY)
    assert start == date(2026, 11, 29)


@responses.activate
def test_run_writes_jsonl_with_lineage_and_advances_watermark(writer, session):
    responses.get(
        SELIC_URL,
        json=[{"data": "08/12/2026", "valor": "15.00"}, {"data": "09/12/2026", "valor": "15.00"}],
    )
    writer.write_text(STATE_PATH, json.dumps({"432": "2026-12-05"}))

    [result] = run_sgs(writer, session, codes=[432], today=TODAY, now=NOW)

    assert result.records == 2
    with open(result.file, encoding="utf-8") as fh:
        lines = [json.loads(line) for line in fh]
    assert lines[0]["valor"] == "15.00"  # valor bruto mantido como string para a bronze
    assert lines[0]["series_code"] == 432
    assert lines[0]["_ingested_at"] == NOW.isoformat()
    assert "series_code=432/ingest_date=2026-12-10/" in Path(result.file).as_posix()
    assert json.loads(writer.read_text(STATE_PATH)) == {"432": "2026-12-09"}


@responses.activate
def test_run_without_new_data_keeps_watermark_and_writes_no_file(writer, session):
    responses.get(SELIC_URL, status=404)
    writer.write_text(STATE_PATH, json.dumps({"432": "2026-12-09"}))

    [result] = run_sgs(writer, session, codes=[432], today=TODAY, now=NOW)

    assert result.file is None
    assert json.loads(writer.read_text(STATE_PATH)) == {"432": "2026-12-09"}
