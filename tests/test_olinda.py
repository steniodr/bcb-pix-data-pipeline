import json
from datetime import UTC, date, datetime
from pathlib import Path

import pytest
import responses

from bcb_ingest.config import PIX_ENTITY
from bcb_ingest.olinda import OlindaError, fetch_month, month_range, shift_month
from bcb_ingest.pipeline import PIX_STATE_PATH, pix_months, render_pix_summary, run_pix

FIXTURE = Path(__file__).parent / "fixtures" / "pix_municipio_202611_3rows.json"
URL = "https://olinda.bcb.gov.br/olinda/servico/Pix_DadosAbertos/versao/v1/odata/"
NOW = datetime(2026, 12, 13, 22, 0, tzinfo=UTC)
TODAY = date(2026, 12, 13)


def month_url(month: int) -> str:
    return f"{URL}{PIX_ENTITY}(DataBase='{month}')"


def real_rows() -> list[dict]:
    return json.loads(FIXTURE.read_text(encoding="utf-8"))["value"]


def rows_for(month: int) -> dict:
    """Linhas reais da fixture com o AnoMes trocado, para simular outros meses."""
    return {"value": [{**r, "AnoMes": month} for r in real_rows()]}


def test_month_helpers():
    assert list(month_range(202511, 202602)) == [202511, 202512, 202601, 202602]
    assert shift_month(202601, -2) == 202511
    assert shift_month(202611, 3) == 202702


def test_first_run_starts_at_pix_launch():
    months = pix_months({}, TODAY)
    assert months[0] == 202011
    assert months[-1] == 202612


def test_next_runs_reread_lookback_months():
    assert pix_months({PIX_ENTITY: "202611"}, TODAY) == [202609, 202610, 202611, 202612]


@responses.activate
def test_fetch_month_keeps_numbers_as_exact_strings_and_filters_by_month(session):
    # Resposta real da API (fixture): valores numéricos chegam como números JSON.
    responses.get(month_url(202611), body=FIXTURE.read_bytes())
    rows = fetch_month(session, 202611)
    assert len(rows) == 3
    assert isinstance(rows[0]["VL_PagadorPF"], str)
    # o texto do número é o da API, sem passar por float (ex.: "…10" não vira "…1")
    assert rows[0]["VL_PagadorPF"] in FIXTURE.read_text(encoding="utf-8")
    sent = responses.calls[0].request.url
    # espaço como %20 e nunca '+': a Olinda responde 400 com '+'
    assert "$filter=AnoMes%20eq%20202611" in sent
    assert "$skip" not in sent


@responses.activate
def test_fetch_month_rejects_rows_from_another_month(session):
    responses.get(month_url(202611), json={"value": [{"AnoMes": 202610}]})
    with pytest.raises(OlindaError, match="outro mês"):
        fetch_month(session, 202611)


@responses.activate
def test_fetch_month_fails_when_response_may_be_truncated(session):
    responses.get(month_url(202611), json={"value": [{"AnoMes": 202611}] * 3})
    with pytest.raises(OlindaError, match="teto"):
        fetch_month(session, 202611, limit=3)


@responses.activate
def test_fetch_month_rejects_unexpected_payload(session):
    responses.get(month_url(202611), json={"codigo": 500})
    with pytest.raises(OlindaError, match="inesperada"):
        fetch_month(session, 202611)


@responses.activate
def test_run_writes_one_file_per_month_and_advances_watermark(writer, session):
    writer.write_text(PIX_STATE_PATH, json.dumps({PIX_ENTITY: "202611"}))
    for month in (202609, 202610, 202611):
        responses.get(month_url(month), json=rows_for(month))
    responses.get(month_url(202612), json={"value": []})  # mês corrente ainda sem dados

    results = run_pix(writer, session, today=TODAY, now=NOW)

    assert [(r.month, r.records) for r in results] == [
        (202609, 3),
        (202610, 3),
        (202611, 3),
        (202612, 0),
    ]
    first = json.loads(Path(results[0].file).read_text(encoding="utf-8").splitlines()[0])
    assert first["_request_month"] == "202609"
    assert first["_ingested_at"] == NOW.isoformat()
    assert first["Municipio_Ibge"] == "1501956"  # raw: tudo string
    assert "ingest_date=2026-12-13/" in Path(results[0].file).as_posix()
    assert results[-1].file is None
    assert json.loads(writer.read_text(PIX_STATE_PATH)) == {PIX_ENTITY: "202611"}


@responses.activate
def test_run_advances_watermark_to_newest_month_with_data(writer, session):
    writer.write_text(PIX_STATE_PATH, json.dumps({PIX_ENTITY: "202611"}))
    for month in (202609, 202610, 202611, 202612):
        responses.get(month_url(month), json=rows_for(month))
    run_pix(writer, session, today=TODAY, now=NOW)
    assert json.loads(writer.read_text(PIX_STATE_PATH)) == {PIX_ENTITY: "202612"}


def test_summary_lists_months():
    from bcb_ingest.pipeline import PixRunResult

    text = render_pix_summary([PixRunResult(202611, 5572, "x"), PixRunResult(202612, 0, None)])
    assert "| 202611 | 5572 |" in text
    assert "**Total:** 5572" in text
