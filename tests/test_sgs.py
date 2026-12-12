import json
from datetime import date
from pathlib import Path

import pytest
import responses

from bcb_ingest.sgs import SgsError, date_windows, fetch_series, fetch_window, parse_sgs_date

URL = "https://api.bcb.gov.br/dados/serie/bcdata.sgs.1/dados"


def test_windows_respect_ten_year_limit():
    windows = list(date_windows(date(2000, 1, 1), date(2026, 12, 10)))
    assert windows[0] == (date(2000, 1, 1), date(2009, 12, 31))
    assert windows[-1][1] == date(2026, 12, 10)
    # contíguas, sem lacunas nem sobreposição
    for (_, prev_end), (next_start, _) in zip(windows, windows[1:], strict=False):
        assert (next_start - prev_end).days == 1


def test_windows_handle_leap_day():
    windows = list(date_windows(date(2016, 2, 29), date(2027, 1, 1)))
    assert windows[0] == (date(2016, 2, 29), date(2026, 2, 28))


def test_windows_empty_when_start_after_end():
    assert list(date_windows(date(2026, 1, 2), date(2026, 1, 1))) == []


@responses.activate
def test_fetch_window_sends_dates_in_sgs_format(session):
    responses.get(URL, json=[{"data": "01/12/2026", "valor": "5.40"}])
    out = fetch_window(session, 1, date(2026, 12, 1), date(2026, 12, 10))
    assert out == [{"data": "01/12/2026", "valor": "5.40"}]
    qs = responses.calls[0].request.params
    assert qs == {"formato": "json", "dataInicial": "01/12/2026", "dataFinal": "10/12/2026"}


@responses.activate
def test_404_means_no_data(session):
    responses.get(URL, status=404, json={"error": "sem dados"})
    assert fetch_window(session, 1, date(2026, 12, 5), date(2026, 12, 6)) == []


@responses.activate
def test_unexpected_payload_raises(session):
    responses.get(URL, json={"erro": "Value(s) not found"})
    with pytest.raises(SgsError):
        fetch_window(session, 1, date(2026, 12, 1), date(2026, 12, 2))


@responses.activate
def test_fetch_series_calls_one_request_per_window(session):
    responses.get(URL, json=[])
    fetch_series(session, 1, date(2000, 1, 1), date(2026, 12, 10))
    assert len(responses.calls) == 3


# --- Respostas reais capturadas de api.bcb.gov.br (ver tests/fixtures/) ---

FIXTURES = Path(__file__).parent / "fixtures"


def _fixture(name: str) -> dict | list:
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


@responses.activate
def test_real_daily_response_is_accepted_as_is(session):
    body = _fixture("sgs_432_selic_5d.json")
    responses.get("https://api.bcb.gov.br/dados/serie/bcdata.sgs.432/dados", json=body)
    out = fetch_window(session, 432, date(2025, 12, 1), date(2025, 12, 5))
    assert out == body
    assert len(out) == 5
    assert {"data", "valor"} == set(out[0])
    # "valor" é string com ponto decimal; "data" é dd/mm/aaaa
    assert isinstance(out[0]["valor"], str)
    assert parse_sgs_date(out[0]["data"]) == date(2025, 12, 1)


@responses.activate
def test_real_monthly_response_uses_first_day_of_month(session):
    body = _fixture("sgs_433_ipca_3m.json")
    responses.get("https://api.bcb.gov.br/dados/serie/bcdata.sgs.433/dados", json=body)
    out = fetch_window(session, 433, date(2025, 1, 1), date(2025, 3, 31))
    assert [parse_sgs_date(r["data"]) for r in out] == [
        date(2025, 1, 1),
        date(2025, 2, 1),
        date(2025, 3, 1),
    ]


@responses.activate
def test_real_404_body_for_empty_range_returns_no_records(session):
    body = _fixture("sgs_1_empty_404.json")
    assert body["erro"]["statusCode"] == 404  # formato real: {"erro": {...}}, não uma lista
    responses.get(URL, status=404, json=body)
    assert fetch_window(session, 1, date(2025, 12, 6), date(2025, 12, 7)) == []
