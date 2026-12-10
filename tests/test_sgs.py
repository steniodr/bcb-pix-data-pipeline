from datetime import date

import pytest
import responses

from bcb_ingest.sgs import SgsError, date_windows, fetch_series, fetch_window

URL = "https://api.bcb.gov.br/dados/serie/bcdata.sgs.1/dados"


def test_windows_respect_ten_year_limit():
    windows = list(date_windows(date(2000, 1, 1), date(2026, 12, 10)))
    assert windows[0] == (date(2000, 1, 1), date(2009, 12, 31))
    assert windows[-1][1] == date(2026, 12, 10)
    # contiguous, no gaps or overlaps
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
    responses.get(URL, status=404, json={"error": "no data"})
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
