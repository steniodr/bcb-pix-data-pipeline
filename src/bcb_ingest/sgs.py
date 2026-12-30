"""Cliente da API de séries temporais SGS do Banco Central."""

from __future__ import annotations

import logging
from collections.abc import Iterator
from datetime import date, datetime, timedelta

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from bcb_ingest.config import MAX_WINDOW_YEARS, SGS_BASE_URL

log = logging.getLogger(__name__)

SGS_DATE_FMT = "%d/%m/%Y"


class SgsError(RuntimeError):
    """A API do SGS respondeu com algo que não é uma lista de observações."""


RETRY_STATUS = (429, 500, 502, 503, 504)


def build_session(
    total_retries: int = 5,
    retry_status: tuple[int, ...] = RETRY_STATUS,
    read_retries: int | None = None,
) -> requests.Session:
    """Sessão HTTP com backoff exponencial; a API do SGS costuma ser lenta ou instável.

    Esgotadas as tentativas, devolve a última resposta (raise_on_status=False), e quem chama
    decide com `raise_for_status()`. `read_retries` limita à parte as novas tentativas depois de
    um timeout de leitura, que custam o timeout inteiro cada uma."""
    retry = Retry(
        total=total_retries,
        read=read_retries,
        backoff_factor=2,
        status_forcelist=retry_status,
        allowed_methods=("GET",),
        raise_on_status=False,
    )
    session = requests.Session()
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.headers["Accept"] = "application/json"
    return session


def date_windows(
    start: date, end: date, max_years: int = MAX_WINDOW_YEARS
) -> Iterator[tuple[date, date]]:
    """Divide [start, end] em janelas consecutivas de no máximo `max_years` anos."""
    if start > end:
        return
    cursor = start
    while cursor <= end:
        try:
            limit = cursor.replace(year=cursor.year + max_years) - timedelta(days=1)
        except ValueError:  # 29 de fevereiro + N anos
            limit = cursor.replace(year=cursor.year + max_years, day=28)
        window_end = min(limit, end)
        yield cursor, window_end
        cursor = window_end + timedelta(days=1)


def parse_sgs_date(value: str) -> date:
    return datetime.strptime(value, SGS_DATE_FMT).date()


def fetch_window(
    session: requests.Session, code: int, start: date, end: date, timeout: int = 60
) -> list[dict]:
    """Busca uma janela como observações brutas: [{"data": "dd/mm/aaaa", "valor": "1.23"}]."""
    params = {
        "formato": "json",
        "dataInicial": start.strftime(SGS_DATE_FMT),
        "dataFinal": end.strftime(SGS_DATE_FMT),
    }
    resp = session.get(SGS_BASE_URL.format(code=code), params=params, timeout=timeout)
    # O SGS responde 404 quando a janela não tem observações (ex.: fins de semana, datas futuras).
    if resp.status_code == 404:
        log.info("série %s: sem dados entre %s e %s", code, start, end)
        return []
    resp.raise_for_status()
    payload = resp.json()
    if not isinstance(payload, list) or any(
        not isinstance(r, dict) or {"data", "valor"} - r.keys() for r in payload
    ):
        raise SgsError(f"resposta inesperada para a série {code}: {str(payload)[:200]}")
    return payload


def fetch_series(session: requests.Session, code: int, start: date, end: date) -> list[dict]:
    """Busca [start, end], dividindo em janelas que a API aceita."""
    records: list[dict] = []
    for w_start, w_end in date_windows(start, end):
        records.extend(fetch_window(session, code, w_start, w_end))
    return records
