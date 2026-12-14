"""Cliente da API de agregados do IBGE: população residente por UF.

Comportamento verificado na API real (ver tests/fixtures/ibge_*.json):
- Estimativas (tabela 6579, variável 9324) existem para 2019-2021 e 2024-2026; não há 2022 nem
  2023, e a série é rebaseada pelo Censo 2022 (Rondônia: 1,80 mi em 2020, 1,75 mi em 2024).
- O Censo 2022 (tabela 4709, variável 93) cobre 2022. O código da UF (`localidade.id`) é o mesmo
  `Estado_Ibge` da API do PIX (ex.: 15 = Pará).
- Os valores vêm como string; a camada raw os mantém assim.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime

import requests

from bcb_ingest.config import IBGE_AGREGADOS_URL, IBGE_POPULATION_SOURCES

log = logging.getLogger(__name__)

POPULATION_PATH = "ibge/population/ingest_date={date}/population_{stamp}.jsonl"


class IbgeError(RuntimeError):
    """A API do IBGE respondeu com algo fora do formato esperado."""


def parse_population(payload: object, kind: str) -> list[dict]:
    """Formato aninhado do IBGE -> uma linha por (UF, ano), valores como string."""
    try:
        series = payload[0]["resultados"][0]["series"]  # type: ignore[index]
        return [
            {
                "state_code": s["localidade"]["id"],
                "state_name": s["localidade"]["nome"],
                "year": year,
                "population": value,
                "kind": kind,
            }
            for s in series
            for year, value in s["serie"].items()
        ]
    except (KeyError, IndexError, TypeError) as exc:
        raise IbgeError(f"resposta inesperada do IBGE ({kind}): {str(payload)[:200]}") from exc


def fetch_population(session: requests.Session, timeout: int = 60) -> list[dict]:
    rows: list[dict] = []
    for table, variable, periods, kind in IBGE_POPULATION_SOURCES:
        url = f"{IBGE_AGREGADOS_URL}/{table}/periodos/{periods}/variaveis/{variable}"
        resp = session.get(url, params={"localidades": "N3[all]"}, timeout=timeout)
        resp.raise_for_status()
        part = parse_population(resp.json(), kind)
        if not part:
            raise IbgeError(f"tabela {table}: nenhuma linha de população")
        log.info("ibge %s (%s): %d linhas", table, kind, len(part))
        rows.extend(part)
    return rows


def to_jsonl(rows: list[dict], ingested_at: datetime) -> str:
    meta = {"_ingested_at": ingested_at.isoformat(), "_source": "ibge_agregados"}
    return "".join(json.dumps(r | meta, ensure_ascii=False) + "\n" for r in rows)
