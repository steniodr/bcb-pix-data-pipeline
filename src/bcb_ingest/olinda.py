"""Cliente da API OData Olinda (estatísticas do PIX).

Comportamento verificado na API real (ver tests/fixtures/pix_municipio_202611_3rows.json):
- O parâmetro da função, `DataBase='AAAAMM'`, funciona como limite inferior: devolve todos os
  meses com AnoMes >= AAAAMM, não só aquele mês.
- `$skip` responde HTTP 500 nesta função, então a paginação `$top/$skip` não é possível.
  Em vez disso, busca-se UM mês por requisição (`DataBase=m` + `$filter=AnoMes eq m`).
- Respostas muito grandes (o histórico inteiro) derrubam a conexão; um mês tem ~1,5 MB.
- O espaço do `$filter` precisa ir como %20 (o `+` do `requests` dá HTTP 400).
"""

from __future__ import annotations

import json
import logging
from collections.abc import Iterator

import requests

from bcb_ingest.config import OLINDA_PIX_URL, PIX_ENTITY, PIX_PAGE_LIMIT

log = logging.getLogger(__name__)


class OlindaError(RuntimeError):
    """A API Olinda respondeu com algo fora do formato OData esperado."""


def month_range(start: int, end: int) -> Iterator[int]:
    """Meses AAAAMM de `start` a `end`, inclusive."""
    year, month = divmod(start, 100)
    while year * 100 + month <= end:
        yield year * 100 + month
        month += 1
        if month > 12:
            year, month = year + 1, 1


def shift_month(yyyymm: int, delta: int) -> int:
    """Soma `delta` meses (pode ser negativo) a um AAAAMM."""
    year, month = divmod(yyyymm, 100)
    index = year * 12 + (month - 1) + delta
    return (index // 12) * 100 + index % 12 + 1


def fetch_month(
    session: requests.Session,
    month: int,
    entity: str = PIX_ENTITY,
    limit: int = PIX_PAGE_LIMIT,
    timeout: int = 120,
) -> list[dict]:
    """Linhas de um mês, com valores numéricos preservados como string (camada raw)."""
    url = OLINDA_PIX_URL.format(entity=entity, month=month)
    # Montada à mão: `params=` codificaria o espaço como '+', que a Olinda rejeita (400).
    query = f"$format=json&$top={limit}&$filter=AnoMes%20eq%20{month}"
    resp = session.get(f"{url}?{query}", timeout=timeout)
    resp.raise_for_status()
    # parse_float/parse_int=str mantém "9560228.10" exatamente como veio (sem float).
    payload = json.loads(resp.content, parse_float=str, parse_int=str)
    rows = payload.get("value") if isinstance(payload, dict) else None
    if not isinstance(rows, list):
        raise OlindaError(f"resposta inesperada para {entity} {month}: {resp.text[:200]}")
    if len(rows) >= limit:
        raise OlindaError(
            f"{entity} {month}: {len(rows)} linhas atingiram o teto; resposta truncada?"
        )
    if rows and any(str(r.get("AnoMes")) != str(month) for r in rows):
        raise OlindaError(f"{entity} {month}: linhas de outro mês no resultado do filtro")
    log.info("pix %s %s: %d linhas", entity, month, len(rows))
    return rows
