"""Configuração estática: quais séries do SGS são ingeridas e como."""

from dataclasses import dataclass
from datetime import date


@dataclass(frozen=True)
class SgsSeries:
    code: int
    name: str
    frequency: str  # "daily" | "monthly"
    backfill_start: date


# Códigos do catálogo SGS do BCB (https://dadosabertos.bcb.gov.br).
SGS_SERIES: dict[int, SgsSeries] = {
    s.code: s
    for s in (
        SgsSeries(432, "selic_target", "daily", date(1999, 3, 5)),
        SgsSeries(433, "ipca_monthly", "monthly", date(1980, 1, 1)),
        SgsSeries(1, "usd_brl_ptax_sell", "daily", date(1984, 11, 28)),
    )
}

SGS_BASE_URL = "https://api.bcb.gov.br/dados/serie/bcdata.sgs.{code}/dados"

# O BCB revisa valores recentes, então toda execução relê estes dias antes do watermark.
LOOKBACK_DAYS = 10

# A API do SGS rejeita intervalos maiores que 10 anos.
MAX_WINDOW_YEARS = 10
