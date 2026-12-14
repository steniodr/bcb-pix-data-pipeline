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

# --- PIX (API OData Olinda, serviço Pix_DadosAbertos) ---------------------------------------
OLINDA_PIX_URL = (
    "https://olinda.bcb.gov.br/olinda/servico/Pix_DadosAbertos/versao/v1/odata/"
    "{entity}(DataBase='{month}')"
)

# Entidade do $metadata usada na fase 5: valores e quantidades por município e mês.
PIX_ENTITY = "TransacoesPixPorMunicipio"
# Início do Pix (nov/2020): a API não devolve nada antes de 202011. O primeiro run busca ~74
# meses, um por requisição (~10 s cada, uns 12 min no total).
PIX_BACKFILL_START = 202011

# Quantos meses antes do watermark são relidos a cada execução (o mês corrente é publicado
# parcial e pode ser revisado; 2 é uma suposição conservadora, não medida).
PIX_LOOKBACK_MONTHS = 2

# Teto de linhas por requisição. Um mês tem ~5,6 mil linhas (um por município); se vier
# exatamente o teto, a resposta pode ter sido truncada e a execução falha.
PIX_PAGE_LIMIT = 100_000

# --- IBGE: população por UF (para o per capita do PIX) --------------------------------------
IBGE_AGREGADOS_URL = "https://servicodados.ibge.gov.br/api/v3/agregados"

# (tabela, variável, períodos, nome). A tabela 6579 (estimativas) não tem 2022 e 2023, e a série
# é rebaseada depois do Censo 2022; por isso o Censo (tabela 4709) entra para cobrir 2022.
IBGE_POPULATION_SOURCES = (
    ("6579", "9324", "all", "estimate"),
    ("4709", "93", "2022", "census"),
)
