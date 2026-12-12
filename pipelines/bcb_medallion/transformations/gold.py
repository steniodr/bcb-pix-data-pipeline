"""Gold: indicadores prontos para o dashboard (materialized views)."""

from pyspark import pipelines as dp
from utilities import logic

CATALOG = spark.conf.get("bcb.catalog")  # noqa: F821
SILVER = f"{CATALOG}.silver.sgs_observations"


def _silver():
    return spark.read.table(SILVER)  # noqa: F821


@dp.materialized_view(name=f"{CATALOG}.gold.selic_daily", comment="Meta Selic (% a.a.) por dia.")
def selic_daily():
    return logic.selic_daily(_silver())


@dp.materialized_view(
    name=f"{CATALOG}.gold.ipca_12m",
    comment="IPCA mensal e acumulado em 12 meses (nulo sem 12 meses consecutivos).",
)
def ipca_12m():
    return logic.ipca_12m(_silver())


@dp.materialized_view(
    name=f"{CATALOG}.gold.real_interest_monthly",
    comment="Juro real ex-post: Selic meta no fim do mês vs IPCA 12 meses.",
)
def real_interest_monthly():
    return logic.real_interest_monthly(_silver(), logic.ipca_12m(_silver()))


@dp.materialized_view(
    name=f"{CATALOG}.gold.usdbrl_monthly",
    comment="USD/BRL (PTAX venda): média mensal e volatilidade dos retornos log diários.",
)
def usdbrl_monthly():
    return logic.usdbrl_monthly(_silver())
