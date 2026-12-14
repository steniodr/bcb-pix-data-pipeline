"""Gold do PIX: indicadores por estado para o dashboard."""

from pyspark import pipelines as dp
from utilities import logic

CATALOG = spark.conf.get("bcb.catalog")  # noqa: F821


@dp.materialized_view(
    name=f"{CATALOG}.gold.pix_state_monthly",
    comment=(
        "PIX por estado e mês: valor e quantidade (lado pagador), crescimento mês a mês e "
        "per capita (população IBGE do ano, ou do ano anterior mais recente)."
    ),
)
def pix_state_monthly():
    monthly = logic.pix_state_monthly(
        spark.read.table(f"{CATALOG}.silver.pix_municipio_monthly")  # noqa: F821
    )
    population = spark.read.table(f"{CATALOG}.silver.population_state_yearly")  # noqa: F821
    return logic.add_per_capita(monthly, population)
