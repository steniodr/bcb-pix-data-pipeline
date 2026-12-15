"""Gold operacional: frescor de cada série, para o painel de qualidade do dashboard."""

from pyspark import pipelines as dp
from utilities import logic

CATALOG = spark.conf.get("bcb.catalog")  # noqa: F821


@dp.materialized_view(
    name=f"{CATALOG}.gold.series_freshness",
    comment="Por série: última data de referência, última ingestão e total de linhas na silver.",
)
def series_freshness():
    return logic.series_freshness(
        spark.read.table(f"{CATALOG}.silver.sgs_observations"),  # noqa: F821
        spark.read.table(f"{CATALOG}.silver.pix_municipio_monthly"),  # noqa: F821
        spark.read.table(f"{CATALOG}.silver.population_state_yearly"),  # noqa: F821
    )
