"""Silver da população: UF e ano tipados; o snapshot mais recente do IBGE sobrescreve o antigo."""

from pyspark import pipelines as dp
from utilities.logic import type_population

CATALOG = spark.conf.get("bcb.catalog")  # noqa: F821
TARGET = f"{CATALOG}.silver.population_state_yearly"


# Política: UF e ano formam a chave, então ilegíveis derrubam a atualização (FAIL, formato da
# API mudou). População não positiva é descartada (DROP): um valor ruim não deve parar o resto.
@dp.temporary_view(name="population_typed")
@dp.expect_or_fail("valid_state", "state_code IS NOT NULL")
@dp.expect_or_fail("valid_year", "year IS NOT NULL")
@dp.expect_or_drop("positive_population", "population > 0")
def population_typed():
    return type_population(
        spark.readStream.table(f"{CATALOG}.bronze.ibge_population_raw")  # noqa: F821
    )


dp.create_streaming_table(
    name=TARGET,
    comment="População residente por UF e ano (estimativas e Censo 2022), SCD tipo 1.",
)

dp.create_auto_cdc_flow(
    target=TARGET,
    source="population_typed",
    keys=["state_code", "year"],
    sequence_by="_ingested_at",
    stored_as_scd_type=1,
)
