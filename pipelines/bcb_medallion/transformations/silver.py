"""Silver: observações tipadas, com chave (series_code, obs_date) e revisões sobrescrevendo."""

from pyspark import pipelines as dp
from utilities.logic import known_series_expectation, type_observations

CATALOG = spark.conf.get("bcb.catalog")  # noqa: F821
TARGET = f"{CATALOG}.silver.sgs_observations"


# Política de cada expectation:
# - série desconhecida: FAIL. Erro de configuração/ingestão; parar é melhor que publicar lixo.
# - data inválida: FAIL. Faz parte da chave; se não parseia, o formato da API mudou.
# - valor não numérico: DROP (métrica no event log). Uma observação ruim isolada não deve
#   parar a atualização das demais séries.
@dp.temporary_view(name="sgs_typed")
@dp.expect_or_fail("known_series", known_series_expectation())
@dp.expect_or_fail("valid_date", "obs_date IS NOT NULL")
@dp.expect_or_drop("numeric_value", "value IS NOT NULL")
def sgs_typed():
    return type_observations(spark.readStream.table(f"{CATALOG}.bronze.sgs_raw"))  # noqa: F821


dp.create_streaming_table(
    name=TARGET,
    comment="Observações do SGS tipadas e deduplicadas (SCD tipo 1; a revisão mais recente vence).",
)

# O BCB revisa valores recentes e o ingestor relê a janela de lookback a cada execução:
# a linha com maior `_ingested_at` para a mesma chave sobrescreve as anteriores.
dp.create_auto_cdc_flow(
    target=TARGET,
    source="sgs_typed",
    keys=["series_code", "obs_date"],
    sequence_by="_ingested_at",
    stored_as_scd_type=1,
)
