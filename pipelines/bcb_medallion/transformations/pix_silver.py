"""Silver do PIX: município/mês tipado; a revisão mais recente da Olinda sobrescreve a anterior."""

from pyspark import pipelines as dp
from utilities.logic import type_pix_municipio

CATALOG = spark.conf.get("bcb.catalog")  # noqa: F821
TARGET = f"{CATALOG}.silver.pix_municipio_monthly"


# Política de cada expectation:
# - mês inválido / município sem código: FAIL. Os dois formam a chave; se não parseiam, o
#   formato da API mudou e publicar daria linhas sem identidade.
# - valores/quantidades nulos ou negativos: DROP (métrica no event log). Uma linha ruim isolada
#   não deve parar a atualização dos demais municípios.
@dp.temporary_view(name="pix_municipio_typed")
@dp.expect_or_fail("valid_month", "month IS NOT NULL")
@dp.expect_or_fail("valid_municipality", "municipality_code IS NOT NULL")
@dp.expect_or_drop(
    "valid_amounts",
    "vl_payer_pf >= 0 AND vl_payer_pj >= 0 AND qt_payer_pf >= 0 AND qt_payer_pj >= 0",
)
def pix_municipio_typed():
    return type_pix_municipio(
        spark.readStream.table(f"{CATALOG}.bronze.pix_municipio_raw")  # noqa: F821
    )


dp.create_streaming_table(
    name=TARGET,
    comment="PIX por município e mês, tipado e deduplicado (SCD tipo 1).",
)

dp.create_auto_cdc_flow(
    target=TARGET,
    source="pix_municipio_typed",
    keys=["month", "municipality_code"],
    sequence_by="_ingested_at",
    stored_as_scd_type=1,
)
