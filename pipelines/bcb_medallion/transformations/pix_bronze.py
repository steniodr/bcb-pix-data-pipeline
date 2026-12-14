"""Bronze do PIX: JSON Lines de `pix/TransacoesPixPorMunicipio/`, tudo string, mais o arquivo."""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from utilities.logic import PIX_BRONZE_SCHEMA

CATALOG = spark.conf.get("bcb.catalog")  # noqa: F821
LANDING = spark.conf.get("bcb.landing_path")  # noqa: F821


@dp.table(
    name=f"{CATALOG}.bronze.pix_municipio_raw",
    comment="Transações PIX por município/mês como a Olinda as devolveu (strings) + linhagem.",
)
def pix_municipio_raw():
    return (
        spark.readStream.format("cloudFiles")  # noqa: F821
        .option("cloudFiles.format", "json")
        # a pasta tem `ingest_date=` (partição do Hive); sem inferência, só o schema explícito
        .option("cloudFiles.partitionColumns", "")
        .schema(PIX_BRONZE_SCHEMA)
        .load(f"{LANDING}/pix/TransacoesPixPorMunicipio/")
        .select("*", F.col("_metadata.file_path").alias("_source_file"))
    )
