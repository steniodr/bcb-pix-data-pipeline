"""Bronze: JSON Lines da landing zone, tudo como string, mais o arquivo de origem."""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from utilities.logic import BRONZE_SCHEMA

CATALOG = spark.conf.get("bcb.catalog")  # noqa: F821
LANDING = spark.conf.get("bcb.landing_path")  # noqa: F821  ex.: /Volumes/bcb/landing/raw


@dp.table(
    name=f"{CATALOG}.bronze.sgs_raw",
    comment="Observações do SGS exatamente como o ingestor as gravou (strings) + linhagem.",
)
def sgs_raw():
    return (
        spark.readStream.format("cloudFiles")  # noqa: F821
        .option("cloudFiles.format", "json")
        # `series_code` existe no corpo do JSON e também na pasta (series_code=432/):
        # desliga a inferência de partições para não haver conflito de colunas.
        .option("cloudFiles.partitionColumns", "")
        .schema(BRONZE_SCHEMA)
        .load(f"{LANDING}/sgs/")
        .select("*", F.col("_metadata.file_path").alias("_source_file"))
    )
