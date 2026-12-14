"""Bronze da população (IBGE): JSON Lines de `ibge/population/`, tudo string, mais o arquivo."""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from utilities.logic import POPULATION_BRONZE_SCHEMA

CATALOG = spark.conf.get("bcb.catalog")  # noqa: F821
LANDING = spark.conf.get("bcb.landing_path")  # noqa: F821


@dp.table(
    name=f"{CATALOG}.bronze.ibge_population_raw",
    comment="População residente por UF e ano (IBGE) como a API devolveu (strings) + linhagem.",
)
def ibge_population_raw():
    return (
        spark.readStream.format("cloudFiles")  # noqa: F821
        .option("cloudFiles.format", "json")
        .option("cloudFiles.partitionColumns", "")
        .schema(POPULATION_BRONZE_SCHEMA)
        .load(f"{LANDING}/ibge/population/")
        .select("*", F.col("_metadata.file_path").alias("_source_file"))
    )
