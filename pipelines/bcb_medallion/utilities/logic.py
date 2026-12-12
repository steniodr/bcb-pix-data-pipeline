"""Lógica de transformação pura (DataFrame -> DataFrame), sem dependência do runtime de pipelines.

Fica separada dos arquivos que declaram tabelas (`transformations/`) para ser testada com uma
sessão Spark local, sem Databricks.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

# Séries SGS conhecidas (espelha `bcb_ingest.config.SGS_SERIES`).
SELIC_META, IPCA_MENSAL, USD_PTAX_VENDA = 432, 433, 1
KNOWN_SERIES = (SELIC_META, IPCA_MENSAL, USD_PTAX_VENDA)

# Bronze: tudo string, exatamente como o ingestor grava (inclusive `series_code`, número no JSON).
BRONZE_SCHEMA = StructType(
    [
        StructField(name, StringType())
        for name in (
            "data",
            "valor",
            "series_code",
            "series_name",
            "_request_start",
            "_request_end",
            "_ingested_at",
            "_source",
        )
    ]
)

TRADING_DAYS = 252


def type_observations(df: DataFrame) -> DataFrame:
    """Bronze (strings) -> observações tipadas.

    Usa funções `try_*`: o Spark 4 roda em modo ANSI e um valor inválido derrubaria a query.
    Valores inválidos viram NULL e são tratados pelas expectations da silver.
    """
    return df.select(
        F.expr("try_cast(series_code AS INT)").alias("series_code"),
        "series_name",
        F.expr("CAST(try_to_timestamp(data, 'dd/MM/yyyy') AS DATE)").alias("obs_date"),
        F.expr("try_cast(valor AS DECIMAL(18,6))").alias("value"),
        F.expr("try_cast(_ingested_at AS TIMESTAMP)").alias("_ingested_at"),
        "_source_file",
    )


def known_series_expectation() -> str:
    return f"series_code IN ({', '.join(str(c) for c in KNOWN_SERIES)})"


def _series(silver: DataFrame, code: int) -> DataFrame:
    return silver.where(F.col("series_code") == code)


def selic_daily(silver: DataFrame) -> DataFrame:
    return _series(silver, SELIC_META).select("obs_date", F.col("value").alias("selic_target_pct"))


def ipca_12m(silver: DataFrame) -> DataFrame:
    """IPCA acumulado em 12 meses: exp(soma(ln(1 + m/100))) - 1.

    Só é calculado com 12 meses consecutivos na janela; senão fica NULL (início da série ou lacuna).
    """
    monthly = _series(silver, IPCA_MENSAL).select(
        F.date_trunc("month", "obs_date").cast("date").alias("month"),
        F.col("value").cast("double").alias("ipca_monthly_pct"),
    )
    w = Window.orderBy("month").rowsBetween(-11, 0)
    log_sum = F.sum(F.log(1 + F.col("ipca_monthly_pct") / 100)).over(w)
    complete = (F.count("*").over(w) == 12) & (
        F.months_between(F.max("month").over(w), F.min("month").over(w)) == 11
    )
    return monthly.select(
        "month",
        F.col("ipca_monthly_pct").cast("decimal(18,6)"),
        F.when(complete, ((F.exp(log_sum) - 1) * 100).cast("decimal(18,6)")).alias("ipca_12m_pct"),
    )


def real_interest_monthly(silver: DataFrame, ipca: DataFrame) -> DataFrame:
    """Juro real ex-post: (1 + Selic meta no fim do mês) / (1 + IPCA 12m) - 1."""
    w = Window.partitionBy("month").orderBy(F.col("obs_date").desc())
    selic_eom = (
        selic_daily(silver)
        .withColumn("month", F.date_trunc("month", "obs_date").cast("date"))
        .withColumn("_rn", F.row_number().over(w))
        .where("_rn = 1")
        .select("month", "selic_target_pct")
    )
    joined = selic_eom.join(ipca.select("month", "ipca_12m_pct"), "month")
    real = (1 + F.col("selic_target_pct").cast("double") / 100) / (
        1 + F.col("ipca_12m_pct").cast("double") / 100
    ) - 1
    return joined.where(F.col("ipca_12m_pct").isNotNull()).select(
        "month",
        "selic_target_pct",
        "ipca_12m_pct",
        (real * 100).cast("decimal(18,6)").alias("real_interest_pct"),
    )


def usdbrl_monthly(silver: DataFrame) -> DataFrame:
    """Média, mín., máx. e volatilidade (desvio padrão dos retornos log diários) por mês.

    Os retornos são calculados na série inteira antes de agrupar, então o primeiro dia do mês
    usa o fechamento do mês anterior.
    """
    w = Window.orderBy("obs_date")
    daily = _series(silver, USD_PTAX_VENDA).select(
        "obs_date", F.col("value").cast("double").alias("rate")
    )
    daily = daily.withColumn("log_return", F.log(F.col("rate") / F.lag("rate").over(w)))
    return (
        daily.groupBy(F.date_trunc("month", "obs_date").cast("date").alias("month"))
        .agg(
            F.avg("rate").alias("avg_rate"),
            F.min("rate").alias("min_rate"),
            F.max("rate").alias("max_rate"),
            F.stddev_samp("log_return").alias("volatility_daily"),
            F.count("rate").alias("n_days"),
        )
        .withColumn("volatility_annualized", F.col("volatility_daily") * (TRADING_DAYS**0.5))
        .orderBy("month")
    )
