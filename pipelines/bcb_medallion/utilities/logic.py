"""Lógica de transformação pura (DataFrame -> DataFrame), sem dependência do runtime de pipelines.

Fica separada dos arquivos que declaram tabelas (`transformations/`) para ser testada com uma
sessão Spark local, sem Databricks.
"""

from __future__ import annotations

from datetime import date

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
REAL_PLAN_START = date(1994, 7, 1)  # troca de moeda: Cruzeiro Real -> Real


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
    # no primeiro dia do Real o "retorno" compararia duas moedas (2750 -> 1), então fica NULL
    daily = daily.withColumn(
        "log_return",
        F.when(
            F.col("obs_date") != F.lit(REAL_PLAN_START),
            F.log(F.col("rate") / F.lag("rate").over(w)),
        ),
    )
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


# --- PIX: transações por município e mês (API Olinda) ------------------------------------------

PIX_VALUE_COLS = ("VL_PagadorPF", "VL_PagadorPJ", "VL_RecebedorPF", "VL_RecebedorPJ")
PIX_COUNT_COLS = ("QT_PagadorPF", "QT_PagadorPJ", "QT_RecebedorPF", "QT_RecebedorPJ")
PIX_PEOPLE_COLS = (
    "QT_PES_PagadorPF",
    "QT_PES_PagadorPJ",
    "QT_PES_RecebedorPF",
    "QT_PES_RecebedorPJ",
)

# Bronze: tudo string, como o ingestor grava (inclusive os números, que a Olinda manda como JSON).
PIX_BRONZE_SCHEMA = StructType(
    [
        StructField(name, StringType())
        for name in (
            "AnoMes",
            "Municipio_Ibge",
            "Municipio",
            "Estado_Ibge",
            "Estado",
            "Sigla_Regiao",
            "Regiao",
            *PIX_VALUE_COLS,
            *PIX_COUNT_COLS,
            *PIX_PEOPLE_COLS,
            "_request_month",
            "_ingested_at",
            "_source",
        )
    ]
)


UNASSIGNED_CODE = 0  # código do balde "não informado" (a API manda código nulo e Municipio='N/D')


def type_pix_municipio(df: DataFrame) -> DataFrame:
    """Bronze (strings) -> município/mês tipado. Inválido vira NULL (try_*), como nas séries SGS.

    A Olinda inclui todo mês uma linha `N/D` / `NAO INFORMADO` sem código IBGE, com valores
    relevantes (bilhões). Descartá-la subestimaria o total; ela vira o balde explícito
    `UNASSIGNED_CODE` (município e estado = 0). Só `N/D` recebe isso: um código ilegível em
    outro município continua NULL e derruba a expectation `valid_municipality`.
    """
    unassigned = F.col("Municipio") == "N/D"
    values = [F.expr(f"try_cast({c} AS DECIMAL(20,2))").alias(_snake(c)) for c in PIX_VALUE_COLS]
    counts = [F.expr(f"try_cast({c} AS BIGINT)").alias(_snake(c)) for c in PIX_COUNT_COLS]
    people = [F.expr(f"try_cast({c} AS BIGINT)").alias(_snake(c)) for c in PIX_PEOPLE_COLS]
    return df.select(
        F.expr("CAST(try_to_timestamp(AnoMes, 'yyyyMM') AS DATE)").alias("month"),
        F.coalesce(
            F.expr("try_cast(Municipio_Ibge AS INT)"),
            F.when(unassigned, F.lit(UNASSIGNED_CODE)),
        ).alias("municipality_code"),
        F.col("Municipio").alias("municipality"),
        F.coalesce(
            F.expr("try_cast(Estado_Ibge AS INT)"),
            F.when(unassigned, F.lit(UNASSIGNED_CODE)),
        ).alias("state_code"),
        F.col("Estado").alias("state"),
        F.col("Sigla_Regiao").alias("region_code"),
        F.col("Regiao").alias("region"),
        *values,
        *counts,
        *people,
        F.expr("try_cast(_ingested_at AS TIMESTAMP)").alias("_ingested_at"),
        "_source_file",
    )


def _snake(name: str) -> str:
    """VL_PagadorPF -> vl_payer_pf; QT_PES_RecebedorPJ -> qt_pes_receiver_pj."""
    return (
        name.replace("Pagador", "payer")
        .replace("Recebedor", "receiver")
        .lower()
        .replace("payerpf", "payer_pf")
        .replace("payerpj", "payer_pj")
        .replace("receiverpf", "receiver_pf")
        .replace("receiverpj", "receiver_pj")
    )


def pix_state_monthly(silver: DataFrame, today: date | None = None) -> DataFrame:
    """Valor e quantidade de transações por estado e mês, com crescimento sobre o mês anterior.

    Totais usam o lado do PAGADOR: cada transação tem um pagador e um recebedor, então somar os
    dois lados contaria tudo em dobro. O mês anterior só entra se for exatamente o mês anterior
    no calendário (lacuna nos dados -> crescimento NULL, não um falso salto).

    A Olinda publica o mês corrente parcial: `is_partial_month` marca o mês de `today` (ou de
    hoje) em diante, para o dashboard não mostrar a queda aparente como crescimento real.
    """
    agg = silver.groupBy("month", "state_code", "state", "region_code", "region").agg(
        F.sum("vl_payer_pf").alias("value_payer_pf"),
        F.sum("vl_payer_pj").alias("value_payer_pj"),
        F.sum(F.col("vl_payer_pf") + F.col("vl_payer_pj")).alias("total_value"),
        F.sum(F.col("qt_payer_pf") + F.col("qt_payer_pj")).alias("total_transactions"),
        F.countDistinct("municipality_code").alias("n_municipalities"),
    )
    return _with_growth(agg, ["state_code"], today)


def _with_growth(agg: DataFrame, keys: list[str], today: date | None) -> DataFrame:
    """Acrescenta crescimento sobre o mês anterior (por `keys`) e `is_partial_month`."""
    current_month = (
        F.lit(today.replace(day=1))
        if today
        else F.date_trunc("month", F.current_date()).cast("date")
    )
    w = Window.partitionBy(*keys).orderBy("month")
    prev_month = F.lag("month").over(w)
    prev_value = F.lag("total_value").over(w)
    prev_count = F.lag("total_transactions").over(w)
    consecutive = F.months_between("month", prev_month) == 1
    return agg.select(
        "*",
        F.when(consecutive, (F.col("total_value") / prev_value - 1) * 100)
        .cast("decimal(18,4)")
        .alias("value_mom_pct"),
        F.when(consecutive, (F.col("total_transactions") / prev_count - 1) * 100)
        .cast("decimal(18,4)")
        .alias("transactions_mom_pct"),
        (F.col("month") >= current_month).alias("is_partial_month"),
    )


PAYER_TOTAL = "Total"


def pix_state_payer_monthly(silver: DataFrame, today: date | None = None) -> DataFrame:
    """Como `pix_state_monthly`, em formato longo por tipo de pagador: `PF`, `PJ` e `Total`.

    A linha `Total` é materializada para que crescimento e per capita continuem corretos sob o
    filtro do dashboard (percentuais não se somam). Quem consulta precisa filtrar UM
    `payer_type`; somar os três contaria cada transação duas vezes.
    """
    by_payer = F.explode(
        F.array(
            *[
                F.struct(
                    F.lit(label).alias("payer_type"),
                    value.alias("value"),
                    count.alias("transactions"),
                )
                for label, value, count in (
                    ("PF", F.col("vl_payer_pf"), F.col("qt_payer_pf")),
                    ("PJ", F.col("vl_payer_pj"), F.col("qt_payer_pj")),
                    (
                        PAYER_TOTAL,
                        F.col("vl_payer_pf") + F.col("vl_payer_pj"),
                        F.col("qt_payer_pf") + F.col("qt_payer_pj"),
                    ),
                )
            ]
        )
    )
    keys = ["month", "state_code", "state", "region_code", "region"]
    agg = (
        silver.select(*keys, by_payer.alias("p"))
        .groupBy(*keys, F.col("p.payer_type").alias("payer_type"))
        .agg(
            F.sum("p.value").alias("total_value"),
            F.sum("p.transactions").alias("total_transactions"),
        )
    )
    return _with_growth(agg, ["state_code", "payer_type"], today)


# --- Frescor dos dados ---------------------------------------------------------------------------


def series_freshness(sgs: DataFrame, pix: DataFrame, population: DataFrame) -> DataFrame:
    """Uma linha por série: última data de referência, última ingestão e total de linhas."""
    sgs_names = F.create_map(
        *[
            F.lit(x)
            for x in (SELIC_META, "Selic meta", IPCA_MENSAL, "IPCA mensal", USD_PTAX_VENDA, "PTAX")
        ]
    )
    parts = (
        sgs.select(
            F.lit("BCB SGS").alias("source"),
            sgs_names[F.col("series_code")].alias("series"),
            F.col("obs_date").alias("reference_date"),
            "_ingested_at",
        ),
        pix.select(
            F.lit("BCB Olinda"),
            F.lit("PIX por município"),
            F.col("month"),
            "_ingested_at",
        ),
        population.select(
            F.lit("IBGE"),
            F.lit("População por UF"),
            F.make_date("year", F.lit(1), F.lit(1)),
            "_ingested_at",
        ),
    )
    return (
        parts[0]
        .unionByName(parts[1].toDF(*parts[0].columns))
        .unionByName(parts[2].toDF(*parts[0].columns))
        .groupBy("source", "series")
        .agg(
            F.max("reference_date").alias("last_reference_date"),
            F.max("_ingested_at").alias("last_ingested_at"),
            F.count("*").alias("n_rows"),
        )
    )


# --- IBGE: população por UF (per capita do PIX) --------------------------------------------------

POPULATION_BRONZE_SCHEMA = StructType(
    [
        StructField(name, StringType())
        for name in (
            "state_code",
            "state_name",
            "year",
            "population",
            "kind",
            "_ingested_at",
            "_source",
        )
    ]
)


def type_population(df: DataFrame) -> DataFrame:
    """Bronze (strings) -> população tipada por UF e ano. Inválido vira NULL (try_cast)."""
    return df.select(
        F.expr("try_cast(state_code AS INT)").alias("state_code"),
        "state_name",
        F.expr("try_cast(year AS INT)").alias("year"),
        F.expr("try_cast(population AS BIGINT)").alias("population"),
        "kind",
        F.expr("try_cast(_ingested_at AS TIMESTAMP)").alias("_ingested_at"),
        "_source_file",
    )


def add_per_capita(state_monthly: DataFrame, population: DataFrame) -> DataFrame:
    """Junta a população da UF e calcula valor e transações per capita no mês.

    Usa a população do ano do mês ou, se não houver, a do ano disponível mais recente anterior
    (as estimativas do IBGE não têm 2022 nem 2023; o Censo 2022 cobre 2022 e vale para 2023).
    `population_year` mostra qual ano foi usado. O balde "não informado" (UF 0) não tem
    população e fica com NULL, em vez de um per capita sem sentido.
    """
    pop = population.select("state_code", F.col("year").alias("population_year"), "population")
    candidates = state_monthly.withColumn("_year", F.year("month")).join(
        pop,
        (state_monthly["state_code"] == pop["state_code"])
        & (pop["population_year"] <= F.year(state_monthly["month"])),
        "left",
    )
    keys = [state_monthly["state_code"], state_monthly["month"]]
    if "payer_type" in state_monthly.columns:
        keys.append(state_monthly["payer_type"])
    w = Window.partitionBy(*keys).orderBy(F.col("population_year").desc_nulls_last())
    latest = (
        candidates.withColumn("_rn", F.row_number().over(w))
        .where("_rn = 1")
        .drop("_rn", "_year", pop["state_code"])
    )
    return latest.withColumn(
        "value_per_capita",
        (F.col("total_value") / F.col("population")).cast("decimal(18,4)"),
    ).withColumn(
        "transactions_per_capita",
        (F.col("total_transactions") / F.col("population")).cast("decimal(18,4)"),
    )
