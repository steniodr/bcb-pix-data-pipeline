"""Testes da lógica de transformação (silver/gold) com uma sessão Spark local.

Exigem `pip install -e '.[spark]'` e Java 17+; sem isso o módulo é pulado.
"""

import sys
from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest

pytest.importorskip("pyspark")
sys.path.insert(0, str(Path(__file__).parents[1] / "pipelines" / "bcb_medallion"))

from utilities import logic  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    s = (
        SparkSession.builder.master("local[1]")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield s
    s.stop()


def bronze_df(spark, rows):
    cols = ["data", "valor", "series_code", "series_name", "_ingested_at", "_source_file"]
    return spark.createDataFrame(rows, ",".join(f"{c} string" for c in cols))


def silver_df(spark, rows):
    """rows: (series_code, obs_date, value)."""
    return spark.createDataFrame(
        [(c, d, Decimal(str(v))) for c, d, v in rows],
        "series_code int, obs_date date, value decimal(18,6)",
    )


def test_type_observations_valid_and_invalid(spark):
    df = bronze_df(
        spark,
        [
            ("05/12/2025", "15.00", "432", "selic", "2025-12-06T01:00:00+00:00", "f1"),
            ("31/02/2025", "15.00", "432", "selic", "2025-12-06T01:00:00+00:00", "f1"),
            ("06/12/2025", "abc", "432", "selic", "2025-12-06T01:00:00+00:00", "f1"),
            ("07/12/2025", "", "432", "selic", "2025-12-06T01:00:00+00:00", "f1"),
        ],
    )
    rows = logic.type_observations(df).collect()
    assert rows[0].obs_date == date(2025, 12, 5)
    assert rows[0].value == Decimal("15.000000")
    assert rows[0].series_code == 432
    assert rows[1].obs_date is None  # data inválida -> NULL (a silver falha por expectation)
    assert rows[2].value is None  # valor não numérico -> NULL (a silver descarta)
    assert rows[3].value is None  # string vazia também


def test_known_series_expectation():
    assert logic.known_series_expectation() == "series_code IN (432, 433, 1)"


def test_ipca_12m_compounds_and_needs_12_months(spark):
    # 13 meses de 1% ao mês: só os meses 12 e 13 têm janela completa.
    months = [date(2024 + (m // 12), m % 12 + 1, 1) for m in range(13)]
    out = logic.ipca_12m(silver_df(spark, [(433, d, 1.0) for d in months])).orderBy("month")
    vals = [r.ipca_12m_pct for r in out.collect()]
    assert vals[:11] == [None] * 11
    assert vals[11] == pytest.approx(Decimal("12.682503"), abs=Decimal("0.000002"))
    assert vals[12] == pytest.approx(Decimal("12.682503"), abs=Decimal("0.000002"))


def test_ipca_12m_gap_gives_null(spark):
    # Falta o mês 2024-06: nenhuma janela de 12 linhas cobre 12 meses consecutivos.
    months = [date(2024 + (m // 12), m % 12 + 1, 1) for m in range(13) if m != 5]
    out = logic.ipca_12m(silver_df(spark, [(433, d, 1.0) for d in months]))
    assert all(r.ipca_12m_pct is None for r in out.collect())


def test_real_interest_uses_end_of_month_selic(spark):
    months = [date(2024 + (m // 12), m % 12 + 1, 1) for m in range(12)]
    rows = [(433, d, 1.0) for d in months]
    # Dezembro/2024: Selic muda de 12 para 10 no último dia; deve valer o último valor.
    rows += [(432, date(2024, 12, 2), 12.0), (432, date(2024, 12, 30), 10.0)]
    silver = silver_df(spark, rows)
    out = logic.real_interest_monthly(silver, logic.ipca_12m(silver)).collect()
    assert len(out) == 1
    expected = ((1.10 / 1.126825) - 1) * 100
    assert float(out[0].real_interest_pct) == pytest.approx(expected, abs=1e-4)
    assert out[0].selic_target_pct == Decimal("10.000000")


def test_usdbrl_monthly_volatility_uses_previous_month_close(spark):
    silver = silver_df(
        spark,
        [
            (1, date(2025, 1, 30), 5.0),
            (1, date(2025, 2, 3), 5.5),
            (1, date(2025, 2, 4), 5.5),
        ],
    )
    out = {r.month: r for r in logic.usdbrl_monthly(silver).collect()}
    feb = out[date(2025, 2, 1)]
    assert feb.n_days == 2
    assert feb.avg_rate == pytest.approx(5.5)
    # Retornos de fev.: ln(5.5/5.0) e 0 -> desvio padrão amostral definido (2 pontos).
    assert feb.volatility_daily == pytest.approx(0.0953102 / (2**0.5), rel=1e-4)
    assert feb.volatility_annualized == pytest.approx(feb.volatility_daily * 252**0.5)
    assert out[date(2025, 1, 1)].volatility_daily is None  # um único retorno nulo
