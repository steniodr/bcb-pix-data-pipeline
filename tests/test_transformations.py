"""Testes da lógica de transformação (silver/gold) com uma sessão Spark local.

Exigem `pip install -e '.[spark]'` e Java 17+; sem isso o módulo é pulado.
"""

import sys
from datetime import date, datetime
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


# --- PIX ---------------------------------------------------------------------------------------

PIX_COLS = [
    *(["AnoMes", "Municipio_Ibge", "Municipio", "Estado_Ibge", "Estado", "Sigla_Regiao", "Regiao"]),
    *logic.PIX_VALUE_COLS,
    *logic.PIX_COUNT_COLS,
    *logic.PIX_PEOPLE_COLS,
    "_ingested_at",
    "_source_file",
]


def pix_bronze_row(**over):
    base = dict(
        AnoMes="202611",
        Municipio_Ibge="1501956",
        Municipio="CACHOEIRA DO PIRIÁ",
        Estado_Ibge="15",
        Estado="PARÁ",
        Sigla_Regiao="NO",
        Regiao="NORTE",
        VL_PagadorPF="87064841.82",
        VL_PagadorPJ="34525129.67",
        VL_RecebedorPF="85030684.94",
        VL_RecebedorPJ="1.00",
        QT_PagadorPF="453821",
        QT_PagadorPJ="14793",
        QT_RecebedorPF="1",
        QT_RecebedorPJ="1",
        QT_PES_PagadorPF="10",
        QT_PES_PagadorPJ="1",
        QT_PES_RecebedorPF="10",
        QT_PES_RecebedorPJ="1",
        _ingested_at="2026-12-13T22:00:00+00:00",
        _source_file="f1",
    )
    return tuple({**base, **over}[c] for c in PIX_COLS)


def test_type_pix_municipio_valid_row(spark):
    df = spark.createDataFrame([pix_bronze_row()], ",".join(f"{c} string" for c in PIX_COLS))
    row = logic.type_pix_municipio(df).collect()[0]
    assert row.month == date(2026, 11, 1)
    assert row.municipality_code == 1501956
    assert row.state == "PARÁ"
    assert row.vl_payer_pf == Decimal("87064841.82")
    assert row.qt_payer_pj == 14793
    assert row.qt_pes_receiver_pj == 1


def test_type_pix_municipio_invalid_values_become_null(spark):
    rows = [
        pix_bronze_row(AnoMes="2026-11"),
        pix_bronze_row(AnoMes="202613"),
        pix_bronze_row(Municipio_Ibge="x"),
        pix_bronze_row(VL_PagadorPF="abc", QT_PagadorPJ=""),
    ]
    df = spark.createDataFrame(rows, ",".join(f"{c} string" for c in PIX_COLS))
    out = logic.type_pix_municipio(df).collect()
    assert out[0].month is None
    assert out[1].month is None
    assert out[2].municipality_code is None
    assert out[3].vl_payer_pf is None and out[3].qt_payer_pj is None


def pix_silver_df(spark, rows):
    """rows: (month, state_code, municipality_code, vl_pf, vl_pj, qt_pf, qt_pj)."""
    return spark.createDataFrame(
        [
            (m, sc, f"UF{sc}", "SE", "SUDESTE", mc, Decimal(str(a)), Decimal(str(b)), c, d)
            for m, sc, mc, a, b, c, d in rows
        ],
        "month date, state_code int, state string, region_code string, region string, "
        "municipality_code int, vl_payer_pf decimal(20,2), vl_payer_pj decimal(20,2), "
        "qt_payer_pf bigint, qt_payer_pj bigint",
    )


def test_pix_state_monthly_sums_payer_side_and_growth(spark):
    silver = pix_silver_df(
        spark,
        [
            (date(2026, 1, 1), 35, 1, 100, 50, 10, 5),
            (date(2026, 1, 1), 35, 2, 100, 50, 10, 5),
            (date(2026, 2, 1), 35, 1, 150, 75, 12, 6),
            (date(2026, 2, 1), 35, 2, 150, 75, 12, 6),
        ],
    )
    jan, feb = logic.pix_state_monthly(silver).orderBy("month").collect()
    assert jan.total_value == Decimal("300.00")
    assert jan.total_transactions == 30
    assert jan.n_municipalities == 2
    assert jan.value_mom_pct is None  # primeiro mês: sem anterior
    assert feb.total_value == Decimal("450.00")
    assert feb.value_mom_pct == Decimal("50.0000")
    assert feb.transactions_mom_pct == Decimal("20.0000")


def test_pix_state_monthly_gap_in_months_gives_null_growth(spark):
    silver = pix_silver_df(
        spark,
        [
            (date(2026, 1, 1), 35, 1, 100, 0, 1, 0),
            (date(2026, 3, 1), 35, 1, 400, 0, 1, 0),  # fevereiro ausente
        ],
    )
    _, mar = logic.pix_state_monthly(silver).orderBy("month").collect()
    assert mar.value_mom_pct is None


def test_pix_state_monthly_keeps_states_separate(spark):
    silver = pix_silver_df(
        spark,
        [
            (date(2026, 1, 1), 35, 1, 100, 0, 1, 0),
            (date(2026, 2, 1), 35, 1, 200, 0, 1, 0),
            (date(2026, 1, 1), 33, 9, 10, 0, 1, 0),
            (date(2026, 2, 1), 33, 9, 15, 0, 1, 0),
        ],
    )
    out = {
        (r.state_code, r.month): r.value_mom_pct for r in logic.pix_state_monthly(silver).collect()
    }
    assert out[(35, date(2026, 2, 1))] == Decimal("100.0000")
    assert out[(33, date(2026, 2, 1))] == Decimal("50.0000")


def test_type_pix_municipio_unassigned_bucket_is_kept_with_code_zero(spark):
    nd = pix_bronze_row(
        Municipio_Ibge=None, Municipio="N/D", Estado_Ibge=None, Estado="NAO INFORMADO"
    )
    bad = pix_bronze_row(Municipio_Ibge=None, Municipio="OUTRA CIDADE")
    df = spark.createDataFrame([nd, bad], ",".join(f"{c} string" for c in PIX_COLS))
    unassigned, broken = logic.type_pix_municipio(df).collect()
    assert (unassigned.municipality_code, unassigned.state_code) == (0, 0)
    assert broken.municipality_code is None  # continua falhando a expectation


def test_pix_state_monthly_flags_current_month_as_partial(spark):
    silver = pix_silver_df(
        spark,
        [
            (date(2026, 11, 1), 35, 1, 100, 0, 1, 0),
            (date(2026, 12, 1), 35, 1, 40, 0, 1, 0),
        ],
    )
    nov, dec = logic.pix_state_monthly(silver, today=date(2026, 12, 13)).orderBy("month").collect()
    assert (nov.is_partial_month, dec.is_partial_month) == (False, True)


# --- População e per capita ----------------------------------------------------------------------


def test_type_population_valid_and_invalid(spark):
    cols = [
        "state_code",
        "state_name",
        "year",
        "population",
        "kind",
        "_ingested_at",
        "_source_file",
    ]
    rows = [
        ("15", "Pará", "2022", "8120131", "census", "2026-12-14T03:00:00+00:00", "f"),
        ("x", "Pará", "2022", "8120131", "census", "2026-12-14T03:00:00+00:00", "f"),
        ("15", "Pará", "20x2", "abc", "census", "2026-12-14T03:00:00+00:00", "f"),
    ]
    df = spark.createDataFrame(rows, ",".join(f"{c} string" for c in cols))
    ok, bad_state, bad_rest = logic.type_population(df).collect()
    assert (ok.state_code, ok.year, ok.population) == (15, 2022, 8120131)
    assert bad_state.state_code is None
    assert bad_rest.year is None and bad_rest.population is None


def monthly_df(spark, rows):
    """rows: (month, state_code, total_value, total_transactions)."""
    return spark.createDataFrame(
        [(m, sc, Decimal(str(v)), t) for m, sc, v, t in rows],
        "month date, state_code int, total_value decimal(38,2), total_transactions bigint",
    )


def population_df(spark, rows):
    return spark.createDataFrame(rows, "state_code int, year int, population bigint")


def test_add_per_capita_uses_same_year_population(spark):
    monthly = monthly_df(spark, [(date(2026, 3, 1), 35, 1000, 500)])
    pop = population_df(spark, [(35, 2025, 10), (35, 2026, 100)])
    row = logic.add_per_capita(monthly, pop).collect()[0]
    assert row.population == 100 and row.population_year == 2026
    assert row.value_per_capita == Decimal("10.0000")
    assert row.transactions_per_capita == Decimal("5.0000")


def test_add_per_capita_falls_back_to_latest_earlier_year(spark):
    # 2023 não existe nas estimativas do IBGE: vale o Censo 2022, não a estimativa 2021
    monthly = monthly_df(spark, [(date(2023, 5, 1), 35, 1000, 500)])
    pop = population_df(spark, [(35, 2021, 50), (35, 2022, 100), (35, 2024, 200)])
    row = logic.add_per_capita(monthly, pop).collect()[0]
    assert (row.population, row.population_year) == (100, 2022)


def test_add_per_capita_unassigned_bucket_and_no_duplicate_rows(spark):
    monthly = monthly_df(
        spark,
        [(date(2026, 3, 1), 35, 1000, 500), (date(2026, 3, 1), 0, 999, 9)],
    )
    pop = population_df(spark, [(35, 2025, 10), (35, 2026, 100)])
    out = {r.state_code: r for r in logic.add_per_capita(monthly, pop).collect()}
    assert len(out) == 2  # o join não multiplicou linhas
    assert out[0].population is None and out[0].value_per_capita is None
    assert out[35].population == 100


def test_pix_state_payer_monthly_splits_pf_pj_total(spark):
    cols = (
        "month date, state_code int, state string, region_code string, region string, "
        "vl_payer_pf decimal(20,2), vl_payer_pj decimal(20,2), qt_payer_pf long, qt_payer_pj long"
    )
    base = (35, "SAO PAULO", "SE", "SUDESTE")
    silver = spark.createDataFrame(
        [
            (date(2026, 1, 1), *base, Decimal("100"), Decimal("300"), 1, 3),
            (date(2026, 2, 1), *base, Decimal("150"), Decimal("300"), 2, 3),
        ],
        cols,
    )
    out = logic.pix_state_payer_monthly(silver, today=date(2026, 2, 15))
    population = spark.createDataFrame(
        [(35, 2026, 100)], "state_code int, year int, population long"
    )
    rows = {
        (r.month.month, r.payer_type): r for r in logic.add_per_capita(out, population).collect()
    }

    # o per capita não pode colapsar as três linhas de um mesmo estado/mês
    assert len(rows) == 6
    assert rows[2, "PF"].value_mom_pct == Decimal("50.0000")
    assert rows[2, "PJ"].value_mom_pct == Decimal("0.0000")
    assert rows[2, "Total"].total_value == Decimal("450.00")
    assert rows[2, "Total"].value_mom_pct == Decimal("12.5000")
    assert rows[2, "Total"].value_per_capita == Decimal("4.5000")
    assert rows[2, "PF"].total_transactions == 2
    assert rows[2, "PF"].is_partial_month


def test_series_freshness_takes_latest_per_series(spark):
    old, new = datetime(2026, 1, 1, 10), datetime(2026, 1, 2, 10)
    sgs = spark.createDataFrame(
        [(432, date(2026, 1, 1), new), (432, date(2026, 1, 2), old), (433, date(2025, 12, 1), old)],
        "series_code int, obs_date date, _ingested_at timestamp",
    )
    pix = spark.createDataFrame([(date(2025, 12, 1), new)], "month date, _ingested_at timestamp")
    population = spark.createDataFrame([(2025, old)], "year int, _ingested_at timestamp")

    rows = {r.series: r for r in logic.series_freshness(sgs, pix, population).collect()}

    assert set(rows) == {"Selic meta", "IPCA mensal", "PIX por município", "População por UF"}
    assert rows["Selic meta"].last_reference_date == date(2026, 1, 2)
    assert rows["Selic meta"].last_ingested_at == new
    assert rows["Selic meta"].n_rows == 2
    assert rows["População por UF"].last_reference_date == date(2025, 1, 1)


def test_usdbrl_monthly_ignores_return_across_the_currency_change(spark):
    rows = [
        (1, date(1994, 6, 30), 2750.0),
        (1, date(1994, 7, 1), 1.0),
        (1, date(1994, 7, 4), 1.0),
        (1, date(1994, 7, 5), 1.0),
    ]
    out = {r.month: r for r in logic.usdbrl_monthly(silver_df(spark, rows)).collect()}
    assert out[date(1994, 7, 1)].volatility_daily == 0.0
