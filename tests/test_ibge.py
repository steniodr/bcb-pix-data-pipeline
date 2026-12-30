import json
from datetime import UTC, datetime
from pathlib import Path

import pytest
import responses

from bcb_ingest.ibge import IbgeError, fetch_population, parse_population
from bcb_ingest.pipeline import run_population

FIX = Path(__file__).parent / "fixtures"
BASE = "https://servicodados.ibge.gov.br/api/v3/agregados"
NOW = datetime(2026, 12, 14, 3, 0, tzinfo=UTC)


def fixture(name: str):
    return json.loads((FIX / name).read_text(encoding="utf-8"))


def mock_ibge():
    responses.get(
        f"{BASE}/6579/periodos/all/variaveis/9324", json=fixture("ibge_pop_estimates_5y.json")
    )
    responses.get(
        f"{BASE}/4709/periodos/2022/variaveis/93", json=fixture("ibge_pop_census_2022.json")
    )


def test_parse_population_flattens_uf_and_year_keeping_strings():
    rows = parse_population(fixture("ibge_pop_census_2022.json"), "census")
    assert len(rows) == 3
    assert rows[0] == {
        "state_code": "11",
        "state_name": "Rondônia",
        "year": "2022",
        "population": "1581196",
        "kind": "census",
    }


def test_parse_population_keeps_every_year_of_the_series():
    rows = parse_population(fixture("ibge_pop_estimates_5y.json"), "estimate")
    years = {r["year"] for r in rows if r["state_code"] == "11"}
    # a API real não tem 2022 nem 2023 nas estimativas (o Censo cobre 2022)
    assert years == {"2020", "2021", "2024", "2025", "2026"}


def test_parse_population_rejects_unexpected_payload():
    with pytest.raises(IbgeError, match="inesperada"):
        parse_population({"erro": "x"}, "estimate")


@responses.activate
def test_fetch_population_merges_estimates_and_census(session):
    mock_ibge()
    rows = fetch_population(session)
    assert {r["kind"] for r in rows} == {"estimate", "census"}
    assert (
        "N3[all]" in responses.calls[0].request.url
        or "N3%5Ball%5D" in responses.calls[0].request.url
    )


@responses.activate
def test_fetch_population_fails_on_empty_table(session):
    responses.get(
        f"{BASE}/6579/periodos/all/variaveis/9324", json=[{"resultados": [{"series": []}]}]
    )
    with pytest.raises(IbgeError, match="nenhuma linha"):
        fetch_population(session)


@responses.activate
def test_run_population_writes_snapshot_with_lineage(writer, session):
    mock_ibge()
    n = run_population(writer, session, now=NOW)
    files = list(Path(writer.root).rglob("*.jsonl"))
    assert len(files) == 1
    assert "ibge/population/ingest_date=2026-12-14/" in files[0].as_posix()
    lines = [json.loads(line) for line in files[0].read_text(encoding="utf-8").splitlines()]
    assert len(lines) == n
    assert lines[0]["_ingested_at"] == NOW.isoformat()
    assert lines[0]["_source"] == "ibge_agregados"


def test_ibge_session_retries_on_forbidden():
    from bcb_ingest.cli import IBGE_RETRY_STATUS
    from bcb_ingest.sgs import build_session

    retry = build_session(retry_status=IBGE_RETRY_STATUS).get_adapter("https://x").max_retries
    assert 403 in retry.status_forcelist
    assert retry.raise_on_status is False


@responses.activate
def test_cli_ibge_keeps_previous_snapshot_when_ibge_refuses(tmp_path, capsys):
    from bcb_ingest.cli import main

    responses.get(f"{BASE}/6579/periodos/all/variaveis/9324", status=403)
    assert main(["ibge", "--target", "local", "--root", str(tmp_path)]) == 0
    assert not list(tmp_path.rglob("*.jsonl"))
    assert "::warning title=IBGE indisponível::" in capsys.readouterr().out


def test_build_session_limits_read_retries_separately():
    from bcb_ingest.sgs import build_session

    retry = build_session(total_retries=6, read_retries=1).get_adapter("https://x").max_retries
    assert retry.total == 6
    assert retry.read == 1
    assert 500 in retry.status_forcelist
