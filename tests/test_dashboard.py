"""Consistência do dashboard versionado: erros que o `bundle validate` não pega."""

import json
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).parents[1]
DASHBOARD = json.loads((ROOT / "dashboards" / "bcb_overview.lvdash.json").read_text("utf-8"))
DATASETS = {d["name"]: d for d in DASHBOARD["datasets"]}


def _widgets():
    for page in DASHBOARD["pages"]:
        for item in page["layout"]:
            yield page["name"], item


def _sql(dataset):
    return "".join(dataset["queryLines"])


def test_widgets_reference_existing_datasets_and_fields():
    for _, item in _widgets():
        for q in item["widget"].get("queries", []):
            dataset = DATASETS[q["query"]["datasetName"]]
            for field in q["query"].get("fields", []):
                assert re.search(rf"\b{field['name']}\b", _sql(dataset)), field["name"]


def test_datasets_only_read_tables_declared_by_the_pipeline():
    sources = "".join(
        p.read_text("utf-8")
        for p in (ROOT / "pipelines" / "bcb_medallion" / "transformations").glob("*.py")
    )
    declared = set(re.findall(r"\{CATALOG\}\.gold\.(\w+)", sources)) | {"pipeline_event_log"}
    for dataset in DATASETS.values():
        assert set(re.findall(r"\bgold\.(\w+)", _sql(dataset))) <= declared, dataset["name"]


@pytest.mark.parametrize(
    ("widget", "keyword"), [("f_payer", "payer_type"), ("f_month", "ref_month")]
)
def test_filter_covers_every_parameterized_dataset(widget, keyword):
    parameterized = {name for name, d in DATASETS.items() if f":{keyword}" in _sql(d)}
    bound = {
        q["query"]["datasetName"]
        for _, item in _widgets()
        if item["widget"]["name"] == widget
        for q in item["widget"]["queries"]
        if "parameters" in q["query"]
    }
    assert parameterized == bound


def test_pix_sums_never_mix_payer_types():
    # sem o filtro de payer_type, PF + PJ + Total contaria em dobro
    for dataset in DATASETS.values():
        sql = _sql(dataset)
        if "pix_state_payer_monthly" in sql and "sum(" in sql:
            split_by_payer = "payer_type IN ('PF', 'PJ')" in sql and "GROUP BY payer_type" in sql
            assert "payer_type = :payer_type" in sql or split_by_payer, dataset["name"]


def test_widgets_do_not_overlap():
    cells = set()
    for page, item in _widgets():
        p = item["position"]
        assert p["x"] + p["width"] <= 6
        for x in range(p["x"], p["x"] + p["width"]):
            for y in range(p["y"], p["y"] + p["height"]):
                assert (page, x, y) not in cells, item["widget"]["name"]
                cells.add((page, x, y))


def test_every_pipeline_expectation_is_explained_with_the_right_action():
    code = "".join(
        p.read_text("utf-8")
        for p in (ROOT / "pipelines" / "bcb_medallion" / "transformations").glob("*.py")
    )
    declared = re.findall(r'@dp\.expect_or_(fail|drop)\(\s*"(\w+)"', code)
    sql = _sql(DATASETS["expectations"])
    drops = re.search(r"WHEN name IN \(([^)]*)\) THEN 'A linha é descartada'", sql).group(1)
    for action, name in declared:
        assert f"WHEN '{name}' THEN" in sql, name
        assert (f"'{name}'" in drops) == (action == "drop"), name
