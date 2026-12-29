import json
import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "dashboards" / "build_dashboard.py"
COMMITTED = ROOT / "dashboards" / "insurance_kpis.lvdash.json"


@pytest.fixture(scope="module")
def built(tmp_path_factory):
    """Run a copy of the generator in a temp folder; it writes its JSON beside itself."""
    folder = tmp_path_factory.mktemp("dash")
    shutil.copy(SCRIPT, folder / "build_dashboard.py")
    res = subprocess.run(
        [sys.executable, str(folder / "build_dashboard.py")],
        capture_output=True, text=True, check=True,
    )
    assert res.stdout.strip() == "ok"
    return json.loads((folder / "insurance_kpis.lvdash.json").read_text())


def widgets(page):
    return [item["widget"] for item in page["layout"]]


def test_output_matches_committed_file(built):
    assert built == json.loads(COMMITTED.read_text())


def test_five_pages_exist(built):
    assert [p["name"] for p in built["pages"]] == [
        "overview", "streaming", "health", "model", "filters",
    ]
    assert built["pages"][-1]["pageType"] == "PAGE_TYPE_GLOBAL_FILTERS"


def test_every_widget_dataset_is_defined(built):
    defined = {d["name"] for d in built["datasets"]}
    used = set()
    for page in built["pages"]:
        for w in widgets(page):
            for q in w.get("queries", []):
                used.add(q["query"]["datasetName"])
    assert used and used <= defined


def test_widget_names_unique_per_page(built):
    for page in built["pages"]:
        names = [w["name"] for w in widgets(page)]
        assert len(names) == len(set(names)), page["name"]


def test_positions_fit_a_12_column_grid(built):
    for page in built["pages"]:
        for item in page["layout"]:
            p = item["position"]
            assert p["x"] >= 0 and p["y"] >= 0 and p["width"] > 0 and p["height"] > 0
            assert p["x"] + p["width"] <= 12, (page["name"], item["widget"]["name"])


def test_dataset_queries_are_select_from(built):
    for ds in built["datasets"]:
        sql = "".join(ds["queryLines"]).strip()
        assert re.match(r"(?is)^SELECT\s+.+?\s+FROM\s+\S+", sql), ds["name"]
        assert ";" not in sql
        # UNION datasets have several SELECTs; each must have its own FROM.
        assert len(re.findall(r"(?i)\bselect\b", sql)) == len(re.findall(r"(?i)\bfrom\b", sql))


def test_dataset_names_unique(built):
    names = [d["name"] for d in built["datasets"]]
    assert len(names) == len(set(names))


def test_helper_functions_build_expected_shapes():
    ns = {"__file__": str(SCRIPT)}
    src = SCRIPT.read_text().split("datasets = [")[0]
    exec(compile(src, str(SCRIPT), "exec"), ns)
    assert ns["f"]("a", "b") == {"name": "a", "expression": "b"}
    assert ns["m"]("X") == {"name": "measure(X)", "expression": "MEASURE(`X`)"}
    assert ns["pos"](1, 2, 3, 4) == {"x": 1, "y": 2, "width": 3, "height": 4}
    c = ns["counter"]("w", "T", "ds", "X", ns["PLAIN0"])["widget"]
    assert c["spec"]["widgetType"] == "counter"
    assert c["queries"][0]["query"]["datasetName"] == "ds"
    b = ns["bar"]("w", "T", "ds", "region", "X", ns["USD"])["widget"]
    assert b["spec"]["encodings"]["x"]["fieldName"] == "region"
    assert b["spec"]["encodings"]["y"]["fieldName"] == "measure(X)"
