"""Shape tests for databricks.yml and resources/*.yml."""
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
RESOURCE_FILES = sorted((ROOT / "resources").glob("*.yml"))


def load(path):
    return yaml.safe_load(Path(path).read_text())


def jobs():
    out = {}
    for f in RESOURCE_FILES:
        out.update(load(f).get("resources", {}).get("jobs", {}))
    return out


def pipelines():
    out = {}
    for f in RESOURCE_FILES:
        out.update(load(f).get("resources", {}).get("pipelines", {}))
    return out


def test_bundle_file_parses_and_includes_resources():
    b = load(ROOT / "databricks.yml")
    assert b["bundle"]["name"] == "insurance-lakehouse"
    assert b["include"] == ["resources/*.yml"]
    assert set(b["targets"]) == {"dev", "prod"}
    assert b["targets"]["prod"]["variables"]["catalog"] == "insurance_prod"
    assert b["variables"]["catalog"]["default"] == "insurance_dev"


def test_prod_target_is_production_mode_with_explicit_root_path():
    prod = load(ROOT / "databricks.yml")["targets"]["prod"]
    assert prod["mode"] == "production"
    root = (
        "/Workspace/Users/${workspace.current_user.userName}"
        "/.bundle/${bundle.name}/${bundle.target}"
    )
    assert prod["workspace"]["root_path"] == root
    assert not root.startswith("/Workspace/Shared"), "prod code must not be writable by all users"


@pytest.mark.parametrize("path", RESOURCE_FILES, ids=lambda p: p.name)
def test_resource_files_parse(path):
    assert "resources" in load(path)


def test_expected_resources_exist():
    assert set(jobs()) == {"batch_job", "ml_job", "stream_job"}
    assert set(pipelines()) == {
        "batch_pipeline", "silver_pipeline", "gold_pipeline", "stream_pipeline",
    }


def test_depends_on_references_existing_tasks():
    for name, job in jobs().items():
        keys = {t["task_key"] for t in job["tasks"]}
        for t in job["tasks"]:
            for dep in t.get("depends_on", []):
                assert dep["task_key"] in keys, (name, t["task_key"])


def test_batch_job_order_is_bronze_silver_gold_dq_gate():
    tasks = {t["task_key"]: t for t in jobs()["batch_job"]["tasks"]}
    chain = ["bronze", "silver", "gold", "dq_gate"]
    assert list(tasks) == chain
    for prev, cur in zip(chain, chain[1:], strict=False):
        assert [d["task_key"] for d in tasks[cur]["depends_on"]] == [prev]
    assert "depends_on" not in tasks["bronze"]


def test_ml_job_scores_after_training():
    tasks = {t["task_key"]: t for t in jobs()["ml_job"]["tasks"]}
    assert [d["task_key"] for d in tasks["score"]["depends_on"]] == ["train"]


def test_schedules_are_paused():
    for name in ("batch_job", "stream_job"):
        assert jobs()[name]["schedule"]["pause_status"] == "PAUSED"


def referenced_paths():
    for f in RESOURCE_FILES:
        res = load(f)["resources"]
        for job in res.get("jobs", {}).values():
            for t in job["tasks"]:
                if "spark_python_task" in t:
                    yield f, t["spark_python_task"]["python_file"]
                if "sql_task" in t:
                    yield f, t["sql_task"]["file"]["path"]
        for p in res.get("pipelines", {}).values():
            for lib in p.get("libraries", []):
                if "file" in lib:
                    yield f, lib["file"]["path"]
                if "notebook" in lib:
                    yield f, lib["notebook"]["path"]


def test_all_referenced_files_exist():
    paths = list(referenced_paths())
    assert paths
    for f, rel in paths:
        assert (f.parent / rel).resolve().is_file(), (f.name, rel)


def test_pipelines_are_serverless_and_triggered():
    for name, p in pipelines().items():
        assert p["serverless"] is True and p["continuous"] is False, name


def test_warehouse_variable_is_looked_up_by_name_and_overridable():
    var = load(ROOT / "databricks.yml")["variables"]["warehouse_id"]
    assert var["lookup"]["warehouse"] == "Serverless Starter Warehouse"
    assert "default" not in var
    assert "BUNDLE_VAR_warehouse_id" in var["description"]
