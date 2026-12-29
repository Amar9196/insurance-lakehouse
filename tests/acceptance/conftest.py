"""Acceptance harness: real Databricks workspace, real job runs, real tables.

Selected only with `-m acceptance` (pyproject `addopts` deselects the marker otherwise). Without
credentials every test skips with one clear message. See docs/TESTING.md.
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess

import pytest

from acceptance.helpers import (
    ROOT,
    job_ids_from_summary,
    latest_run,
    run_job,
    run_result,
    scalar,
)

SKIP_MESSAGE = (
    "Acceptance tests need Databricks credentials: set DATABRICKS_HOST (+ DATABRICKS_CLIENT_ID/"
    "DATABRICKS_CLIENT_SECRET with DATABRICKS_AUTH_TYPE=oauth-m2m) or run `databricks auth login`; "
    "also install `pip install -e '.[acceptance]'` and the Databricks CLI."
)
WAREHOUSE_NAME = "Serverless Starter Warehouse"  # same lookup as databricks.yml


def _flag(name: str) -> bool:
    return os.environ.get(name, "") in ("1", "true", "yes")


def _skip_or_fail(message: str) -> None:
    """Skip locally; fail when ACCEPTANCE_REQUIRE_CREDENTIALS=1 so CI cannot go green on skips."""
    if _flag("ACCEPTANCE_REQUIRE_CREDENTIALS"):
        pytest.fail(message, pytrace=False)
    pytest.skip(message)


@pytest.hookimpl(tryfirst=True)
def pytest_collection_modifyitems(config, items):
    """Mark every test below tests/acceptance so the default `-m 'not acceptance'` drops them."""
    here = os.path.dirname(__file__)
    for item in items:
        if str(item.path).startswith(here):
            item.add_marker(pytest.mark.acceptance)


@pytest.fixture(scope="session", autouse=True)
def _credentials(request):
    """Skip the whole suite unless it was selected explicitly and a workspace is reachable."""
    expr = request.config.getoption("markexpr") or ""
    if "acceptance" not in expr or "not acceptance" in expr:
        pytest.skip("acceptance tests run only with `-m acceptance`")
    try:
        import databricks.sdk  # noqa: F401
    except ImportError:
        _skip_or_fail(SKIP_MESSAGE)
    if shutil.which("databricks") is None:
        _skip_or_fail(SKIP_MESSAGE)
    try:
        from databricks.sdk import WorkspaceClient

        WorkspaceClient().current_user.me()
    except Exception as exc:  # noqa: BLE001  any auth/config failure means "no credentials"
        pytest.skip(f"{SKIP_MESSAGE} ({type(exc).__name__}: {exc})")


@pytest.fixture(scope="session")
def w(_credentials):
    from databricks.sdk import WorkspaceClient

    return WorkspaceClient()


def check_dev_catalog(name: str) -> None:
    """The suite deploys and overwrites tables, so it only accepts dev catalogs."""
    if not name.endswith("_dev") and not _flag("ACCEPTANCE_ALLOW_NON_DEV"):
        pytest.fail(
            f"ACCEPTANCE_CATALOG={name!r} is not a dev catalog (expected a name ending in "
            "'_dev'). The suite writes tables and runs ml_job there. "
            "Set ACCEPTANCE_ALLOW_NON_DEV=1 to override.",
            pytrace=False,
        )
@pytest.fixture(scope="session")
def catalog() -> str:
    name = os.environ.get("ACCEPTANCE_CATALOG", "insurance_dev")
    check_dev_catalog(name)
    return name


@pytest.fixture(scope="session")
def warehouse_id(w) -> str:
    explicit = os.environ.get("ACCEPTANCE_WAREHOUSE_ID")
    if explicit:
        return explicit
    for wh in w.warehouses.list():
        if wh.name == WAREHOUSE_NAME:
            return wh.id
    pytest.skip(f"no SQL warehouse named '{WAREHOUSE_NAME}'; set ACCEPTANCE_WAREHOUSE_ID")


def _cli(args: list[str], catalog: str) -> subprocess.CompletedProcess:
    cmd = ["databricks", *args, "-t", "dev", "--var", f"catalog={catalog}"]
    return subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, check=False)


@pytest.fixture(scope="session")
def bundle(w, catalog):
    """Deploy the bundle to `dev` (unless ACCEPTANCE_SKIP_DEPLOY=1) and return job ids."""
    if not _flag("ACCEPTANCE_SKIP_DEPLOY"):
        deployed = _cli(["bundle", "deploy"], catalog)
        assert deployed.returncode == 0, f"bundle deploy failed:\n{deployed.stderr}"
    summary = _cli(["bundle", "summary", "--output", "json"], catalog)
    assert summary.returncode == 0, f"bundle summary failed:\n{summary.stderr}"
    parsed = json.loads(summary.stdout)
    bundle_host = (parsed.get("workspace", {}).get("host") or "").rstrip("/")
    sdk_host = (w.config.host or "").rstrip("/")
    assert not (bundle_host and sdk_host) or bundle_host == sdk_host, (
        f"the bundle CLI targets {bundle_host} but the SDK client targets {sdk_host}: "
        "set DATABRICKS_HOST/DATABRICKS_CONFIG_PROFILE so both use the same workspace"
    )
    ids = job_ids_from_summary(parsed)
    for key in ("batch_job", "ml_job"):
        assert key in ids, f"{key} is not deployed to dev (deploy first or unset SKIP_DEPLOY)"
    yield ids
    if _flag("ACCEPTANCE_DESTROY"):
        _cli(["bundle", "destroy", "--auto-approve"], catalog)


@pytest.fixture(scope="session")
def landing_data(w, catalog):
    """The batch job needs generated files in the landing volume."""
    path = f"/Volumes/{catalog}/bronze/landing_vol"
    try:
        has_files = any(True for _ in w.files.list_directory_contents(path))
    except Exception:  # noqa: BLE001  a missing volume is the same problem as an empty one
        has_files = False
    if not has_files:
        pytest.skip(
            f"{path} is empty: run data/generator/generate.py and "
            "data/generator/upload_to_volume.sh first"
        )


def _run_or_latest(w, job_id: int):
    if _flag("ACCEPTANCE_SKIP_RUN"):
        run = latest_run(w, job_id)
        if run is None:
            pytest.skip("ACCEPTANCE_SKIP_RUN=1 but the job has no finished run")
        return run
    return run_job(w, job_id)


@pytest.fixture(scope="session")
def batch_run(w, bundle, landing_data):
    """One batch job run per session; every test reads this result."""
    return _run_or_latest(w, bundle["batch_job"])


@pytest.fixture(scope="session")
def batch_ok(batch_run):
    """The batch run, but only when it succeeded: stale tables must not pass the data tests."""
    if run_result(batch_run) != "SUCCESS":
        pytest.skip("batch_job did not succeed; see test_batch_job.py (tables may be stale)")
    return batch_run
@pytest.fixture(scope="session")
def ml_run(w, bundle, batch_ok, warehouse_id, catalog):
    """One ML job run per session, with the table state captured just before it started."""
    metrics = f"{catalog}.ml.claim_severity_metrics"
    preds = f"{catalog}.gold.claim_severity_predictions"

    def snap(sql):
        try:
            return scalar(w, warehouse_id, sql)
        except RuntimeError as exc:
            if "TABLE_OR_VIEW_NOT_FOUND" in str(exc):
                return None  # first ever run: the tables do not exist yet
            raise

    before = {
        "metrics_count": int(snap(f"SELECT count(*) FROM {metrics}") or 0),
        "max_scored_at": snap(f"SELECT max(scored_at) FROM {preds}"),
    }
    run = _run_or_latest(w, bundle["ml_job"])
    return {"run": run, "before": before, "fresh": not _flag("ACCEPTANCE_SKIP_RUN")}

@pytest.fixture(scope="session")
def ml_ok(ml_run):
    """The ML run, but only when it succeeded."""
    if run_result(ml_run["run"]) != "SUCCESS":
        pytest.skip("ml_job did not succeed; see test_ml_job.py (tables may be stale)")
    return ml_run
