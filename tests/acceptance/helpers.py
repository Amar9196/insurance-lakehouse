"""Helpers for the acceptance suite. Nothing here imports the Databricks SDK at module level, so
the pure parts can be unit tested without cloud packages (tests/test_acceptance_helpers.py).
"""
from __future__ import annotations

import json
import os
import time
from datetime import timedelta
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]


def flag(name: str) -> bool:
    return os.environ.get(name, "") in ("1", "true", "yes")


def skip_or_fail(message: str) -> None:
    """Skip locally; fail when ACCEPTANCE_REQUIRE_CREDENTIALS=1 so CI cannot go green on skips."""
    if flag("ACCEPTANCE_REQUIRE_CREDENTIALS"):
        pytest.fail(message, pytrace=False)
    pytest.skip(message)


def check_login(client_factory, message: str):
    """Build a client and call current_user.me(). Any failure (bad secret, wrong host, network)
    goes through skip_or_fail, so strict mode turns a failed login into a test failure."""
    try:
        client = client_factory()
        client.current_user.me()
    except Exception as exc:  # noqa: BLE001  any auth/config failure means "no credentials"
        skip_or_fail(f"{message} ({type(exc).__name__}: {exc})")
    return client


def check_landing(list_dir, path: str) -> None:
    """Require generated files in the landing volume.

    An empty or missing volume skips locally and fails in strict mode. Any other error, such as
    a permission error for the CI service principal, always fails: it is not an empty volume.
    """
    hint = "run data/generator/generate.py and data/generator/upload_to_volume.sh first"
    try:
        has_files = any(True for _ in list_dir(path))
    except Exception as exc:  # noqa: BLE001
        if getattr(exc, "error_code", None) == "NOT_FOUND" or type(exc).__name__ == "NotFound":
            skip_or_fail(f"{path} does not exist: {hint}")
            return
        pytest.fail(
            f"cannot list {path} ({type(exc).__name__}: {exc}). The identity running the tests "
            "needs READ VOLUME on it (see docs/TESTING.md).",
            pytrace=False,
        )
    if not has_files:
        skip_or_fail(f"{path} is empty: {hint}")


def _norm_host(host: str | None) -> str:
    return (host or "").strip().rstrip("/").lower()


def check_allowed_host(sdk_host: str | None, allowed: str | None) -> None:
    """Print the workspace host. When ACCEPTANCE_ALLOWED_HOST is set, fail unless it matches."""
    print(f"acceptance: workspace host {sdk_host or '<unset>'}")
    if allowed and _norm_host(sdk_host) != _norm_host(allowed):
        pytest.fail(
            f"workspace host {sdk_host!r} is not ACCEPTANCE_ALLOWED_HOST={allowed!r}; "
            "refusing to deploy and run jobs there.",
            pytrace=False,
        )
DASHBOARD_FILE = ROOT / "dashboards" / "insurance_kpis.lvdash.json"
_TERMINAL = {"SUCCEEDED", "FAILED", "CANCELED", "CLOSED"}


def enum_value(x) -> str | None:
    """SDK enums expose `.value`; plain strings and None pass through."""
    if x is None:
        return None
    return str(getattr(x, "value", x))


def rows_from_result(columns: list[str], data_array: list[list] | None) -> list[dict]:
    """Statement API results are lists of string cells; map them to dicts by column name."""
    return [dict(zip(columns, row, strict=True)) for row in (data_array or [])]


def run_sql(w, warehouse_id: str, sql: str, catalog: str | None = None,
            schema: str | None = None, timeout_s: int = 300) -> list[dict]:
    """Run one statement on the SQL warehouse and return rows as dicts of strings."""
    resp = w.statement_execution.execute_statement(
        statement=sql, warehouse_id=warehouse_id, catalog=catalog, schema=schema,
        wait_timeout="50s",
    )
    deadline = time.monotonic() + timeout_s
    while enum_value(resp.status.state) not in _TERMINAL:
        if time.monotonic() > deadline:
            raise TimeoutError(f"statement still {enum_value(resp.status.state)}: {sql[:80]}")
        time.sleep(2)
        resp = w.statement_execution.get_statement(resp.statement_id)
    if enum_value(resp.status.state) != "SUCCEEDED":
        err = resp.status.error
        raise RuntimeError(f"{getattr(err, 'error_code', '')}: {getattr(err, 'message', '')}")
    columns = [c.name for c in resp.manifest.schema.columns]
    data = resp.result.data_array if resp.result else None
    return rows_from_result(columns, data)


def scalar(w, warehouse_id: str, sql: str, **kwargs):
    """First cell of the first row, or None when the query returns nothing."""
    rows = run_sql(w, warehouse_id, sql, **kwargs)
    return next(iter(rows[0].values())) if rows else None


def count(w, warehouse_id: str, table_or_subquery: str, where: str = "") -> int:
    clause = f" WHERE {where}" if where else ""
    return int(scalar(w, warehouse_id, f"SELECT count(*) FROM {table_or_subquery}{clause}"))


def is_missing_table(exc: Exception) -> bool:
    text = str(exc)
    return "TABLE_OR_VIEW_NOT_FOUND" in text or "SCHEMA_NOT_FOUND" in text


def task_states(run) -> dict[str, str | None]:
    """task_key -> result_state ('SUCCESS', 'FAILED', ...) for a job run."""
    return {t.task_key: enum_value(getattr(t.state, "result_state", None)) for t in run.tasks or []}


def run_result(run) -> str | None:
    return enum_value(getattr(run.state, "result_state", None))


def run_job(w, job_id: int, timeout_minutes: int = 60):
    """Trigger a job, wait for it to end and return the finished Run (success or not)."""
    waiter = w.jobs.run_now(job_id=job_id)
    try:
        waiter.result(timeout=timedelta(minutes=timeout_minutes))
    except TimeoutError as exc:
        print(f"run {waiter.run_id} timed out after {timeout_minutes} min, cancelling: {exc}")
        w.jobs.cancel_run(waiter.run_id)  # a stuck run must not keep spending credits
    except Exception as exc:  # noqa: BLE001  a failed run is reported by the asserts below
        print(f"run {waiter.run_id} did not finish cleanly: {exc}")
    return w.jobs.get_run(waiter.run_id)


def latest_run(w, job_id: int):
    """Most recent finished run of a job, or None. Used with ACCEPTANCE_SKIP_RUN=1."""
    for base in w.jobs.list_runs(job_id=job_id, completed_only=True, limit=1):
        return w.jobs.get_run(base.run_id)
    return None


def job_ids_from_summary(summary: dict) -> dict[str, int]:
    """Job resource key -> job id from `databricks bundle summary --output json`."""
    jobs = summary.get("resources", {}).get("jobs", {})
    return {key: int(job["id"]) for key, job in jobs.items() if job.get("id")}


def dashboard_datasets(path: Path = DASHBOARD_FILE) -> dict[str, str]:
    """Dataset name -> SQL text of the committed dashboard."""
    spec = json.loads(Path(path).read_text())
    return {d["name"]: "".join(d["queryLines"]) for d in spec["datasets"]}


def probe_sql(sql: str, limit: int = 5) -> str:
    """Wrap a dataset query so it returns a few rows, keeping its own ORDER BY / LIMIT."""
    return f"SELECT * FROM ({sql.strip().rstrip(';')}) LIMIT {limit}"
