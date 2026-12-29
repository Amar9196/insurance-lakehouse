"""Offline tests for the acceptance harness helpers, plus proof that the default run excludes it."""
import subprocess
import sys
from enum import Enum
from types import SimpleNamespace as NS

import pytest
from acceptance.helpers import (
    ROOT,
    count,
    dashboard_datasets,
    enum_value,
    is_missing_table,
    job_ids_from_summary,
    latest_run,
    probe_sql,
    rows_from_result,
    run_job,
    run_result,
    run_sql,
    scalar,
    task_states,
)


class State(Enum):
    SUCCESS = "SUCCESS"


def test_enum_value():
    assert enum_value(State.SUCCESS) == "SUCCESS"
    assert enum_value("FAILED") == "FAILED"
    assert enum_value(None) is None


def test_rows_from_result():
    assert rows_from_result(["a", "b"], [["1", "x"], ["2", "y"]]) == [
        {"a": "1", "b": "x"}, {"a": "2", "b": "y"},
    ]
    assert rows_from_result(["a"], None) == []


def _run(result, tasks):
    return NS(
        state=NS(result_state=result),
        tasks=[NS(task_key=k, state=NS(result_state=v)) for k, v in tasks.items()],
    )


def test_task_states_and_run_result():
    run = _run(State.SUCCESS, {"train": State.SUCCESS, "score": None})
    assert task_states(run) == {"train": "SUCCESS", "score": None}
    assert run_result(run) == "SUCCESS"
    assert task_states(NS(tasks=None)) == {}


def test_job_ids_from_summary():
    summary = {"resources": {"jobs": {"batch_job": {"id": "11"}, "x": {}, "ml_job": {"id": 22}}}}
    assert job_ids_from_summary(summary) == {"batch_job": 11, "ml_job": 22}
    assert job_ids_from_summary({}) == {}


def test_is_missing_table():
    assert is_missing_table(RuntimeError("[TABLE_OR_VIEW_NOT_FOUND] x"))
    assert not is_missing_table(RuntimeError("syntax error"))


def test_probe_sql_keeps_inner_order_and_limit():
    assert probe_sql("SELECT a FROM t ORDER BY a LIMIT 1;\n") == (
        "SELECT * FROM (SELECT a FROM t ORDER BY a LIMIT 1) LIMIT 5"
    )


def test_dashboard_datasets_loads_all_eleven():
    datasets = dashboard_datasets()
    assert len(datasets) == 11
    assert all(sql.lstrip().upper().startswith("SELECT") for sql in datasets.values())


class FakeStatements:
    """Returns PENDING once, then the final response."""

    def __init__(self, final_state="SUCCEEDED", data=(("3",),)):
        self.final_state, self.data, self.calls = final_state, data, []

    def _resp(self, state):
        return NS(
            statement_id="s1",
            status=NS(state=state, error=NS(error_code="E", message="boom")),
            manifest=NS(schema=NS(columns=[NS(name="n")])),
            result=NS(data_array=[list(r) for r in self.data]),
        )

    def execute_statement(self, **kwargs):
        self.calls.append(kwargs)
        return self._resp("PENDING")

    def get_statement(self, statement_id):
        return self._resp(self.final_state)


def test_run_sql_polls_and_maps_rows(monkeypatch):
    monkeypatch.setattr("acceptance.helpers.time.sleep", lambda s: None)
    w = NS(statement_execution=FakeStatements())
    assert run_sql(w, "wh", "SELECT 3", catalog="c", schema="s") == [{"n": "3"}]
    call = w.statement_execution.calls[0]
    assert (call["warehouse_id"], call["catalog"], call["schema"]) == ("wh", "c", "s")
    assert scalar(w, "wh", "SELECT 3") == "3"
    assert count(w, "wh", "t", "x > 1") == 3
    assert "WHERE x > 1" in w.statement_execution.calls[-1]["statement"]


def test_run_sql_raises_on_failure_and_scalar_none_when_empty(monkeypatch):
    monkeypatch.setattr("acceptance.helpers.time.sleep", lambda s: None)
    failing = NS(statement_execution=FakeStatements(final_state="FAILED"))
    with pytest.raises(RuntimeError, match="boom"):
        run_sql(failing, "wh", "SELECT 1")
    empty = NS(statement_execution=FakeStatements(data=()))
    assert scalar(empty, "wh", "SELECT 1") is None


def test_run_sql_times_out(monkeypatch):
    monkeypatch.setattr("acceptance.helpers.time.sleep", lambda s: None)
    w = NS(statement_execution=FakeStatements(final_state="RUNNING"))
    with pytest.raises(TimeoutError):
        run_sql(w, "wh", "SELECT 1", timeout_s=-1)


class FakeJobs:
    def __init__(self, fail_wait=False):
        self.fail_wait, self.fetched = fail_wait, []

    def run_now(self, job_id):
        def result(timeout):
            if self.fail_wait == "timeout":
                raise TimeoutError("too slow")
            if self.fail_wait:
                raise RuntimeError("run failed")

        return NS(run_id=7, result=result)

    def cancel_run(self, run_id):
        self.cancelled = run_id
    def get_run(self, run_id):
        self.fetched.append(run_id)
        return NS(run_id=run_id)

    def list_runs(self, **kwargs):
        return iter([NS(run_id=5)])


@pytest.mark.parametrize("fail_wait", [False, True])
def test_run_job_returns_finished_run_even_when_the_run_failed(fail_wait):
    w = NS(jobs=FakeJobs(fail_wait))
    assert run_job(w, 1).run_id == 7


def test_run_job_cancels_a_run_that_times_out():
    jobs = FakeJobs("timeout")
    assert run_job(NS(jobs=jobs), 1).run_id == 7
    assert jobs.cancelled == 7


def test_latest_run():
    assert latest_run(NS(jobs=FakeJobs()), 1).run_id == 5
    assert latest_run(NS(jobs=NS(list_runs=lambda **k: iter([]))), 1) is None


def _collect(*args):
    out = subprocess.run(
        [sys.executable, "-m", "pytest", "--collect-only", "-q", "-p", "no:cacheprovider", *args],
        cwd=ROOT, capture_output=True, text=True, check=False,
    )
    return out.stdout


def test_default_run_excludes_acceptance_tests():
    assert "tests/acceptance/" not in _collect("tests/acceptance")


def test_marker_selects_acceptance_tests():
    assert "tests/acceptance/test_batch_job.py::test_batch_job_succeeds" in _collect(
        "tests/acceptance", "-m", "acceptance"
    )


# --- credential and host gates -------------------------------------------------------------
from acceptance.helpers import check_allowed_host, check_login, skip_or_fail  # noqa: E402


def _failing_client():
    def me():
        raise PermissionError("401 invalid client secret")

    return NS(current_user=NS(me=me), config=NS(host="https://dev.example.com"))


def test_failed_login_skips_by_default(monkeypatch):
    monkeypatch.delenv("ACCEPTANCE_REQUIRE_CREDENTIALS", raising=False)
    with pytest.raises(pytest.skip.Exception, match="401 invalid client secret"):
        check_login(_failing_client, "no creds")


def test_failed_login_fails_in_strict_mode(monkeypatch):
    monkeypatch.setenv("ACCEPTANCE_REQUIRE_CREDENTIALS", "1")
    with pytest.raises(pytest.fail.Exception, match="401 invalid client secret"):
        check_login(_failing_client, "no creds")


def test_failed_client_construction_fails_in_strict_mode(monkeypatch):
    monkeypatch.setenv("ACCEPTANCE_REQUIRE_CREDENTIALS", "true")

    def factory():
        raise ValueError("cannot configure default credentials")

    with pytest.raises(pytest.fail.Exception, match="cannot configure"):
        check_login(factory, "no creds")


def test_successful_login_returns_client(monkeypatch):
    monkeypatch.setenv("ACCEPTANCE_REQUIRE_CREDENTIALS", "1")
    client = NS(current_user=NS(me=lambda: NS(user_name="sp")), config=NS(host="h"))
    assert check_login(lambda: client, "no creds") is client


def test_skip_or_fail_modes(monkeypatch):
    monkeypatch.delenv("ACCEPTANCE_REQUIRE_CREDENTIALS", raising=False)
    with pytest.raises(pytest.skip.Exception):
        skip_or_fail("x")
    monkeypatch.setenv("ACCEPTANCE_REQUIRE_CREDENTIALS", "1")
    with pytest.raises(pytest.fail.Exception):
        skip_or_fail("x")


def test_allowed_host_prints_and_passes_on_match(capsys):
    check_allowed_host("https://dbc-1.cloud.databricks.com/", "https://DBC-1.cloud.databricks.com")
    assert "workspace host https://dbc-1.cloud.databricks.com/" in capsys.readouterr().out


def test_allowed_host_unset_only_prints(capsys):
    check_allowed_host("https://any.example.com", None)
    check_allowed_host("https://any.example.com", "")
    assert capsys.readouterr().out.count("workspace host") == 2


def test_allowed_host_mismatch_fails():
    with pytest.raises(pytest.fail.Exception, match="ACCEPTANCE_ALLOWED_HOST"):
        check_allowed_host("https://prod.example.com", "https://dev.example.com")


def test_allowed_host_fails_when_sdk_host_missing():
    with pytest.raises(pytest.fail.Exception):
        check_allowed_host(None, "https://dev.example.com")


# --- landing volume check ------------------------------------------------------------------
from acceptance.helpers import check_landing  # noqa: E402


class NotFound(Exception):
    error_code = "NOT_FOUND"


class PermissionDenied(Exception):
    error_code = "PERMISSION_DENIED"


def _raise(exc):
    def list_dir(_path):
        raise exc

    return list_dir


def test_landing_with_files_passes(monkeypatch):
    monkeypatch.setenv("ACCEPTANCE_REQUIRE_CREDENTIALS", "1")
    check_landing(lambda _p: iter([NS(path="customers")]), "/Volumes/c/bronze/landing_vol")


def test_landing_empty_skips_locally_and_fails_in_strict_mode(monkeypatch):
    monkeypatch.delenv("ACCEPTANCE_REQUIRE_CREDENTIALS", raising=False)
    with pytest.raises(pytest.skip.Exception, match="is empty"):
        check_landing(lambda _p: iter([]), "/v")
    monkeypatch.setenv("ACCEPTANCE_REQUIRE_CREDENTIALS", "1")
    with pytest.raises(pytest.fail.Exception, match="is empty"):
        check_landing(lambda _p: iter([]), "/v")


def test_landing_missing_skips_locally_and_fails_in_strict_mode(monkeypatch):
    monkeypatch.delenv("ACCEPTANCE_REQUIRE_CREDENTIALS", raising=False)
    with pytest.raises(pytest.skip.Exception, match="does not exist"):
        check_landing(_raise(NotFound("no volume")), "/v")
    monkeypatch.setenv("ACCEPTANCE_REQUIRE_CREDENTIALS", "1")
    with pytest.raises(pytest.fail.Exception, match="does not exist"):
        check_landing(_raise(NotFound("no volume")), "/v")


def test_landing_permission_error_always_fails(monkeypatch):
    # A permission error is not an empty volume, so it must not turn into a skip.
    monkeypatch.delenv("ACCEPTANCE_REQUIRE_CREDENTIALS", raising=False)
    with pytest.raises(pytest.fail.Exception, match="READ VOLUME"):
        check_landing(_raise(PermissionDenied("User does not have READ VOLUME")), "/v")
