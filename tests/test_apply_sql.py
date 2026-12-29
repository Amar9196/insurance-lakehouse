import json
import subprocess
import sys
from types import SimpleNamespace

import apply_sql
import pytest

SQL = """-- comment
CREATE TABLE insurance_dev.ops.t (x INT);

-- another
INSERT INTO insurance_dev.ops.t VALUES (1);
SELECT 'job-dev' AS j, '/Volumes/x/landing' AS p;
"""


def test_render_dev_is_unchanged():
    assert apply_sql.render(SQL, "dev") == SQL


def test_render_prod_substitutes_names():
    out = apply_sql.render("insurance_dev 'job-dev' '/Volumes/x/landing'", "prod")
    assert out == "insurance_prod 'job-prod' '/Volumes/x/landing_prod'"


def test_statements_strip_comments_semicolons_and_empty_chunks():
    stmts = apply_sql.statements(SQL + ";\n;\n-- only a comment\n")
    assert stmts[0] == "CREATE TABLE insurance_dev.ops.t (x INT)"
    assert stmts[1] == "INSERT INTO insurance_dev.ops.t VALUES (1)"
    assert all(s and not s.startswith("--") and not s.endswith(";") for s in stmts)


def _fake_run(monkeypatch, status):
    calls = []

    def fake(cmd, **kw):
        calls.append(cmd)
        return SimpleNamespace(
            stdout=json.dumps({"statement_id": "s1", "status": status}), returncode=0, stderr=""
        )

    monkeypatch.setattr(subprocess, "run", fake)
    return calls


def test_run_succeeded(monkeypatch, capsys):
    calls = _fake_run(monkeypatch, {"state": "SUCCEEDED"})
    apply_sql.run("SELECT 1", "wh1")
    body = json.loads(calls[0][calls[0].index("--json") + 1])
    assert body["warehouse_id"] == "wh1" and body["statement"] == "SELECT 1"
    assert capsys.readouterr().out == ""


@pytest.mark.parametrize("code", ["TABLE_OR_VIEW_NOT_FOUND", "TABLE_DOES_NOT_EXIST"])
def test_run_skips_missing_objects(monkeypatch, capsys, code):
    _fake_run(monkeypatch, {"state": "FAILED", "error": {"message": f"[{code}] x"}})
    apply_sql.run("DROP TABLE t", "wh1")
    assert "skipped" in capsys.readouterr().out


def test_run_raises_on_other_errors(monkeypatch):
    _fake_run(monkeypatch, {"state": "FAILED", "error": {"message": "boom"}})
    with pytest.raises(SystemExit) as exc:
        apply_sql.run("SELECT 1", "wh1")
    assert "boom" in str(exc.value)


def test_run_raises_when_failed_without_error_block(monkeypatch):
    _fake_run(monkeypatch, {"state": "CANCELED"})
    with pytest.raises(SystemExit):
        apply_sql.run("SELECT 1", "wh1")


def test_main_runs_every_statement(monkeypatch, tmp_path, capsys):
    f = tmp_path / "a.sql"
    f.write_text("SELECT 1;\nSELECT 2;\n")
    ran = []
    monkeypatch.setattr(apply_sql, "run", lambda s, w: ran.append((s, w)))
    monkeypatch.setattr(sys, "argv", ["apply_sql.py", "dev", "wh9", str(f)])
    apply_sql.main()
    assert ran == [("SELECT 1", "wh9"), ("SELECT 2", "wh9")]
    assert "2 statements ran for dev" in capsys.readouterr().out


def _sequence(monkeypatch, states):
    calls = []
    seq = iter(states)

    def fake(cmd, **kw):
        calls.append(cmd)
        return SimpleNamespace(
            stdout=json.dumps({"statement_id": "s1", "status": next(seq)}), returncode=0, stderr=""
        )

    monkeypatch.setattr(subprocess, "run", fake)
    monkeypatch.setattr(apply_sql.time, "sleep", lambda s: None)
    return calls


def test_run_polls_until_succeeded(monkeypatch):
    states = [{"state": "PENDING"}, {"state": "RUNNING"}, {"state": "SUCCEEDED"}]
    calls = _sequence(monkeypatch, states)
    apply_sql.run("SELECT 1", "wh1")
    assert [c[2] for c in calls] == ["post", "get", "get"]
    assert calls[1][3] == "/api/2.0/sql/statements/s1"


def test_run_times_out_when_statement_never_finishes(monkeypatch):
    _sequence(monkeypatch, [{"state": "RUNNING"}] * 10)
    with pytest.raises(SystemExit) as exc:
        apply_sql.run("SELECT 1", "wh1", max_wait=10)
    assert "TIMED OUT" in str(exc.value)


def test_cli_failure_surfaces_stderr(monkeypatch):
    monkeypatch.setattr(
        subprocess,
        "run",
        lambda cmd, **kw: SimpleNamespace(stdout="", returncode=1, stderr="bad token"),
    )
    with pytest.raises(SystemExit) as exc:
        apply_sql.run("SELECT 1", "wh1")
    assert "bad token" in str(exc.value)


def test_statements_drop_indented_comment_lines():
    sql = "SELECT 1,\n    -- explain the next column\n    2 AS b;\n"
    assert apply_sql.statements(sql) == ["SELECT 1,\n    2 AS b"]


def test_main_prints_usage_when_arguments_are_missing(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["apply_sql.py", "prod"])
    with pytest.raises(SystemExit) as exc:
        apply_sql.main()
    assert "Usage:" in str(exc.value)


@pytest.mark.parametrize("env", ["Prod", "prod; DROP", "1prod", "pr-od", ""])
def test_main_rejects_environment_names_that_are_not_identifiers(monkeypatch, env):
    monkeypatch.setattr(sys, "argv", ["apply_sql.py", env, "wh1", "x.sql"])
    with pytest.raises(SystemExit, match="invalid environment name"):
        apply_sql.main()


BUCKET_SQL = "CREATE EXTERNAL VOLUME IF NOT EXISTS insurance_dev.bronze.landing_vol\n  LOCATION 's3://<landing-bucket>/landing';\n"


def test_render_substitutes_landing_bucket_for_dev_and_prod():
    dev = apply_sql.render(BUCKET_SQL, "dev", "acme-ins-lake-landing")
    assert "'s3://acme-ins-lake-landing/landing'" in dev
    prod = apply_sql.render(BUCKET_SQL, "prod", "acme-ins-lake-landing")
    assert "insurance_prod.bronze" in prod
    assert "'s3://acme-ins-lake-landing/landing_prod'" in prod


def test_render_without_bucket_keeps_placeholder():
    assert "<landing-bucket>" in apply_sql.render(BUCKET_SQL, "dev")


def _bucket_file(tmp_path):
    f = tmp_path / "vol.sql"
    f.write_text(BUCKET_SQL)
    return f


def test_main_landing_bucket_flag(monkeypatch, tmp_path):
    ran = []
    monkeypatch.delenv("LANDING_BUCKET", raising=False)
    monkeypatch.setattr(apply_sql, "run", lambda s, w: ran.append(s))
    f = str(_bucket_file(tmp_path))
    argv = ["apply_sql.py", "dev", "wh1", f, "--landing-bucket", "acme-ins-lake-landing"]
    monkeypatch.setattr(sys, "argv", argv)
    apply_sql.main()
    assert "s3://acme-ins-lake-landing/landing'" in ran[0]


def test_main_landing_bucket_env_and_flag_wins(monkeypatch, tmp_path):
    ran = []
    monkeypatch.setenv("LANDING_BUCKET", "env-bucket")
    monkeypatch.setattr(apply_sql, "run", lambda s, w: ran.append(s))
    f = str(_bucket_file(tmp_path))
    monkeypatch.setattr(sys, "argv", ["apply_sql.py", "dev", "wh1", f])
    apply_sql.main()
    assert "s3://env-bucket/landing'" in ran[0]
    ran.clear()
    argv = ["apply_sql.py", "dev", "wh1", f, "--landing-bucket", "flag-bucket"]
    monkeypatch.setattr(sys, "argv", argv)
    apply_sql.main()
    assert "s3://flag-bucket/landing'" in ran[0]


def test_main_refuses_unresolved_placeholder(monkeypatch, tmp_path):
    monkeypatch.delenv("LANDING_BUCKET", raising=False)
    monkeypatch.setattr(apply_sql, "run", lambda s, w: pytest.fail("run must not be called"))
    monkeypatch.setattr(sys, "argv", ["apply_sql.py", "dev", "wh1", str(_bucket_file(tmp_path))])
    with pytest.raises(SystemExit, match="landing-bucket"):
        apply_sql.main()


@pytest.mark.parametrize("name", ["Bad_Name", "a", "x;DROP", "s3://bucket"])
def test_main_rejects_invalid_bucket_names(monkeypatch, tmp_path, name):
    monkeypatch.setattr(apply_sql, "run", lambda s, w: pytest.fail("run must not be called"))
    argv = ["apply_sql.py", "dev", "wh1", str(_bucket_file(tmp_path)), "--landing-bucket", name]
    monkeypatch.setattr(sys, "argv", argv)
    with pytest.raises(SystemExit, match="invalid bucket name"):
        apply_sql.main()
