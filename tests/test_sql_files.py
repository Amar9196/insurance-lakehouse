import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SQL_FILES = sorted(
    p for d in ("batch/jobs", "setup", "governance", "monitoring") for p in (ROOT / d).glob("*.sql")
)


def test_sql_files_found():
    assert len(SQL_FILES) >= 5


@pytest.mark.parametrize("path", SQL_FILES, ids=lambda p: str(p.relative_to(ROOT)))
def test_sql_file_has_statements(path):
    text = path.read_text()
    code = [ln for ln in text.splitlines() if ln.strip() and not ln.strip().startswith("--")]
    assert code, "file contains only comments"
    assert text.count("(") == text.count(")")


def test_dq_gate_pins_error_gate():
    sql = (ROOT / "batch/jobs/dq_gate.sql").read_text()
    assert ":catalog" in sql
    assert "ops.dq_gold_checks" in sql
    assert "status = 'FAIL' AND severity = 'ERROR'" in sql
    assert "assert_true" in sql
    assert "count(*) > 0" in sql  # an empty checks table fails the gate
    assert "ops.dq_gold_checks is empty" in sql


def test_analyst_grants_cover_dashboard_datasets_but_not_quarantine():
    sql = (ROOT / "governance/02_grants.sql").read_text()
    analyst = [ln for ln in sql.splitlines() if ln.endswith("TO `analyst`;")]
    granted = "\n".join(analyst)
    for obj in (
        "SCHEMA insurance_dev.ops", "SCHEMA insurance_dev.ml",
        "insurance_dev.ops.dq_gold_checks", "insurance_dev.ml.claim_severity_metrics",
        "insurance_dev.gold.claim_severity_predictions",
    ):
        assert obj in granted, obj
    health = (ROOT / "monitoring/01_health_views.sql").read_text()
    views = re.findall(r"VIEW insurance_dev\.ops\.(v_\w+)", health)
    assert views
    for v in views:
        assert f"insurance_dev.ops.{v} " in granted, v
    assert "quarantine" not in granted
    assert "ALL PRIVILEGES ON SCHEMA insurance_dev.ml TO `data_engineer`" in sql
