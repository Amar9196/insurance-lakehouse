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
