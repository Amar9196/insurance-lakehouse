"""Results of the gold data quality checks that the dq_gate task enforces."""
import pytest

from acceptance.helpers import count, run_sql

EXPECTED_CHECKS = {
    "dim_customer_scd_continuity", "dim_policy_scd_continuity",
    "dim_customer_one_current_version", "dim_policy_one_current_version",
    "fact_claim_policy_resolved", "fact_claim_payment_has_claim",
    "dim_customer_matches_silver", "fact_claim_matches_silver",
}

pytestmark = pytest.mark.usefixtures("batch_run")


def test_no_error_severity_check_failed(w, warehouse_id, catalog):
    # Same predicate as batch/jobs/dq_gate.sql.
    failed = run_sql(
        w, warehouse_id,
        f"SELECT check_name, failed_rows FROM {catalog}.ops.dq_gold_checks "
        "WHERE status = 'FAIL' AND severity = 'ERROR'",
    )
    assert failed == []


def test_all_eight_checks_are_published(w, warehouse_id, catalog):
    rows = run_sql(w, warehouse_id, f"SELECT check_name FROM {catalog}.ops.dq_gold_checks")
    assert {r["check_name"] for r in rows} == EXPECTED_CHECKS


def test_warn_failures_are_reported_not_failed(w, warehouse_id, catalog, capsys):
    warn = run_sql(
        w, warehouse_id,
        f"SELECT check_name, failed_rows FROM {catalog}.ops.dq_gold_checks "
        "WHERE status = 'FAIL' AND severity = 'WARN'",
    )
    with capsys.disabled():
        for row in warn:
            print(f"\nWARN dq check failing: {row['check_name']} ({row['failed_rows']} rows)")
    assert count(w, warehouse_id, f"{catalog}.ops.dq_gold_checks") == len(EXPECTED_CHECKS)
