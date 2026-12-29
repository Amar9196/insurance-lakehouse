"""Results of the gold data quality checks that the dq_gate task enforces."""
import pytest

from acceptance.helpers import run_sql

EXPECTED_CHECKS = {
    "dim_customer_scd_continuity", "dim_policy_scd_continuity",
    "dim_customer_one_current_version", "dim_policy_one_current_version",
    "fact_claim_policy_resolved", "fact_claim_payment_has_claim",
    "dim_customer_matches_silver", "fact_claim_matches_silver",
    "dim_customer_not_empty", "dim_policy_not_empty", "fact_claim_not_empty",
    "fact_claim_payment_not_empty", "fact_policy_premium_not_empty",
    "agents_quarantine_share", "coverages_quarantine_share", "customers_quarantine_share",
    "vehicles_quarantine_share", "policies_quarantine_share", "claims_quarantine_share",
    "claim_payments_quarantine_share",
}

pytestmark = pytest.mark.usefixtures("batch_ok")


def test_no_error_severity_check_failed(w, warehouse_id, catalog):
    # Same predicate as batch/jobs/dq_gate.sql.
    failed = run_sql(
        w, warehouse_id,
        f"SELECT check_name, failed_rows FROM {catalog}.ops.dq_gold_checks "
        "WHERE status = 'FAIL' AND severity = 'ERROR'",
    )
    assert failed == []


def test_all_twenty_checks_are_published(w, warehouse_id, catalog):
    rows = run_sql(w, warehouse_id, f"SELECT check_name FROM {catalog}.ops.dq_gold_checks")
    assert len(EXPECTED_CHECKS) == 20
    assert {r["check_name"] for r in rows} == EXPECTED_CHECKS


def test_only_the_policy_link_check_is_warn_severity(w, warehouse_id, catalog):
    rows = run_sql(
        w, warehouse_id, f"SELECT check_name, severity FROM {catalog}.ops.dq_gold_checks"
    )
    warn_checks = {r["check_name"] for r in rows if r["severity"] == "WARN"}
    assert warn_checks == {"fact_claim_policy_resolved"}


def test_warn_failures_are_reported(w, warehouse_id, catalog, capsys):
    # Informational: prints WARN-severity checks that fail, and asserts only that they are the
    # known one. A failing WARN check does not fail the batch job.
    warn = run_sql(
        w, warehouse_id,
        f"SELECT check_name, failed_rows FROM {catalog}.ops.dq_gold_checks "
        "WHERE status = 'FAIL' AND severity = 'WARN'",
    )
    assert {r["check_name"] for r in warn} <= {"fact_claim_policy_resolved"}
    with capsys.disabled():
        for row in warn:
            print(f"\nWARN dq check failing: {row['check_name']} ({row['failed_rows']} rows)")
