"""Tests for batch/pipelines/gold_quality.py (the checks behind ops.dq_gold_checks)."""
from datetime import datetime

import pytest
from conftest import local_sql, make_view

DIM = "customer_id string, valid_from timestamp, valid_to timestamp, is_current boolean"


@pytest.fixture(scope="module")
def quality(load_pipeline):
    return load_pipeline("batch/pipelines/gold_quality.py", {"catalog_name": "insurance_dev"})


def d(day):
    return datetime(2024, 1, day)


def check_row(spark, sql):
    return spark.sql(sql).collect()[0]


def test_scd_continuity_text(quality):
    sql = quality._scd_continuity("dim_policy", "policy_id")
    assert "'dim_policy_scd_continuity' AS check_name" in sql
    assert "PARTITION BY policy_id ORDER BY valid_from" in sql and "FROM dim_policy" in sql


def test_one_current_text(quality):
    sql = quality._one_current("dim_customer", "customer_id")
    assert "'dim_customer_one_current_version' AS check_name" in sql
    assert "GROUP BY customer_id" in sql and "current_versions <> 1" in sql


def test_table_registered_in_ops_schema(quality):
    t = quality.dlt.tables["insurance_dev.ops.dq_gold_checks"]
    assert t["table_properties"] == {"quality": "ops"}


def test_dq_sql_contains_every_check_with_severity_mapping(quality):
    sql = quality.dlt.tables["insurance_dev.ops.dq_gold_checks"]["fn"]()
    for name in ("dim_customer_scd_continuity", "dim_policy_scd_continuity",
                 "dim_customer_one_current_version", "dim_policy_one_current_version",
                 "fact_claim_policy_resolved", "fact_claim_payment_has_claim",
                 "dim_customer_matches_silver", "fact_claim_matches_silver",
                 *[f"{t}_not_empty" for t in (
                     "dim_customer", "dim_policy", "fact_claim", "fact_claim_payment",
                     "fact_policy_premium")],
                 *[f"{e}_quarantine_share" for e in (
                     "agents", "coverages", "customers", "vehicles", "policies", "claims",
                     "claim_payments")]):
        assert name in sql
    assert "insurance_dev.silver.customers" in sql and "insurance_dev.silver.claims" in sql
    assert "WHEN check_name = 'fact_claim_policy_resolved' THEN 'WARN'" in sql


@pytest.mark.spark
def test_scd_continuity_passes_clean_chain_and_detects_gap(spark, quality):
    make_view(spark, "dim_customer", DIM, [
        ("C1", d(1), d(5), False), ("C1", d(5), None, True),   # clean chain
    ])
    clean = check_row(spark, quality._scd_continuity("dim_customer", "customer_id"))
    assert (clean.check_name, clean.checked_rows, clean.failed_rows) == (
        "dim_customer_scd_continuity", 2, 0)
    make_view(spark, "dim_customer", DIM, [
        ("C2", d(1), d(5), False), ("C2", d(7), None, True),   # gap: 5 -> 7
    ])
    gap = check_row(spark, quality._scd_continuity("dim_customer", "customer_id"))
    assert gap.failed_rows == 1


@pytest.mark.spark
def test_scd_continuity_detects_closed_last_version_and_open_middle_version(spark, quality):
    make_view(spark, "dim_customer", DIM, [
        ("C3", d(1), d(5), False),           # last version closed: nothing follows it
        ("C4", d(1), None, True), ("C4", d(5), None, True),  # open version followed by another
    ])
    r = check_row(spark, quality._scd_continuity("dim_customer", "customer_id"))
    assert r.failed_rows == 2


@pytest.mark.spark
def test_one_current_detects_zero_and_two_current_versions(spark, quality):
    make_view(spark, "dim_customer", DIM, [
        ("C1", d(1), None, True),                                  # ok
        ("C2", d(1), d(2), False),                                 # no current
        ("C3", d(1), None, True), ("C3", d(2), None, True),        # two current
    ])
    r = check_row(spark, quality._one_current("dim_customer", "customer_id"))
    assert (r.checked_rows, r.failed_rows) == (3, 2)


def test_max_quarantine_share_is_loose(quality):
    assert quality.MAX_QUARANTINE_SHARE == 0.5


def test_not_empty_and_quarantine_share_text(quality):
    assert "'fact_claim_not_empty' AS check_name" in quality._not_empty("fact_claim")
    sql = quality._quarantine_share("claims")
    assert "insurance_dev.silver.claims" in sql and "insurance_dev.ops.quarantine_claims" in sql
    assert "'claims_quarantine_share' AS check_name" in sql


def _share_row(spark, quality, silver_n, quarantine_n):
    make_view(spark, "silver_claims", "claim_id string", [(f"S{i}",) for i in range(silver_n)])
    make_view(spark, "ops_quarantine_claims", "claim_id string",
              [(f"Q{i}",) for i in range(quarantine_n)])
    return check_row(spark, local_sql(quality._quarantine_share("claims")))


@pytest.mark.spark
def test_quarantine_share_fails_above_limit_and_passes_at_boundary(spark, quality):
    at_limit = _share_row(spark, quality, 5, 5)
    assert (at_limit.checked_rows, at_limit.failed_rows) == (10, 0)
    assert _share_row(spark, quality, 4, 6).failed_rows == 1
    assert _share_row(spark, quality, 9, 1).failed_rows == 0
    assert _share_row(spark, quality, 0, 0).failed_rows == 0  # emptiness is caught by not_empty


@pytest.mark.spark
def test_not_empty_fails_on_zero_rows(spark, quality):
    make_view(spark, "fact_claim", "claim_id string", [])
    empty = check_row(spark, quality._not_empty("fact_claim"))
    assert (empty.checked_rows, empty.failed_rows) == (0, 1)
    make_view(spark, "fact_claim", "claim_id string", [("K1",)])
    assert check_row(spark, quality._not_empty("fact_claim")).failed_rows == 0


def _dq_views(spark, *, broken):
    make_view(spark, "dim_customer", DIM, [("C1", d(1), d(5), False), ("C1", d(5), None, True)])
    make_view(spark, "dim_policy",
              "policy_id string, valid_from timestamp, valid_to timestamp, is_current boolean",
              [("P1", d(1), None, True)])
    make_view(spark, "fact_claim", "claim_id string, policy_key string",
              [("K1", "pk1"), ("K2", None if broken else "pk2")])
    make_view(spark, "fact_claim_payment", "payment_id string, claim_id string",
              [("PAY1", "K1"), ("PAY2", "MISSING" if broken else "K2")])
    make_view(spark, "fact_policy_premium", "policy_id string", [("P1",)])
    make_view(spark, "silver_customers", "customer_id string", [("C1",), ("C1",)])
    for entity in ("agents", "coverages", "vehicles", "policies", "claim_payments"):
        make_view(spark, f"silver_{entity}", "k string", [("a",), ("b",)])
    for entity in ("agents", "coverages", "customers", "vehicles", "policies", "claims",
                   "claim_payments"):
        make_view(spark, f"ops_quarantine_{entity}", "k string", [("q",)])
    make_view(spark, "silver_claims", "claim_id string",
              [("K1",), ("K2",), ("K3",)] if broken else [("K1",), ("K2",)])


def _results(spark, quality):
    sql = quality.dlt.tables["insurance_dev.ops.dq_gold_checks"]["fn"]()
    return {r.check_name: r for r in spark.sql(local_sql(sql)).collect()}


@pytest.mark.spark
def test_dq_gold_checks_all_pass_on_consistent_data(spark, quality):
    _dq_views(spark, broken=False)
    res = _results(spark, quality)
    assert len(res) == 20
    assert {r.status for r in res.values()} == {"PASS"}
    assert all(r.checked_at is not None for r in res.values())


@pytest.mark.spark
def test_dq_gold_checks_status_and_severity_when_data_is_broken(spark, quality):
    _dq_views(spark, broken=True)
    res = _results(spark, quality)
    assert res["fact_claim_policy_resolved"].status == "FAIL"
    assert res["fact_claim_policy_resolved"].severity == "WARN"
    assert res["fact_claim_payment_has_claim"].status == "FAIL"
    assert res["fact_claim_payment_has_claim"].severity == "ERROR"
    assert res["fact_claim_matches_silver"].failed_rows == 1
    assert res["dim_customer_scd_continuity"].status == "PASS"
    assert {r.severity for n, r in res.items() if n != "fact_claim_policy_resolved"} == {"ERROR"}
