"""Tests for streaming/pipelines/stream_gold.py.

Not unit tested: the 10 minute watermark that closes the 5 minute windows (needs a streaming
query). `_five_minute_agg` is run on a batch DataFrame, which gives the same aggregation without
the watermark; the wrapper is checked for the watermark call it makes. Late events dropped by the
watermark are covered by the acceptance tests.
"""
from datetime import datetime
from decimal import Decimal

import pytest
from conftest import local_sql, make_view

pytestmark = pytest.mark.spark


@pytest.fixture(scope="module")
def sg(load_pipeline, spark):
    return load_pipeline("streaming/pipelines/stream_gold.py", {"catalog_name": "insurance_dev"})


def ts(h, m, s=0):
    return datetime(2024, 6, 1, h, m, s)


def test_registered_tables(sg):
    assert set(sg.dlt.tables) == {
        "insurance_dev.gold.fact_claim_event",
        "insurance_dev.gold.mart_realtime_claims_5min",
        "insurance_dev.gold.fraud_alerts",
    }
    assert all(t["table_properties"] == {"quality": "gold"} for t in sg.dlt.tables.values())


def test_fact_claim_event_selects_event_columns(spark, sg):
    sg.spark.readStream.calls.clear()
    sg.dlt.tables["insurance_dev.gold.fact_claim_event"]["fn"]()
    assert sg.spark.readStream.args_of("table") == [("insurance_dev.silver.claim_events",)]
    selected = sg.spark.readStream.args_of("select")[0]
    assert selected[:6] == ("event_id", "claim_id", "policy_id", "event_type", "amount", "event_ts")
    assert len(selected) == 8


def test_five_minute_agg_counts_per_window_and_type(spark, sg):
    events = spark.createDataFrame(
        [(ts(12, 1), "FNOL", Decimal("100")), (ts(12, 2), "FNOL", Decimal("50")),
         (ts(12, 3), "APPROVED", Decimal("100")), (ts(12, 6), "PAID", Decimal("100")),
         (ts(12, 7), "REJECTED", Decimal("30")), (ts(12, 9), "UPDATED", Decimal("30"))],
        "event_ts timestamp, event_type string, amount decimal(12,2)",
    )
    rows = sorted(sg._five_minute_agg(events).collect(), key=lambda r: r.window_start)
    assert [r.window_start for r in rows] == [ts(12, 0), ts(12, 5)]
    assert [r.window_end for r in rows] == [ts(12, 5), ts(12, 10)]
    first, second = rows
    assert (first.claims_opened, float(first.amount_opened), first.claims_approved) == (2, 150.0, 1)
    assert (first.claims_rejected, first.claims_paid, first.events) == (0, 0, 3)
    assert (second.claims_opened, float(second.amount_opened)) == (0, 0.0)
    assert (second.claims_rejected, second.claims_paid, second.events) == (1, 1, 3)


def test_mart_wrapper_applies_10_minute_watermark_then_aggregates(spark, sg):
    sg.spark.readStream.calls.clear()
    sg.dlt.tables["insurance_dev.gold.mart_realtime_claims_5min"]["fn"]()
    assert sg.spark.readStream.args_of("table") == [("insurance_dev.silver.claim_events",)]
    assert sg.spark.readStream.args_of("withWatermark") == [("event_ts", "10 minutes")]
    assert len(sg.spark.readStream.args_of("groupBy")) == 1


def _fraud_views(spark):
    make_view(spark, "gold_fact_claim_event",
              "policy_id string, claim_id string, event_type string, amount double, "
              "event_ts timestamp",
              [("P1", "C1", "FNOL", 100.0, ts(10, 0)),            # three FNOLs within 24h
               ("P1", "C2", "FNOL", 100.0, ts(11, 0)),
               ("P1", "C3", "FNOL", 100.0, ts(12, 0)),
               ("P2", "C4", "FNOL", 100.0, ts(10, 0)),            # only two
               ("P2", "C5", "FNOL", 100.0, ts(11, 0)),
               ("P3", "C6", "FNOL", 100.0, datetime(2024, 5, 1)),  # three, but days apart
               ("P3", "C7", "FNOL", 100.0, datetime(2024, 5, 10)),
               ("P3", "C8", "FNOL", 100.0, datetime(2024, 5, 20)),
               ("P4", "C9", "FNOL", 2000.0, ts(9, 0)),            # large vs coverage average
               ("P5", "C10", "FNOL", 500.0, ts(9, 0)),            # below 4x the average
               ("P4", "C9", "PAID", 5000.0, ts(9, 30))])          # not an FNOL: ignored
    make_view(spark, "gold_fact_claim", "coverage_code string, claim_amount double",
              [("COLL", 100.0)] * 9 + [("COLL", 2000.0)])         # average 290, 4x = 1160
    make_view(spark, "gold_dim_policy",
              "policy_id string, coverage_code string, is_current boolean",
              [(p, "COLL", True) for p in ("P1", "P2", "P3", "P4", "P5")]
              + [("P4", "OLD", False)])
    make_view(spark, "silver_telematics_events",
              "policy_id string, event_ts timestamp, speed double, hard_brake boolean",
              [("P6", ts(8, 0), 130.0, True),    # alert
               ("P6", ts(8, 1), 119.9, True),    # too slow
               ("P6", ts(8, 2), 150.0, False)])  # no hard braking


def alerts(spark, sg):
    sql = sg.dlt.tables["insurance_dev.gold.fraud_alerts"]["fn"]()
    return spark.sql(local_sql(sql)).collect()


def test_fraud_alert_rules(spark, sg):
    _fraud_views(spark)
    rows = alerts(spark, sg)
    by_rule = {}
    for r in rows:
        by_rule.setdefault(r.rule, []).append(r)
    assert set(by_rule) == {"REPEATED_FNOL_24H", "LARGE_CLAIM_VS_COVERAGE_AVG",
                            "TELEMATICS_ANOMALY"}
    (repeated,) = by_rule["REPEATED_FNOL_24H"]
    assert (repeated.policy_id, repeated.claim_id, repeated.severity) == ("P1", "C3", "HIGH")
    assert repeated.detail.endswith("3")
    (large,) = by_rule["LARGE_CLAIM_VS_COVERAGE_AVG"]
    assert (large.policy_id, large.claim_id, large.severity) == ("P4", "C9", "MEDIUM")
    (anomaly,) = by_rule["TELEMATICS_ANOMALY"]
    assert (anomaly.policy_id, anomaly.claim_id, anomaly.severity) == ("P6", None, "LOW")
    assert anomaly.event_ts == ts(8, 0)
    assert len(rows) == 3


def test_fraud_alert_ids_are_deterministic_and_distinct(spark, sg):
    _fraud_views(spark)
    first = {(r.rule, r.alert_id) for r in alerts(spark, sg)}
    second = {(r.rule, r.alert_id) for r in alerts(spark, sg)}
    assert first == second
    ids = [a for _, a in first]
    assert len(set(ids)) == 3 and all(len(i) == 64 for i in ids)


def test_mart_wrapper_delegates_to_five_minute_agg(spark, sg, monkeypatch):
    received = []

    def fake_agg(events):
        received.append(events)
        return "agg"

    monkeypatch.setattr(sg.module, "_five_minute_agg", fake_agg)
    sg.spark.readStream.calls.clear()
    out = sg.dlt.tables["insurance_dev.gold.mart_realtime_claims_5min"]["fn"]()
    assert out == "agg"
    assert received == [sg.spark.readStream]
