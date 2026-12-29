"""Tests for streaming/pipelines/stream_silver.py.

Not unit tested: `withWatermark` plus `dropDuplicatesWithinWatermark` in `_silver`. Spark rejects
both on a batch DataFrame, so the wrapper is only checked for the decorator metadata and the order
of its calls on a recording stand-in for the stream. Parsing, the rule expressions and the
quarantine expression run on batch DataFrames. Late-event and duplicate handling is covered by the
acceptance tests against the real stream pipeline.
"""
import json
from datetime import datetime, timedelta, timezone

import pytest

pytestmark = pytest.mark.spark

BRONZE_DDL = (
    "stream string, shardId string, partitionKey string, sequenceNumber string, "
    "approximateArrivalTimestamp timestamp, _ingest_ts timestamp, payload string"
)


@pytest.fixture(scope="module")
def ss(load_pipeline, spark):
    return load_pipeline("streaming/pipelines/stream_silver.py", {"catalog_name": "insurance_dev"})


def iso(delta=timedelta(0)):
    return (datetime.now(timezone.utc) + delta).isoformat(timespec="milliseconds")


def bronze(spark, payloads):
    ts = datetime(2024, 6, 1)
    return spark.createDataFrame(
        [("s", "sh", "pk", str(i), ts, ts, p) for i, p in enumerate(payloads)], BRONZE_DDL
    )


def claim(**over):
    base = {"event_id": "E1", "claim_id": "C1", "policy_id": "P1", "event_type": "fnol",
            "amount": 100.0, "event_ts": iso()}
    return json.dumps({**base, **over})


def tele(**over):
    base = {"event_id": "T1", "policy_id": "P1", "vehicle_id": "V1", "speed": 60.0,
            "hard_brake": False, "latitude": 40.0, "longitude": -100.0, "event_ts": iso()}
    return json.dumps({**base, **over})


def rules_of(ss, name):
    return {n: ss._safe(e) for n, e in ss.EVENTS[name]["rules"].items()}


def passing(spark, ss, name, payloads):
    parsed = ss._parse(bronze(spark, payloads), name)
    return [r.payload for r in parsed.filter(ss._passes_expr(rules_of(ss, name))).collect()]


def test_constants(ss):
    assert ss.WATERMARK == "10 minutes"
    assert ss.CATALOG == "insurance_dev"
    assert set(ss.EVENTS) == {"claim_events", "telematics_events"}


def test_safe_wraps_in_coalesce(ss):
    assert ss._safe("x > 1") == "coalesce(x > 1, false)"


def test_registered_tables_and_expectations(ss):
    for name in ss.EVENTS:
        s = ss.dlt.tables[f"insurance_dev.silver.{name}"]
        q = ss.dlt.tables[f"insurance_dev.ops.quarantine_{name}"]
        assert s["table_properties"] == {"quality": "silver"}
        assert q["table_properties"] == {"quality": "quarantine"}
        ((kind, rules),) = s["expectations"]
        assert kind == "expect_all_or_drop" and rules == rules_of(ss, name)


def test_parse_valid_malformed_and_missing_field_claims(spark, ss):
    df = bronze(spark, [claim(), "{not json", json.dumps({"claim_id": "C9"})])
    rows = ss._parse(df, "claim_events").collect()
    assert rows[0].event_type == "FNOL" and rows[0].event_id == "E1"
    assert float(rows[0].amount) == 100.0 and rows[0].event_ts is not None
    assert rows[0]._ingest_ts is not None and rows[0].shardId == "sh"
    assert rows[1].event_id is None and rows[1].payload == "{not json"
    assert rows[2].claim_id == "C9" and rows[2].event_id is None


def test_parse_telematics_keeps_types(spark, ss):
    r = ss._parse(bronze(spark, [tele()]), "telematics_events").collect()[0]
    assert r.hard_brake is False and r.speed == 60.0 and r.latitude == 40.0
    assert r.vehicle_id == "V1"


def test_passes_expr_keeps_only_rows_passing_every_rule(spark, ss):
    good = claim()
    kept = passing(spark, ss, "claim_events", [
        good, "{not json", claim(event_id=""), claim(amount=-1), claim(event_type="WEIRD"),
        json.dumps({"claim_id": "C1"}),
    ])
    assert kept == [good]


@pytest.mark.parametrize("name", ["claim_events", "telematics_events"])
def test_event_ts_not_future_boundaries(spark, ss, name):
    make = claim if name == "claim_events" else tele
    ok_soon = make(event_ts=iso(timedelta(minutes=4)))
    past = make(event_ts=iso(timedelta(days=-30)))
    too_far = [
        make(event_ts=iso(timedelta(minutes=10))),
        make(event_ts=iso(timedelta(hours=23))),
        make(event_ts="2099-01-01T00:00:00.000+00:00"),
    ]
    assert passing(spark, ss, name, [ok_soon, *too_far, past]) == [ok_soon, past]


def test_future_bound_constant_used_by_both_streams(ss):
    assert ss.MAX_FUTURE_SECONDS == 300
    for name in ss.EVENTS:
        assert ss.EVENTS[name]["rules"]["event_ts_not_future"].endswith("+ 300")


def test_future_telematics_event_is_quarantined_with_rule_name(spark, ss):
    parsed = ss._parse(
        bronze(spark, [tele(event_ts=iso(timedelta(hours=1))), tele()]), "telematics_events"
    )
    rows = parsed.withColumn(
        "_failed_rules", ss._failed_rules_col(rules_of(ss, "telematics_events"))
    ).collect()
    assert rows[0]._failed_rules == ["event_ts_not_future"]
    assert rows[1]._failed_rules == []


@pytest.mark.parametrize(
    ("speed", "ok"), [(0, True), (250, True), (-0.1, False), (250.1, False), (None, False)]
)
def test_speed_plausible_boundaries(spark, ss, speed, ok):
    payload = tele(speed=speed)
    assert (passing(spark, ss, "telematics_events", [payload]) == [payload]) is ok


@pytest.mark.parametrize(
    ("lat", "lon", "ok"),
    [(90, 180, True), (-90, -180, True), (90.5, 0, False), (0, -180.5, False), (None, 0, False)],
)
def test_location_valid_boundaries(spark, ss, lat, lon, ok):
    payload = tele(latitude=lat, longitude=lon)
    assert (passing(spark, ss, "telematics_events", [payload]) == [payload]) is ok


def test_failed_rules_col_names_each_failing_rule(spark, ss):
    parsed = ss._parse(bronze(spark, [claim(), "{not json", claim(amount=-5, event_id="")]),
                       "claim_events")
    rows = parsed.withColumn(
        "_failed_rules", ss._failed_rules_col(rules_of(ss, "claim_events"))
    ).collect()
    assert rows[0]._failed_rules == []
    assert set(rows[1]._failed_rules) == set(ss.EVENTS["claim_events"]["rules"])
    assert sorted(rows[2]._failed_rules) == ["amount_positive", "event_id_present"]


def test_silver_wrapper_validates_before_watermark_and_dedup(spark, ss):
    stream = ss.spark.readStream
    stream.calls.clear()
    ss.dlt.tables["insurance_dev.silver.claim_events"]["fn"]()
    names = [n for n, _, _ in stream.calls]
    assert stream.args_of("table") == [("insurance_dev.bronze.stream_claim_events",)]
    assert stream.args_of("withWatermark") == [("event_ts", "10 minutes")]
    assert stream.args_of("dropDuplicatesWithinWatermark") == [(["event_id"],)]
    assert names.index("filter") < names.index("withWatermark") < names.index(
        "dropDuplicatesWithinWatermark"
    )
    assert stream.args_of("drop") == [("payload",)]


def test_quarantine_wrapper_keeps_failing_rows_without_dedup(spark, ss):
    stream = ss.spark.readStream
    stream.calls.clear()
    ss.dlt.tables["insurance_dev.ops.quarantine_telematics_events"]["fn"]()
    assert stream.args_of("table") == [("insurance_dev.bronze.stream_telematics_events",)]
    assert stream.args_of("dropDuplicatesWithinWatermark") == []
    assert stream.args_of("withColumn")[-1][0] == "_failed_rules"


def test_wrappers_call_the_extracted_helpers(spark, ss, monkeypatch):
    seen = {}

    def fake_passes(rules):
        seen["passes"] = set(rules)
        return "passes-sentinel"

    def fake_failed(rules):
        seen["failed"] = set(rules)
        return "failed-sentinel"

    monkeypatch.setattr(ss.module, "_passes_expr", fake_passes)
    monkeypatch.setattr(ss.module, "_failed_rules_col", fake_failed)
    stream = ss.spark.readStream
    stream.calls.clear()
    ss.dlt.tables["insurance_dev.silver.claim_events"]["fn"]()
    assert stream.args_of("filter") == [("passes-sentinel",)]
    assert seen["passes"] == set(ss.EVENTS["claim_events"]["rules"])
    stream.calls.clear()
    ss.dlt.tables["insurance_dev.ops.quarantine_claim_events"]["fn"]()
    assert ("_failed_rules", "failed-sentinel") in stream.args_of("withColumn")
    assert seen["failed"] == set(ss.EVENTS["claim_events"]["rules"])
