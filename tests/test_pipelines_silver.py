"""Tests for batch/pipelines/silver_transform.py.

Not unit tested (Lakeflow runtime or structured streaming only): `withWatermark` and
`dropDuplicatesWithinWatermark` need a streaming DataFrame, and `expect_all_or_drop` row
dropping is done by the pipeline engine. The wrappers are checked for the calls they make
(table name, filter, then watermark and dedup keys) using a recording stand-in for
`spark.readStream`; the
typing, rules and quarantine expression are executed on batch DataFrames. Row-level behavior of
the full pipeline is covered by the acceptance tests.
"""
from datetime import date, datetime

import pytest

pytestmark = pytest.mark.spark

CONF = {"catalog_name": "insurance_dev"}
AUDIT = {"_ingest_ts": datetime(2024, 1, 1), "_source_file": "f", "_ingest_date": date(2024, 1, 1)}
AUDIT_DDL = "_ingest_ts timestamp, _source_file string, _ingest_date date"


@pytest.fixture(scope="module")
def silver(load_pipeline, spark):
    return load_pipeline("batch/pipelines/silver_transform.py", CONF)


def bronze(spark, silver, entity, rows):
    """A bronze-like DataFrame: every source column is a string, plus the audit columns."""
    cols = list(silver.ENTITIES[entity]["cols"])
    ddl = ", ".join(f"{c} string" for c in cols) + ", " + AUDIT_DDL
    data = [tuple(r.get(c) for c in cols) + tuple(AUDIT.values()) for r in rows]
    return spark.createDataFrame(data, ddl)


def passes(spark, silver, entity, rule, row):
    df = silver._select_typed(bronze(spark, silver, entity, [row]), entity)
    out = df.select(silver.F.expr(silver._safe(silver.ENTITIES[entity]["rules"][rule])).alias("ok"))
    return out.collect()[0]["ok"]


def test_all_seven_entities_defined(silver):
    assert list(silver.ENTITIES) == [
        "agents", "coverages", "customers", "vehicles", "policies", "claims", "claim_payments",
    ]


def test_catalog_read_from_pipeline_conf(silver):
    assert silver.CATALOG == "insurance_dev"


def test_safe_wraps_rule_so_null_means_failed(silver):
    assert silver._safe("a > 1") == "coalesce(a > 1, false)"


def test_every_entity_registers_silver_and_quarantine_tables(silver):
    for e, cfg in silver.ENTITIES.items():
        s = silver.dlt.tables[f"insurance_dev.silver.{e}"]
        q = silver.dlt.tables[f"insurance_dev.ops.quarantine_{e}"]
        assert s["table_properties"] == {"quality": "silver"}
        assert q["table_properties"] == {"quality": "quarantine"}
        assert q["expectations"] == []
        ((kind, rules),) = s["expectations"]
        assert kind == "expect_all_or_drop"
        assert list(rules) == list(cfg["rules"])
        assert all(r == f"coalesce({cfg['rules'][n]}, false)" for n, r in rules.items())


def test_every_rule_and_column_expression_resolves(spark, silver):
    for e, cfg in silver.ENTITIES.items():
        df = silver._select_typed(bronze(spark, silver, e, []), e)
        assert df.columns == [*cfg["cols"], "_ingest_ts", "_source_file", "_ingest_date"]
        for rule in cfg["rules"].values():
            df.select(silver.F.expr(silver._safe(rule))).collect()  # raises if it cannot resolve


def test_select_typed_trims_and_normalizes_case(spark, silver):
    row = {"agent_id": "  A1 ", "name": " Jo ", "region": " west ", "state": " ca "}
    out = silver._select_typed(bronze(spark, silver, "agents", [row]), "agents").collect()[0]
    assert (out.agent_id, out.name, out.region, out.state) == ("A1", "Jo", "WEST", "CA")
    assert out._source_file == "f" and out._ingest_ts == AUDIT["_ingest_ts"]


def test_select_typed_malformed_values_become_null(spark, silver):
    row = {"claim_id": "C1", "claim_amount": "12x", "loss_date": "not-a-date",
           "updated_at": "nope", "status": " paid "}
    out = silver._select_typed(bronze(spark, silver, "claims", [row]), "claims").collect()[0]
    assert out.claim_amount is None and out.loss_date is None and out.updated_at is None
    assert out.status == "PAID"


def test_select_typed_casts_valid_values(spark, silver):
    row = {"vehicle_id": "V1", "year": "2020", "vehicle_value": "15000.456", "vin": " abc "}
    out = silver._select_typed(bronze(spark, silver, "vehicles", [row]), "vehicles").collect()[0]
    assert out.year == 2020 and float(out.vehicle_value) == 15000.46 and out.vin == "ABC"


@pytest.mark.parametrize(
    ("entity", "rule", "row", "expected"),
    [
        ("agents", "state_valid", {"state": " ca"}, True),
        ("agents", "state_valid", {"state": "ZZ"}, False),
        ("agents", "state_valid", {"state": None}, False),
        ("customers", "dob_plausible", {"dob": "1990-05-01"}, True),
        ("customers", "dob_plausible", {"dob": "2999-01-01"}, False),
        ("customers", "dob_plausible", {"dob": "1850-01-01"}, False),
        ("customers", "dob_plausible", {"dob": "garbage"}, False),
        ("customers", "dob_plausible", {"dob": None}, False),
        ("vehicles", "vin_valid", {"vin": "1HGCM82633A004352"}, True),
        ("vehicles", "vin_valid", {"vin": "TOO-SHORT"}, False),
        ("vehicles", "vin_valid", {"vin": None}, False),
        ("vehicles", "year_plausible", {"year": "2015"}, True),
        ("vehicles", "year_plausible", {"year": "1979"}, False),
        ("vehicles", "year_plausible", {"year": "abc"}, False),
        ("policies", "dates_ordered",
         {"effective_date": "2024-01-01", "expiration_date": "2025-01-01"}, True),
        ("policies", "dates_ordered",
         {"effective_date": "2024-01-01", "expiration_date": "2024-01-01"}, False),
        ("policies", "dates_ordered", {"effective_date": "2024-01-01"}, False),
        ("policies", "status_valid", {"status": "active"}, True),
        ("policies", "status_valid", {"status": "LAPSED"}, False),
        ("policies", "status_valid", {"status": None}, False),
        ("claims", "reported_after_loss",
         {"loss_date": "2024-01-01", "reported_date": "2024-01-01"}, True),
        ("claims", "reported_after_loss",
         {"loss_date": "2024-01-02", "reported_date": "2024-01-01"}, False),
        ("claims", "reported_after_loss", {"loss_date": "2024-01-02"}, False),
        ("claims", "amount_positive", {"claim_amount": "0"}, False),
        ("claims", "amount_positive", {"claim_amount": "10.5"}, True),
        ("coverages", "base_rate_positive", {"base_rate": "-1"}, False),
        ("coverages", "coverage_code_valid", {"coverage_code": "full "}, True),
        ("claim_payments", "payment_date_present", {"payment_date": "bad"}, False),
    ],
)
def test_rules_with_valid_invalid_and_null_input(spark, silver, entity, rule, row, expected):
    assert passes(spark, silver, entity, rule, row) is expected


def test_failed_rules_col_lists_failing_rule_names(spark, silver):
    rules = {n: silver._safe(e) for n, e in silver.ENTITIES["claims"]["rules"].items()}
    good = {"claim_id": "C1", "policy_id": "P1", "loss_date": "2024-01-01",
            "reported_date": "2024-01-02", "claim_type": "theft", "claim_amount": "10",
            "status": "open", "updated_at": "2024-01-02 00:00:00"}
    bad = {**good, "claim_id": "C2", "claim_amount": "-1", "status": "WEIRD"}
    typed = silver._select_typed(bronze(spark, silver, "claims", [good, bad]), "claims")
    rows = {
        r.claim_id: r._failed_rules
        for r in typed.withColumn("_failed_rules", silver._failed_rules_col(rules)).collect()
    }
    assert rows["C1"] == []
    assert sorted(rows["C2"]) == ["amount_positive", "status_valid"]


def test_failed_rules_col_flags_null_values_as_failed(spark, silver):
    rules = {n: silver._safe(e) for n, e in silver.ENTITIES["claim_payments"]["rules"].items()}
    typed = silver._select_typed(
        bronze(spark, silver, "claim_payments", [{"payment_id": "P1"}]), "claim_payments"
    )
    row = typed.withColumn("_failed_rules", silver._failed_rules_col(rules)).collect()[0]
    assert set(row._failed_rules) == {
        "claim_id_present", "amount_positive", "payment_date_present",
    }


def test_typed_wrapper_reads_bronze_and_only_types(spark, silver):
    stream = silver.spark.readStream
    stream.calls.clear()
    silver._typed("customers")
    assert stream.args_of("table") == [("insurance_dev.bronze.customers",)]
    assert stream.args_of("withWatermark") == []
    assert stream.args_of("dropDuplicatesWithinWatermark") == []


def test_deduplicated_watermarks_then_dedups_on_entity_keys(spark, silver):
    stream = silver.spark.readStream
    stream.calls.clear()
    silver._deduplicated(stream, "customers")
    assert stream.args_of("withWatermark") == [("_ingest_ts", "1 day")]
    assert stream.args_of("dropDuplicatesWithinWatermark") == [(["customer_id", "updated_at"],)]
    names = [n for n, _, _ in stream.calls]
    assert names.index("withWatermark") < names.index("dropDuplicatesWithinWatermark")


def test_passes_expr_ands_every_rule(spark, silver):
    rules = {n: silver._safe(e) for n, e in silver.ENTITIES["agents"]["rules"].items()}
    good = {"agent_id": "A1", "state": "ca"}
    bad = {"agent_id": "A2", "state": "ZZ"}
    typed = silver._select_typed(bronze(spark, silver, "agents", [good, bad]), "agents")
    kept = [r.agent_id for r in typed.filter(silver._passes_expr(rules)).collect()]
    assert kept == ["A1"]


def test_silver_validates_before_watermark_and_dedup(spark, silver):
    stream = silver.spark.readStream
    stream.calls.clear()
    silver.dlt.tables["insurance_dev.silver.customers"]["fn"]()
    names = [n for n, _, _ in stream.calls]
    assert names.index("select") < names.index("filter") < names.index("withWatermark")
    assert names.index("withWatermark") < names.index("dropDuplicatesWithinWatermark")


def test_quarantine_adds_failed_rules_and_filters_without_dedup(spark, silver):
    stream = silver.spark.readStream
    stream.calls.clear()
    silver.dlt.tables["insurance_dev.ops.quarantine_agents"]["fn"]()
    assert stream.args_of("withColumn")[0][0] == "_failed_rules"
    assert len(stream.args_of("filter")) == 1
    assert stream.args_of("withWatermark") == []
    assert stream.args_of("dropDuplicatesWithinWatermark") == []


def test_silver_table_function_reads_bronze(spark, silver):
    stream = silver.spark.readStream
    stream.calls.clear()
    silver.dlt.tables["insurance_dev.silver.agents"]["fn"]()
    assert stream.args_of("table") == [("insurance_dev.bronze.agents",)]


def test_wrappers_call_the_extracted_helpers(spark, silver, monkeypatch):
    seen = {}

    def fake_select_typed(df, entity):
        seen["select_typed"] = entity
        return df

    def fake_failed_rules_col(rules):
        seen["failed_rules"] = set(rules)
        return "sentinel"

    monkeypatch.setattr(silver.module, "_select_typed", fake_select_typed)
    monkeypatch.setattr(silver.module, "_failed_rules_col", fake_failed_rules_col)
    silver.dlt.tables["insurance_dev.silver.agents"]["fn"]()
    assert seen["select_typed"] == "agents"
    silver.dlt.tables["insurance_dev.ops.quarantine_agents"]["fn"]()
    assert seen["failed_rules"] == set(silver.ENTITIES["agents"]["rules"])
    assert silver.spark.readStream.args_of("withColumn")[-1] == ("_failed_rules", "sentinel")
