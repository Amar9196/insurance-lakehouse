"""Tests for batch/pipelines/gold_dimensions.py, gold_facts.py and gold_marts.py.

With the stub `spark.sql` the table functions return their SQL text, which is checked directly and
then executed on a local SparkSession against temp views (`conftest.local_sql` maps
`insurance_dev.silver.x` to the view `silver_x`; unqualified names such as `fact_claim` are views of
that name). Not unit tested: `create_auto_cdc_flow` semantics (only the arguments are asserted),
because AUTO CDC exists only in the Lakeflow runtime.
"""
from datetime import date, datetime
from decimal import Decimal

import pytest
from conftest import local_sql, make_view

CONF = {"catalog_name": "insurance_dev"}
AUDIT = ["_ingest_ts", "_source_file", "_ingest_date"]


@pytest.fixture(scope="module")
def dims(load_pipeline):
    return load_pipeline("batch/pipelines/gold_dimensions.py", CONF)


@pytest.fixture(scope="module")
def facts(load_pipeline):
    return load_pipeline("batch/pipelines/gold_facts.py", CONF)


@pytest.fixture(scope="module")
def marts(load_pipeline):
    return load_pipeline("batch/pipelines/gold_marts.py", CONF)


def sql_of(pipeline, name):
    return pipeline.dlt.tables[name]["fn"]()


def run(spark, text):
    return spark.sql(local_sql(text))


# ---------- SQL text (no Spark needed) ----------

def test_plain_dimensions_read_silver_in_the_configured_catalog(dims):
    assert "insurance_dev.silver.vehicles" in sql_of(dims, "dim_vehicle")
    assert "insurance_dev.silver.agents" in sql_of(dims, "dim_agent")
    assert "insurance_dev.silver.coverages" in sql_of(dims, "dim_coverage")


def test_plain_dimension_columns(dims):
    assert "vehicle_id, customer_id, vin, make, model, year, vehicle_value" in sql_of(
        dims, "dim_vehicle"
    )
    assert "agent_id, name, region, state" in sql_of(dims, "dim_agent")
    assert "coverage_code, coverage_name, base_rate" in sql_of(dims, "dim_coverage")


@pytest.mark.parametrize(
    ("name", "key", "entity", "silver"),
    [
        ("dim_customer", "customer_id", "customer", "customers"),
        ("dim_policy", "policy_id", "policy", "policies"),
    ],
)
def test_scd2_dimension_definitions(dims, name, key, entity, silver):
    assert f"{name}_changes" in dims.dlt.views
    dims.spark.readStream.calls.clear()
    dims.dlt.views[f"{name}_changes"]["fn"]()
    assert dims.spark.readStream.args_of("table")[-1] == (f"insurance_dev.silver.{silver}",)
    assert any(t["name"] == f"{name}_scd2" for t in dims.dlt.streaming_tables)
    flow = next(f for f in dims.dlt.cdc_flows if f["target"] == f"{name}_scd2")
    assert flow["source"] == f"{name}_changes"
    assert flow["keys"] == [key]
    assert flow["sequence_by"] == "updated_at"
    assert flow["stored_as_scd_type"] == 2
    assert flow["except_column_list"] == AUDIT
    assert flow["track_history_except_column_list"] == ["updated_at"]
    sql = sql_of(dims, name)
    assert f"AS {entity}_key" in sql and f"concat_ws('|', {key}," in sql
    assert f"FROM {name}_scd2" in sql
    assert "`__START_AT` AS valid_from" in sql and "AS is_current" in sql


def test_claim_state_is_scd_type_1(facts):
    flow = facts.dlt.cdc_flows[0]
    assert flow["target"] == "claim_state" and flow["source"] == "claim_changes"
    assert flow["keys"] == ["claim_id"] and flow["sequence_by"] == "updated_at"
    assert flow["stored_as_scd_type"] == 1
    assert flow["except_column_list"] == AUDIT
    assert facts.dlt.streaming_tables[0]["name"] == "claim_state"


def test_claim_changes_view_reads_silver_claims(facts):
    facts.spark.readStream.calls.clear()
    facts.dlt.views["claim_changes"]["fn"]()
    assert facts.spark.readStream.args_of("table") == [("insurance_dev.silver.claims",)]


def test_fact_claim_expectations(facts):
    kinds = facts.dlt.tables["fact_claim"]["expectations"]
    assert ("expect", "policy_resolved", "policy_key IS NOT NULL") in kinds
    assert ("expect_or_drop", "claim_amount_positive", "claim_amount > 0") in kinds


def test_every_gold_table_is_tagged_gold(dims, facts, marts):
    for p in (dims, facts, marts):
        for t in p.dlt.tables.values():
            assert t["table_properties"] == {"quality": "gold"}


# ---------- executed on a local SparkSession ----------

@pytest.mark.spark
def test_plain_dimensions_execute(spark, dims):
    make_view(spark, "silver_vehicles",
              "vehicle_id string, customer_id string, vin string, make string, model string, "
              "year int, vehicle_value decimal(12,2), extra string",
              [("V1", "C1", "1HGCM82633A004352", "Honda", "Civic", 2020, Decimal("15000.00"), "x")])
    make_view(spark, "silver_agents", "agent_id string, name string, region string, state string, "
              "extra string", [("A1", "Jo", "WEST", "CA", "x")])
    make_view(spark, "silver_coverages",
              "coverage_code string, coverage_name string, base_rate decimal(12,2), extra string",
              [("FULL", "Full", Decimal("9.50"), "x")])
    v = run(spark, sql_of(dims, "dim_vehicle"))
    assert v.columns == ["vehicle_id", "customer_id", "vin", "make", "model", "year",
                         "vehicle_value"]
    assert v.count() == 1
    assert run(spark, sql_of(dims, "dim_agent")).columns == ["agent_id", "name", "region", "state"]
    assert run(spark, sql_of(dims, "dim_coverage")).collect()[0].coverage_code == "FULL"


@pytest.mark.spark
def test_dim_date(spark, dims):
    df = run(spark, sql_of(dims, "dim_date"))
    assert df.count() == 1826  # 2023-01-01 .. 2027-12-31 including 2024-02-29
    rows = {r.date: r for r in df.collect()}
    leap = rows[date(2024, 2, 29)]
    assert leap.date_key == 20240229 and leap.month_name == "February" and leap.quarter == 1
    assert rows[date(2024, 1, 6)].is_weekend is True  # Saturday
    assert rows[date(2024, 1, 7)].is_weekend is True  # Sunday
    assert rows[date(2024, 1, 8)].is_weekend is False
    assert rows[date(2027, 12, 31)].year == 2027 and rows[date(2023, 1, 1)].day == 1


@pytest.mark.spark
@pytest.mark.parametrize(
    ("name", "key", "col"), [("dim_customer", "customer_id", "customer_key"),
                             ("dim_policy", "policy_id", "policy_key")]
)
def test_scd2_view_adds_surrogate_key_and_validity_columns(spark, dims, name, key, col):
    make_view(spark, f"{name}_scd2",
              f"{key} string, v string, `__START_AT` timestamp, `__END_AT` timestamp",
              [("K1", "a", datetime(2024, 1, 1), datetime(2024, 2, 1)),
               ("K1", "b", datetime(2024, 2, 1), None)])
    df = run(spark, sql_of(dims, name))
    assert "__START_AT" not in df.columns and "__END_AT" not in df.columns
    rows = sorted(df.collect(), key=lambda r: r.valid_from)
    assert [r.is_current for r in rows] == [False, True]
    assert rows[0].valid_to == rows[1].valid_from and rows[1].valid_to is None
    assert len({r[col] for r in rows}) == 2 and all(len(r[col]) == 64 for r in rows)


@pytest.mark.spark
def test_fact_claim_payment_adds_date_key(spark, facts):
    make_view(spark, "silver_claim_payments",
              "payment_id string, claim_id string, payment_date date, amount decimal(12,2)",
              [("PAY1", "C1", date(2024, 3, 9), Decimal("50.00"))])
    r = run(spark, sql_of(facts, "fact_claim_payment")).collect()[0]
    assert r.payment_date_key == 20240309 and r.amount == Decimal("50.00")


@pytest.mark.spark
def test_fact_claim_joins_policy_version_in_force_and_defaults_paid_to_zero(spark, facts):
    make_view(spark, "claim_state",
              "claim_id string, policy_id string, loss_date date, reported_date date, "
              "claim_type string, claim_amount decimal(12,2), status string, updated_at timestamp",
              [("C1", "P1", date(2024, 2, 10), date(2024, 2, 15), "THEFT", Decimal("500"), "OPEN",
                datetime(2024, 2, 15)),
               ("C2", "P1", date(2024, 3, 9), date(2024, 3, 10), "THEFT", Decimal("700"), "PAID",
                datetime(2024, 3, 10)),
               ("C3", "P1", date(2023, 11, 30), date(2023, 12, 1), "THEFT", Decimal("90"), "OPEN",
                datetime(2023, 12, 1))])
    make_view(spark, "dim_policy",
              "policy_key string, policy_id string, customer_id string, agent_id string, "
              "coverage_code string, valid_from timestamp, valid_to timestamp",
              [("k1", "P1", "CU1", "A1", "COLL", datetime(2024, 1, 1), datetime(2024, 3, 1)),
               ("k2", "P1", "CU1", "A1", "FULL", datetime(2024, 3, 1), None)])
    make_view(spark, "fact_claim_payment", "claim_id string, amount decimal(12,2)",
              [("C1", Decimal("100")), ("C1", Decimal("50"))])
    rows = {r.claim_id: r for r in run(spark, sql_of(facts, "fact_claim")).collect()}
    assert rows["C1"].policy_key == "k1" and rows["C1"].coverage_code == "COLL"
    assert rows["C2"].policy_key == "k2" and rows["C2"].coverage_code == "FULL"
    assert rows["C3"].policy_key is None  # reported before any policy version existed
    assert (rows["C1"].paid_amount, rows["C1"].payment_count) == (Decimal("150"), 2)
    assert (rows["C2"].paid_amount, rows["C2"].payment_count) == (0, 0)
    assert rows["C1"].reported_date_key == 20240215
    assert len(rows) == 3


@pytest.mark.spark
def test_fact_policy_premium_spans_months_and_uses_version_in_force(spark, facts):
    make_view(spark, "silver_policies",
              "policy_id string, effective_date date, expiration_date date, updated_at timestamp",
              [("P1", date(2024, 1, 15), date(2025, 1, 15), datetime(2024, 3, 15)),
               ("P1", date(2024, 1, 15), date(2025, 1, 15), datetime(2024, 4, 20)),
               ("P2", date(2024, 1, 15), date(2025, 1, 15), datetime(2024, 4, 20))])
    make_view(spark, "dim_policy",
              "policy_key string, policy_id string, customer_id string, agent_id string, "
              "coverage_code string, annual_premium decimal(12,2), status string, "
              "valid_from timestamp, valid_to timestamp",
              [("k1", "P1", "CU", "A1", "COLL", Decimal("1200"), "ACTIVE",
                datetime(2024, 1, 10), datetime(2024, 3, 15)),
               ("k2", "P1", "CU", "A1", "COLL", Decimal("2400"), "ACTIVE",
                datetime(2024, 3, 15), None),
               ("k3", "P2", "CU", "A1", "COLL", Decimal("1200"), "CANCELLED",
                datetime(2024, 1, 10), None)])
    rows = sorted(run(spark, sql_of(facts, "fact_policy_premium")).collect(), key=lambda r: r.month)
    assert [(r.month, r.policy_key, r.earned_premium) for r in rows] == [
        (date(2024, 1, 1), "k1", Decimal("100.00")),
        (date(2024, 2, 1), "k1", Decimal("100.00")),
        (date(2024, 3, 1), "k2", Decimal("200.00")),
        (date(2024, 4, 1), "k2", Decimal("200.00")),
    ]  # P2 is cancelled, so it earns nothing


def _mart_views(spark):
    make_view(spark, "dim_agent", "agent_id string, region string",
              [("A1", "WEST"), ("A2", "EAST")])
    make_view(spark, "fact_policy_premium",
              "month date, policy_id string, agent_id string, coverage_code string, "
              "earned_premium decimal(12,2)",
              [(date(2024, 1, 1), "P1", "A1", "COLL", Decimal("600")),
               (date(2024, 1, 1), "P2", "A1", "COLL", Decimal("400")),
               (date(2024, 1, 1), "P3", "A2", "FULL", Decimal("100"))])
    make_view(spark, "fact_claim",
              "reported_date date, agent_id string, coverage_code string, claim_type string, "
              "claim_amount decimal(12,2), status string",
              [(date(2024, 1, 5), "A1", "COLL", "THEFT", Decimal("100"), "PAID"),
               (date(2024, 1, 9), "A1", "COLL", "THEFT", Decimal("200"), "OPEN"),
               (date(2024, 1, 9), "A1", "COLL", "THEFT", Decimal("300"), "OPEN"),
               (date(2024, 1, 9), "A1", "COLL", "THEFT", Decimal("999"), "REJECTED"),
               (date(2024, 2, 3), "A1", "COLL", "THEFT", Decimal("300"), "PAID"),
               # policy did not resolve: no agent and no coverage
               (date(2024, 1, 20), None, None, "WEATHER", Decimal("50"), "OPEN"),
               (date(2024, 1, 21), None, None, "WEATHER", Decimal("70"), "REJECTED")])


@pytest.mark.spark
def test_mart_loss_ratio(spark, marts):
    _mart_views(spark)
    rows = {(r.month, r.region): r for r in run(spark, sql_of(marts, "mart_loss_ratio")).collect()}
    jan = rows[(date(2024, 1, 1), "WEST")]
    assert (jan.earned_premium, jan.incurred_loss, jan.claim_count) == (1000, 600, 3)  # no REJECTED
    assert float(jan.loss_ratio) == 0.6
    feb = rows[(date(2024, 2, 1), "WEST")]  # losses but no premium
    assert feb.earned_premium == 0 and feb.loss_ratio is None and feb.incurred_loss == 300
    east = rows[(date(2024, 1, 1), "EAST")]  # premium but no losses
    assert east.incurred_loss == 0 and float(east.loss_ratio) == 0.0
    unknown = rows[(date(2024, 1, 1), "UNKNOWN")]  # unresolved policy, REJECTED excluded
    assert (unknown.coverage_code, unknown.claim_count, unknown.incurred_loss) == (
        "UNKNOWN", 1, 50)
    assert unknown.earned_premium == 0 and unknown.loss_ratio is None
    total = sum(r.claim_count for r in rows.values())
    assert total == 5  # 7 claims in fact_claim minus the 2 REJECTED


@pytest.mark.spark
def test_mart_claim_frequency(spark, marts):
    _mart_views(spark)
    rows = {(r.month, r.region): r
            for r in run(spark, sql_of(marts, "mart_claim_frequency")).collect()}
    west = rows[(date(2024, 1, 1), "WEST")]
    assert west.active_policies == 2 and west.claim_count == 4
    assert float(west.claim_frequency) == 2.0
    east = rows[(date(2024, 1, 1), "EAST")]
    assert east.claim_count == 0 and float(east.claim_frequency) == 0.0
    feb = rows[(date(2024, 2, 1), "WEST")]  # claims but no active policies: kept, no ratio
    assert (feb.active_policies, feb.claim_count, feb.claim_frequency) == (0, 1, None)
    unknown = rows[(date(2024, 1, 1), "UNKNOWN")]  # unresolved policy, REJECTED included
    assert (unknown.coverage_code, unknown.claim_count, unknown.active_policies) == (
        "UNKNOWN", 2, 0)
    assert sum(r.claim_count for r in rows.values()) == 7  # every claim in fact_claim


@pytest.mark.spark
def test_mart_claim_severity(spark, marts):
    _mart_views(spark)
    rows = {(r.month, r.region): r
            for r in run(spark, sql_of(marts, "mart_claim_severity")).collect()}
    jan = rows[(date(2024, 1, 1), "WEST")]
    assert jan.claim_count == 4 and float(jan.total_claim_amount) == 1599.0
    assert float(jan.max_claim_amount) == 999.0 and float(jan.avg_claim_amount) == 399.75
    assert float(jan.median_claim_amount) in (200.0, 300.0)
    assert rows[(date(2024, 2, 1), "WEST")].claim_count == 1
    unknown = rows[(date(2024, 1, 1), "UNKNOWN")]
    assert unknown.claim_count == 2 and float(unknown.total_claim_amount) == 120.0
    assert sum(r.claim_count for r in rows.values()) == 7
