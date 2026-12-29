"""Row counts and cross-table consistency of the gold layer after a batch run.

Bounds follow the generator (data/generator/generate.py). Tune the customer range to the run
with ACCEPTANCE_MIN_CUSTOMERS / ACCEPTANCE_MAX_CUSTOMERS.
"""
import os

import pytest

from acceptance.helpers import count, scalar

pytestmark = pytest.mark.usefixtures("batch_run")

GOLD_TABLES = [
    "dim_customer", "dim_policy", "dim_vehicle", "dim_agent", "dim_coverage", "dim_date",
    "fact_claim", "fact_claim_payment", "fact_policy_premium",
    "mart_loss_ratio", "mart_claim_frequency", "mart_claim_severity",
]
ENTITIES = [
    "agents", "coverages", "customers", "vehicles", "policies", "claims", "claim_payments",
]
MAX_QUARANTINE_SHARE = 0.10  # generator --dirty-rate defaults to 0.01


@pytest.mark.parametrize("table", GOLD_TABLES)
def test_gold_table_is_not_empty(w, warehouse_id, catalog, table):
    assert count(w, warehouse_id, f"{catalog}.gold.{table}") > 0


def test_dim_coverage_has_the_five_known_coverages(w, warehouse_id, catalog):
    assert count(w, warehouse_id, f"{catalog}.gold.dim_coverage") == 5


def test_dim_date_spans_2023_to_2027(w, warehouse_id, catalog):
    assert count(w, warehouse_id, f"{catalog}.gold.dim_date") == 1826


def test_current_customers_within_expected_range(w, warehouse_id, catalog):
    low = int(os.environ.get("ACCEPTANCE_MIN_CUSTOMERS", "1"))
    high = int(os.environ.get("ACCEPTANCE_MAX_CUSTOMERS", "1000000"))
    current = count(w, warehouse_id, f"{catalog}.gold.dim_customer", "is_current")
    assert low <= current <= high


def test_dim_customer_current_matches_silver(w, warehouse_id, catalog):
    silver = scalar(w, warehouse_id,
                    f"SELECT count(DISTINCT customer_id) FROM {catalog}.silver.customers")
    assert count(w, warehouse_id, f"{catalog}.gold.dim_customer", "is_current") == int(silver)


def test_fact_claim_matches_silver(w, warehouse_id, catalog):
    silver = scalar(w, warehouse_id,
                    f"SELECT count(DISTINCT claim_id) FROM {catalog}.silver.claims")
    assert count(w, warehouse_id, f"{catalog}.gold.fact_claim") == int(silver)


def test_severity_mart_accounts_for_every_claim(w, warehouse_id, catalog):
    total = scalar(w, warehouse_id,
                   f"SELECT sum(claim_count) FROM {catalog}.gold.mart_claim_severity")
    assert int(total) == count(w, warehouse_id, f"{catalog}.gold.fact_claim")


@pytest.mark.parametrize("entity", ENTITIES)
def test_quarantine_share_is_small(w, warehouse_id, catalog, entity):
    kept = count(w, warehouse_id, f"{catalog}.silver.{entity}")
    dropped = count(w, warehouse_id, f"{catalog}.ops.quarantine_{entity}")
    assert kept > 0
    assert dropped / (kept + dropped) < MAX_QUARANTINE_SHARE
