"""Silver layer: typed, validated and deduplicated records.

For every entity:
  * `<catalog>.silver.<entity>`         rows that pass all quality rules
  * `<catalog>.ops.quarantine_<entity>` rows that fail at least one rule, with the
                                        names of the failed rules in `_failed_rules`

Casts use try_cast so a malformed value becomes NULL (and fails a rule) instead of
failing the pipeline. Rows are validated first; the rows that pass are then deduplicated
with a watermark-bounded deduplication. Versioned entities keep one row per
(key, updated_at), which gives Gold the change history it needs for SCD Type 2.

Pipeline configuration:
    catalog_name  Unity Catalog catalog that holds the bronze, silver and ops schemas
"""

import dlt
from pyspark.sql import functions as F

CATALOG = spark.conf.get("catalog_name")  # noqa: F821 (provided by the pipeline runtime)

STATES = "'CA','WA','OR','AZ','TX','FL','GA','NC','NY','NJ','MA','PA','IL','OH','MI','MN'"
COVERAGE_CODES = "'LIAB','COLL','COMP','FULL','UMUI'"

# Each entity: dedup keys, output column expressions over the bronze columns,
# and quality rules written over the output columns.
ENTITIES = {
    "agents": {
        "keys": ["agent_id"],
        "cols": {
            "agent_id": "trim(agent_id)",
            "name": "trim(name)",
            "region": "upper(trim(region))",
            "state": "upper(trim(state))",
        },
        "rules": {
            "agent_id_present": "agent_id IS NOT NULL AND agent_id <> ''",
            "state_valid": f"state IN ({STATES})",
        },
    },
    "coverages": {
        "keys": ["coverage_code"],
        "cols": {
            "coverage_code": "upper(trim(coverage_code))",
            "coverage_name": "trim(coverage_name)",
            "base_rate": "try_cast(base_rate AS DECIMAL(12,2))",
        },
        "rules": {
            "coverage_code_valid": f"coverage_code IN ({COVERAGE_CODES})",
            "base_rate_positive": "base_rate > 0",
        },
    },
    "customers": {
        "keys": ["customer_id", "updated_at"],
        "cols": {
            "customer_id": "trim(customer_id)",
            "first_name": "trim(first_name)",
            "last_name": "trim(last_name)",
            "email": "lower(trim(email))",
            "dob": "try_cast(dob AS DATE)",
            "gender": "upper(trim(gender))",
            "marital_status": "upper(trim(marital_status))",
            "address": "trim(address)",
            "city": "trim(city)",
            "state": "upper(trim(state))",
            "zip": "trim(zip)",
            "risk_tier": "upper(trim(risk_tier))",
            "updated_at": "try_cast(updated_at AS TIMESTAMP)",
        },
        "rules": {
            "customer_id_present": "customer_id IS NOT NULL AND customer_id <> ''",
            "email_present": "email IS NOT NULL AND email <> ''",
            "state_valid": f"state IN ({STATES})",
            "dob_plausible": "dob BETWEEN DATE'1900-01-01' AND date_sub(current_date(), 16 * 365)",
            "risk_tier_valid": "risk_tier IN ('LOW','MEDIUM','HIGH')",
            "updated_at_present": "updated_at IS NOT NULL",
        },
    },
    "vehicles": {
        "keys": ["vehicle_id"],
        "cols": {
            "vehicle_id": "trim(vehicle_id)",
            "customer_id": "trim(customer_id)",
            "vin": "upper(trim(vin))",
            "make": "trim(make)",
            "model": "trim(model)",
            "year": "try_cast(year AS INT)",
            "vehicle_value": "try_cast(vehicle_value AS DECIMAL(12,2))",
        },
        "rules": {
            "vehicle_id_present": "vehicle_id IS NOT NULL AND vehicle_id <> ''",
            "customer_id_present": "customer_id IS NOT NULL AND customer_id <> ''",
            "vin_valid": "length(vin) = 17",
            "year_plausible": "year BETWEEN 1980 AND year(current_date()) + 1",
            "value_positive": "vehicle_value > 0",
        },
    },
    "policies": {
        "keys": ["policy_id", "updated_at"],
        "cols": {
            "policy_id": "trim(policy_id)",
            "customer_id": "trim(customer_id)",
            "vehicle_id": "trim(vehicle_id)",
            "agent_id": "trim(agent_id)",
            "coverage_code": "upper(trim(coverage_code))",
            "effective_date": "try_cast(effective_date AS DATE)",
            "expiration_date": "try_cast(expiration_date AS DATE)",
            "annual_premium": "try_cast(annual_premium AS DECIMAL(12,2))",
            "status": "upper(trim(status))",
            "updated_at": "try_cast(updated_at AS TIMESTAMP)",
        },
        "rules": {
            "policy_id_present": "policy_id IS NOT NULL AND policy_id <> ''",
            "customer_id_present": "customer_id IS NOT NULL AND customer_id <> ''",
            "premium_positive": "annual_premium > 0",
            "dates_ordered": "expiration_date > effective_date",
            "status_valid": "status IN ('ACTIVE','CANCELLED','EXPIRED')",
            "coverage_valid": f"coverage_code IN ({COVERAGE_CODES})",
            "updated_at_present": "updated_at IS NOT NULL",
        },
    },
    "claims": {
        "keys": ["claim_id", "updated_at"],
        "cols": {
            "claim_id": "trim(claim_id)",
            "policy_id": "trim(policy_id)",
            "loss_date": "try_cast(loss_date AS DATE)",
            "reported_date": "try_cast(reported_date AS DATE)",
            "claim_type": "upper(trim(claim_type))",
            "claim_amount": "try_cast(claim_amount AS DECIMAL(12,2))",
            "status": "upper(trim(status))",
            "updated_at": "try_cast(updated_at AS TIMESTAMP)",
        },
        "rules": {
            "claim_id_present": "claim_id IS NOT NULL AND claim_id <> ''",
            "policy_id_present": "policy_id IS NOT NULL AND policy_id <> ''",
            "amount_positive": "claim_amount > 0",
            "reported_after_loss": "reported_date >= loss_date",
            "status_valid": "status IN ('OPEN','PAID','REJECTED')",
            "claim_type_valid": (
                "claim_type IN ('COLLISION','THEFT','VANDALISM','WEATHER','LIABILITY')"
            ),
            "updated_at_present": "updated_at IS NOT NULL",
        },
    },
    "claim_payments": {
        "keys": ["payment_id"],
        "cols": {
            "payment_id": "trim(payment_id)",
            "claim_id": "trim(claim_id)",
            "payment_date": "try_cast(payment_date AS DATE)",
            "amount": "try_cast(amount AS DECIMAL(12,2))",
        },
        "rules": {
            "payment_id_present": "payment_id IS NOT NULL AND payment_id <> ''",
            "claim_id_present": "claim_id IS NOT NULL AND claim_id <> ''",
            "amount_positive": "amount > 0",
            "payment_date_present": "payment_date IS NOT NULL",
        },
    },
}

AUDIT_COLS = ["_ingest_ts", "_source_file", "_ingest_date"]


def _safe(expr: str) -> str:
    """A rule that evaluates to NULL counts as failed."""
    return f"coalesce({expr}, false)"


def _select_typed(df, entity: str):
    cols = [F.expr(e).alias(c) for c, e in ENTITIES[entity]["cols"].items()]
    return df.select(*cols, *AUDIT_COLS)


def _failed_rules_col(rules: dict):
    return F.filter(
        F.array(*[F.when(~F.expr(r), F.lit(n)) for n, r in rules.items()]),
        lambda x: x.isNotNull(),
    )


def _passes_expr(rules: dict):
    return F.expr(" AND ".join(f"({r})" for r in rules.values()))


def _typed(entity: str):
    return _select_typed(
        spark.readStream.table(f"{CATALOG}.bronze.{entity}"), entity  # noqa: F821
    )


def _deduplicated(df, entity: str):
    """Deduplicate after validation, so an invalid row cannot hide a corrected row with its key."""
    return df.withWatermark("_ingest_ts", "1 day").dropDuplicatesWithinWatermark(
        ENTITIES[entity]["keys"]
    )


def _define(entity: str) -> None:
    cfg = ENTITIES[entity]
    rules = {name: _safe(expr) for name, expr in cfg["rules"].items()}

    @dlt.table(
        name=f"{CATALOG}.silver.{entity}",
        comment=f"Validated and deduplicated {entity}.",
        table_properties={"quality": "silver"},
    )
    # The explicit filter in the query is the real gate. The expectation repeats the rules so the
    # pipeline UI shows a per-rule metric; with the filter first, its drop counts stay near zero.
    @dlt.expect_all_or_drop(rules)
    def _silver():
        return _deduplicated(_typed(entity).filter(_passes_expr(rules)), entity)

    @dlt.table(
        name=f"{CATALOG}.ops.quarantine_{entity}",
        comment=f"{entity} rows that failed at least one silver quality rule.",
        table_properties={"quality": "quarantine"},
    )
    def _quarantine():
        failed = _failed_rules_col(rules)
        return (
            _typed(entity)
            .withColumn("_failed_rules", failed)
            .filter(F.size("_failed_rules") > 0)
        )


for _entity in ENTITIES:
    _define(_entity)
