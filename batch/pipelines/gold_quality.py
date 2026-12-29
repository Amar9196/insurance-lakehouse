"""Gold data quality checks, published to <catalog>.ops.dq_gold_checks.

Each row is one check: how many rows it examined, how many failed, PASS or FAIL, and a
severity. The orchestration job stops on ERROR failures and only reports WARN failures.
"""

import dlt

CATALOG = spark.conf.get("catalog_name")  # noqa: F821 (provided by the pipeline runtime)

# Loose on purpose: the generator dirties about 1% of rows, so only a gross failure trips it.
MAX_QUARANTINE_SHARE = 0.5
NON_EMPTY_TABLES = ["dim_customer", "dim_policy", "fact_claim", "fact_claim_payment",
                    "fact_policy_premium"]
ENTITIES = ["agents", "coverages", "customers", "vehicles", "policies", "claims",
            "claim_payments"]


def _scd_continuity(dim: str, key: str) -> str:
    """Versions must chain without gaps or overlaps: valid_to equals the next valid_from."""
    return f"""
        SELECT '{dim}_scd_continuity' AS check_name,
               count(*) AS checked_rows,
               sum(CASE WHEN (valid_to IS NOT NULL AND (nxt IS NULL OR nxt <> valid_to))
                          OR (valid_to IS NULL AND nxt IS NOT NULL)
                        THEN 1 ELSE 0 END) AS failed_rows
        FROM (SELECT valid_to,
                     lead(valid_from) OVER (PARTITION BY {key} ORDER BY valid_from) AS nxt
              FROM {dim})
    """


def _one_current(dim: str, key: str) -> str:
    return f"""
        SELECT '{dim}_one_current_version' AS check_name,
               count(*) AS checked_rows,
               sum(CASE WHEN current_versions <> 1 THEN 1 ELSE 0 END) AS failed_rows
        FROM (SELECT {key}, sum(CASE WHEN is_current THEN 1 ELSE 0 END) AS current_versions
              FROM {dim} GROUP BY {key})
    """


def _not_empty(table: str) -> str:
    return f"""
        SELECT '{table}_not_empty' AS check_name,
               count(*) AS checked_rows,
               CASE WHEN count(*) = 0 THEN 1 ELSE 0 END AS failed_rows
        FROM {table}
    """


def _quarantine_share(entity: str) -> str:
    """Fails when more than MAX_QUARANTINE_SHARE of an entity's validated rows were quarantined."""
    silver = f"{CATALOG}.silver.{entity}"
    quarantine = f"{CATALOG}.ops.quarantine_{entity}"
    return f"""
        SELECT '{entity}_quarantine_share' AS check_name,
               s.n + q.n AS checked_rows,
               CASE WHEN q.n > {MAX_QUARANTINE_SHARE} * (s.n + q.n) THEN 1 ELSE 0 END AS failed_rows
        FROM (SELECT count(*) AS n FROM {silver}) s,
             (SELECT count(*) AS n FROM {quarantine}) q
    """


@dlt.table(
    name=f"{CATALOG}.ops.dq_gold_checks",
    comment="Results of Gold data quality checks for the latest pipeline update.",
    table_properties={"quality": "ops"},
)
def dq_gold_checks():
    checks = [
        _scd_continuity("dim_customer", "customer_id"),
        _scd_continuity("dim_policy", "policy_id"),
        _one_current("dim_customer", "customer_id"),
        _one_current("dim_policy", "policy_id"),
        """
        SELECT 'fact_claim_policy_resolved', count(*),
               sum(CASE WHEN policy_key IS NULL THEN 1 ELSE 0 END)
        FROM fact_claim
        """,
        """
        SELECT 'fact_claim_payment_has_claim', count(*),
               sum(CASE WHEN c.claim_id IS NULL THEN 1 ELSE 0 END)
        FROM fact_claim_payment p LEFT JOIN fact_claim c ON c.claim_id = p.claim_id
        """,
        f"""
        SELECT 'dim_customer_matches_silver',
               (SELECT count(DISTINCT customer_id) FROM {CATALOG}.silver.customers),
               abs((SELECT count(DISTINCT customer_id) FROM {CATALOG}.silver.customers)
                   - (SELECT count(*) FROM dim_customer WHERE is_current))
        """,
        f"""
        SELECT 'fact_claim_matches_silver',
               (SELECT count(DISTINCT claim_id) FROM {CATALOG}.silver.claims),
               abs((SELECT count(DISTINCT claim_id) FROM {CATALOG}.silver.claims)
                   - (SELECT count(*) FROM fact_claim))
        """,
        *[_not_empty(t) for t in NON_EMPTY_TABLES],
        *[_quarantine_share(e) for e in ENTITIES],
    ]
    union = "\nUNION ALL\n".join(checks)
    return spark.sql(  # noqa: F821
        f"""
        SELECT check_name, checked_rows, failed_rows,
               CASE WHEN failed_rows = 0 THEN 'PASS' ELSE 'FAIL' END AS status,
               CASE WHEN check_name = 'fact_claim_policy_resolved' THEN 'WARN'
                    ELSE 'ERROR' END AS severity,
               current_timestamp() AS checked_at
        FROM ({union})
        """
    )
