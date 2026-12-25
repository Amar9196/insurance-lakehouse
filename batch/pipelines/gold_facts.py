"""Gold facts.

* claim_state: latest version of each claim (AUTO CDC, SCD Type 1)
* fact_claim_payment: one row per payment
* fact_claim: one row per claim, linked to the policy version in force when the
  claim was reported, with the amount paid so far
* fact_policy_premium: one row per policy and month, earned premium of the policy
  version in force at the end of the month
"""

import dlt

CATALOG = spark.conf.get("catalog_name")  # noqa: F821 (provided by the pipeline runtime)
AUDIT_COLS = ["_ingest_ts", "_source_file", "_ingest_date"]


@dlt.view(name="claim_changes")
def claim_changes():
    return spark.readStream.table(f"{CATALOG}.silver.claims")  # noqa: F821


dlt.create_streaming_table(
    name="claim_state",
    comment="Latest state of each claim, maintained by AUTO CDC (SCD Type 1).",
    table_properties={"quality": "gold"},
)
dlt.create_auto_cdc_flow(
    target="claim_state",
    source="claim_changes",
    keys=["claim_id"],
    sequence_by="updated_at",
    stored_as_scd_type=1,
    except_column_list=AUDIT_COLS,
)


@dlt.table(
    name="fact_claim_payment",
    comment="Claim payments.",
    table_properties={"quality": "gold"},
)
def fact_claim_payment():
    return spark.sql(  # noqa: F821
        f"""
        SELECT payment_id, claim_id, payment_date,
               cast(date_format(payment_date, 'yyyyMMdd') AS INT) AS payment_date_key,
               amount
        FROM {CATALOG}.silver.claim_payments
        """
    )


@dlt.table(
    name="fact_claim",
    comment="Claims at their latest state, linked to the policy version at report date.",
    table_properties={"quality": "gold"},
)
@dlt.expect("policy_resolved", "policy_key IS NOT NULL")
@dlt.expect_or_drop("claim_amount_positive", "claim_amount > 0")
def fact_claim():
    return spark.sql(  # noqa: F821
        """
        WITH paid AS (
          SELECT claim_id, sum(amount) AS paid_amount, count(*) AS payment_count
          FROM fact_claim_payment GROUP BY claim_id
        )
        SELECT
          c.claim_id,
          p.policy_key,
          c.policy_id,
          p.customer_id,
          p.agent_id,
          p.coverage_code,
          cast(date_format(c.reported_date, 'yyyyMMdd') AS INT) AS reported_date_key,
          c.loss_date,
          c.reported_date,
          c.claim_type,
          c.claim_amount,
          c.status,
          coalesce(paid.paid_amount, 0) AS paid_amount,
          coalesce(paid.payment_count, 0) AS payment_count,
          c.updated_at
        FROM claim_state c
        LEFT JOIN dim_policy p
          ON p.policy_id = c.policy_id
         AND cast(c.reported_date AS TIMESTAMP) >= p.valid_from
         AND (p.valid_to IS NULL OR cast(c.reported_date AS TIMESTAMP) < p.valid_to)
        LEFT JOIN paid ON paid.claim_id = c.claim_id
        """
    )


@dlt.table(
    name="fact_policy_premium",
    comment="Monthly earned premium per policy (annual premium / 12) while the policy is active.",
    table_properties={"quality": "gold"},
)
def fact_policy_premium():
    return spark.sql(  # noqa: F821
        f"""
        WITH horizon AS (
          SELECT cast(max(updated_at) AS DATE) AS as_of FROM {CATALOG}.silver.policies
        ),
        spans AS (
          SELECT policy_id, min(effective_date) AS start_date, max(expiration_date) AS end_date
          FROM {CATALOG}.silver.policies GROUP BY policy_id
        ),
        months AS (
          SELECT s.policy_id,
                 explode(sequence(trunc(s.start_date, 'MM'),
                                  trunc(least(s.end_date, h.as_of), 'MM'),
                                  INTERVAL 1 MONTH)) AS month
          FROM spans s CROSS JOIN horizon h
        )
        SELECT
          p.policy_key,
          m.policy_id,
          p.customer_id,
          p.agent_id,
          p.coverage_code,
          m.month,
          cast(p.annual_premium / 12 AS DECIMAL(12,2)) AS earned_premium
        FROM months m
        JOIN dim_policy p
          ON p.policy_id = m.policy_id
         AND p.valid_from < add_months(m.month, 1)
         AND (p.valid_to IS NULL OR p.valid_to >= add_months(m.month, 1))
        WHERE p.status = 'ACTIVE'
        """
    )
