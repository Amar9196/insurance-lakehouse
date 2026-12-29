"""Gold KPI marts: loss ratio, claim frequency and claim severity."""

import dlt


@dlt.table(
    name="mart_loss_ratio",
    comment=(
        "Incurred losses divided by earned premium by month, region and coverage. Claims whose "
        "policy did not resolve are under UNKNOWN. REJECTED claims are excluded from incurred "
        "loss and claim_count."
    ),
    table_properties={"quality": "gold"},
)
def mart_loss_ratio():
    return spark.sql(  # noqa: F821
        """
        WITH prem AS (
          SELECT f.month, coalesce(a.region, 'UNKNOWN') AS region,
                 coalesce(f.coverage_code, 'UNKNOWN') AS coverage_code,
                 sum(f.earned_premium) AS earned_premium
          FROM fact_policy_premium f LEFT JOIN dim_agent a ON a.agent_id = f.agent_id
          GROUP BY 1, 2, 3
        ),
        loss AS (
          SELECT trunc(c.reported_date, 'MM') AS month,
                 coalesce(a.region, 'UNKNOWN') AS region,
                 coalesce(c.coverage_code, 'UNKNOWN') AS coverage_code,
                 sum(c.claim_amount) AS incurred_loss, count(*) AS claim_count
          FROM fact_claim c LEFT JOIN dim_agent a ON a.agent_id = c.agent_id
          WHERE c.status <> 'REJECTED'
          GROUP BY 1, 2, 3
        )
        SELECT
          coalesce(prem.month, loss.month) AS month,
          coalesce(prem.region, loss.region) AS region,
          coalesce(prem.coverage_code, loss.coverage_code) AS coverage_code,
          coalesce(prem.earned_premium, 0) AS earned_premium,
          coalesce(loss.incurred_loss, 0) AS incurred_loss,
          coalesce(loss.claim_count, 0) AS claim_count,
          CASE WHEN prem.earned_premium > 0
               THEN round(coalesce(loss.incurred_loss, 0) / prem.earned_premium, 4) END
            AS loss_ratio
        FROM prem FULL OUTER JOIN loss
          ON prem.month = loss.month AND prem.region = loss.region
         AND prem.coverage_code = loss.coverage_code
        """
    )


@dlt.table(
    name="mart_claim_frequency",
    comment=(
        "Claims per active policy by month, region and coverage. Counts all reported claims, "
        "including REJECTED; claims whose policy did not resolve are under UNKNOWN. Months "
        "with claims but no active policies have active_policies 0 and a NULL frequency."
    ),
    table_properties={"quality": "gold"},
)
def mart_claim_frequency():
    return spark.sql(  # noqa: F821
        """
        WITH pol AS (
          SELECT f.month, coalesce(a.region, 'UNKNOWN') AS region,
                 coalesce(f.coverage_code, 'UNKNOWN') AS coverage_code,
                 count(DISTINCT f.policy_id) AS active_policies
          FROM fact_policy_premium f LEFT JOIN dim_agent a ON a.agent_id = f.agent_id
          GROUP BY 1, 2, 3
        ),
        clm AS (
          SELECT trunc(c.reported_date, 'MM') AS month,
                 coalesce(a.region, 'UNKNOWN') AS region,
                 coalesce(c.coverage_code, 'UNKNOWN') AS coverage_code,
                 count(*) AS claim_count
          FROM fact_claim c LEFT JOIN dim_agent a ON a.agent_id = c.agent_id
          GROUP BY 1, 2, 3
        )
        SELECT coalesce(pol.month, clm.month) AS month,
               coalesce(pol.region, clm.region) AS region,
               coalesce(pol.coverage_code, clm.coverage_code) AS coverage_code,
               coalesce(pol.active_policies, 0) AS active_policies,
               coalesce(clm.claim_count, 0) AS claim_count,
               CASE WHEN pol.active_policies > 0
                    THEN round(coalesce(clm.claim_count, 0) / pol.active_policies, 4) END
                 AS claim_frequency
        FROM pol FULL OUTER JOIN clm
          ON pol.month = clm.month AND pol.region = clm.region
         AND pol.coverage_code = clm.coverage_code
        """
    )


@dlt.table(
    name="mart_claim_severity",
    comment=(
        "Claim amount statistics by month, region and claim type. Counts all reported claims, "
        "including REJECTED; claims whose policy did not resolve are under UNKNOWN."
    ),
    table_properties={"quality": "gold"},
)
def mart_claim_severity():
    return spark.sql(  # noqa: F821
        """
        SELECT trunc(c.reported_date, 'MM') AS month,
               coalesce(a.region, 'UNKNOWN') AS region, c.claim_type,
               count(*) AS claim_count,
               round(avg(c.claim_amount), 2) AS avg_claim_amount,
               round(percentile_approx(c.claim_amount, 0.5), 2) AS median_claim_amount,
               max(c.claim_amount) AS max_claim_amount,
               sum(c.claim_amount) AS total_claim_amount
        FROM fact_claim c LEFT JOIN dim_agent a ON a.agent_id = c.agent_id
        GROUP BY 1, 2, 3
        """
    )
