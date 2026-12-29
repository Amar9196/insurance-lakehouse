"""Feature query shared by training and scoring."""

FEATURE_COLUMNS = [
    "claim_type", "coverage_code", "region", "risk_tier", "marital_status",
    "vehicle_make", "vehicle_value", "vehicle_year", "annual_premium",
]
CATEGORICAL = [
    "claim_type", "coverage_code", "region", "risk_tier", "marital_status", "vehicle_make",
]
NUMERIC = ["vehicle_value", "vehicle_year", "annual_premium"]
TARGET = "claim_amount"


def feature_sql(catalog: str) -> str:
    """One row per claim with the attributes known when the claim is reported."""
    return f"""
    SELECT c.claim_id, c.status, c.claim_type, c.coverage_code, ag.region,
           cu.risk_tier, cu.marital_status,
           v.make AS vehicle_make, cast(v.vehicle_value AS DOUBLE) AS vehicle_value,
           cast(v.year AS DOUBLE) AS vehicle_year,
           cast(p.annual_premium AS DOUBLE) AS annual_premium,
           cast(c.claim_amount AS DOUBLE) AS claim_amount
    FROM {catalog}.gold.fact_claim c
    JOIN {catalog}.gold.dim_policy p ON p.policy_key = c.policy_key
    JOIN {catalog}.gold.dim_vehicle v ON v.vehicle_id = p.vehicle_id
    JOIN {catalog}.gold.dim_agent ag ON ag.agent_id = c.agent_id
    JOIN {catalog}.gold.dim_customer cu ON cu.customer_id = c.customer_id AND cu.is_current
    """
