-- Access model. Requires account-level groups `data_engineer` and `analyst`
-- (create them in the account console and assign them to the workspace). Re-runnable.

-- Data engineers: full access to all layers.
GRANT USE CATALOG ON CATALOG insurance_dev TO `data_engineer`;
GRANT ALL PRIVILEGES ON SCHEMA insurance_dev.bronze TO `data_engineer`;
GRANT ALL PRIVILEGES ON SCHEMA insurance_dev.silver TO `data_engineer`;
GRANT ALL PRIVILEGES ON SCHEMA insurance_dev.gold TO `data_engineer`;
GRANT ALL PRIVILEGES ON SCHEMA insurance_dev.ops TO `data_engineer`;
GRANT ALL PRIVILEGES ON SCHEMA insurance_dev.ref TO `data_engineer`;
GRANT ALL PRIVILEGES ON SCHEMA insurance_dev.ml TO `data_engineer`;

-- Analysts: read Gold, the dashboard's ops and ml tables, and customers only through the masked view.
GRANT USE CATALOG ON CATALOG insurance_dev TO `analyst`;
GRANT USE SCHEMA ON SCHEMA insurance_dev.gold TO `analyst`;
GRANT USE SCHEMA ON SCHEMA insurance_dev.ref TO `analyst`;
GRANT USE SCHEMA ON SCHEMA insurance_dev.ops TO `analyst`;
GRANT USE SCHEMA ON SCHEMA insurance_dev.ml TO `analyst`;
GRANT EXECUTE ON FUNCTION insurance_dev.ref.can_see_pii TO `analyst`;

GRANT SELECT ON TABLE insurance_dev.gold.dim_customer_masked TO `analyst`;
GRANT SELECT ON TABLE insurance_dev.gold.dim_policy TO `analyst`;
GRANT SELECT ON TABLE insurance_dev.gold.dim_vehicle TO `analyst`;
GRANT SELECT ON TABLE insurance_dev.gold.dim_agent TO `analyst`;
GRANT SELECT ON TABLE insurance_dev.gold.dim_coverage TO `analyst`;
GRANT SELECT ON TABLE insurance_dev.gold.dim_date TO `analyst`;
GRANT SELECT ON TABLE insurance_dev.gold.fact_claim TO `analyst`;
GRANT SELECT ON TABLE insurance_dev.gold.fact_claim_payment TO `analyst`;
GRANT SELECT ON TABLE insurance_dev.gold.fact_claim_event TO `analyst`;
GRANT SELECT ON TABLE insurance_dev.gold.fact_policy_premium TO `analyst`;
GRANT SELECT ON TABLE insurance_dev.gold.mart_loss_ratio TO `analyst`;
GRANT SELECT ON TABLE insurance_dev.gold.mart_claim_frequency TO `analyst`;
GRANT SELECT ON TABLE insurance_dev.gold.mart_claim_severity TO `analyst`;
GRANT SELECT ON TABLE insurance_dev.gold.mart_realtime_claims_5min TO `analyst`;
GRANT SELECT ON TABLE insurance_dev.gold.fraud_alerts TO `analyst`;
GRANT SELECT ON TABLE insurance_dev.gold.claim_severity_predictions TO `analyst`;
GRANT SELECT ON TABLE insurance_dev.ops.dq_gold_checks TO `analyst`;
GRANT SELECT ON TABLE insurance_dev.ops.v_pipeline_updates TO `analyst`;
GRANT SELECT ON TABLE insurance_dev.ops.v_job_runs TO `analyst`;
GRANT SELECT ON TABLE insurance_dev.ops.v_pipeline_health_daily TO `analyst`;
GRANT SELECT ON TABLE insurance_dev.ml.claim_severity_metrics TO `analyst`;
-- Not granted to analysts: gold.dim_customer (raw PII), bronze, silver, the quarantine tables.
-- Run after monitoring/01_health_views.sql and the ML job: apply_sql.py skips missing objects.
