-- Landing volume for raw batch files, stored in the metastore's default managed storage (path without AWS,
-- for example Databricks Free Edition). Run this or setup/02_landing_external_volume.sql, not both.
-- Run with: python scripts/apply_sql.py dev <warehouse_id> setup/02_landing_managed_volume.sql
CREATE VOLUME IF NOT EXISTS insurance_dev.bronze.landing_vol;
