-- Run once per environment. Replace the catalog name if your workspace uses a different one
-- (Databricks Free Edition provides a default catalog named `workspace`).
CREATE CATALOG IF NOT EXISTS insurance_dev;

CREATE SCHEMA IF NOT EXISTS insurance_dev.bronze;
CREATE SCHEMA IF NOT EXISTS insurance_dev.silver;
CREATE SCHEMA IF NOT EXISTS insurance_dev.gold;
CREATE SCHEMA IF NOT EXISTS insurance_dev.ops;
CREATE SCHEMA IF NOT EXISTS insurance_dev.ref;

-- Landing volume for raw batch files.
-- Managed volume for development. Switch to an external volume on the S3 landing
-- bucket (CREATE EXTERNAL VOLUME ... LOCATION 's3://...') once the AWS integration is in place.
CREATE VOLUME IF NOT EXISTS insurance_dev.bronze.landing_vol;
