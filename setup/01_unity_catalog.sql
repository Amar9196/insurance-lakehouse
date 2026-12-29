-- Run once per environment. Replace the catalog name if your workspace uses a different one
-- (Databricks Free Edition provides a default catalog named `workspace`).
CREATE CATALOG IF NOT EXISTS insurance_dev;

CREATE SCHEMA IF NOT EXISTS insurance_dev.bronze;
CREATE SCHEMA IF NOT EXISTS insurance_dev.silver;
CREATE SCHEMA IF NOT EXISTS insurance_dev.gold;
CREATE SCHEMA IF NOT EXISTS insurance_dev.ops;
CREATE SCHEMA IF NOT EXISTS insurance_dev.ref;
CREATE SCHEMA IF NOT EXISTS insurance_dev.ml;

-- Landing volume for raw batch files, backed by the S3 landing bucket.
-- Prerequisite: an external location covering s3://<landing-bucket> (see docs/AWS_SETUP.md).
-- For a workspace without AWS, replace with: CREATE VOLUME IF NOT EXISTS insurance_dev.bronze.landing_vol;
CREATE EXTERNAL VOLUME IF NOT EXISTS insurance_dev.bronze.landing_vol
  LOCATION 's3://databricks-project-ins-lake-landing/landing';
