-- Landing volume for raw batch files, backed by the S3 landing bucket (path with AWS).
-- Prerequisite: an external location covering s3://<landing-bucket> (see docs/AWS_SETUP.md).
-- Run with: python scripts/apply_sql.py dev <warehouse_id> setup/02_landing_external_volume.sql --landing-bucket <landing-bucket>
-- <landing-bucket> is the Terraform output landing_bucket, that is <name_prefix>-ins-lake-landing.
-- For a workspace without AWS run setup/02_landing_managed_volume.sql instead, not both.
CREATE EXTERNAL VOLUME IF NOT EXISTS insurance_dev.bronze.landing_vol
  LOCATION 's3://<landing-bucket>/landing';
