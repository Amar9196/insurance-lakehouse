-- Run once per environment. Replace the catalog name if your workspace uses a different one.
-- Creates the catalog and its schemas only. The landing volume is created by the next step:
-- run exactly one of setup/02_landing_external_volume.sql (AWS) or setup/02_landing_managed_volume.sql (no AWS).
CREATE CATALOG IF NOT EXISTS insurance_dev;
CREATE SCHEMA IF NOT EXISTS insurance_dev.bronze;
CREATE SCHEMA IF NOT EXISTS insurance_dev.silver;
CREATE SCHEMA IF NOT EXISTS insurance_dev.gold;
CREATE SCHEMA IF NOT EXISTS insurance_dev.ops;
CREATE SCHEMA IF NOT EXISTS insurance_dev.ref;
CREATE SCHEMA IF NOT EXISTS insurance_dev.ml;
