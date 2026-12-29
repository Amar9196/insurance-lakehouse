-- CI-only catalog for the manual Acceptance workflow (.github/workflows/acceptance.yml). Re-runnable.
-- Run with scripts/apply_sql.py dev <warehouse_id> setup/03_ci_catalog.sql (the dev rewrite is a no-op).
-- Why a separate catalog: Lakeflow lets one pipeline manage a table, and a developer's `[dev <user>]`
-- pipelines already own every table in insurance_dev, so the CI copy of the bundle cannot write there.
-- The name must end in `_dev` because the acceptance suite refuses other catalogs.
CREATE CATALOG IF NOT EXISTS insurance_ci_dev;
CREATE SCHEMA IF NOT EXISTS insurance_ci_dev.bronze;
CREATE SCHEMA IF NOT EXISTS insurance_ci_dev.silver;
CREATE SCHEMA IF NOT EXISTS insurance_ci_dev.gold;
CREATE SCHEMA IF NOT EXISTS insurance_ci_dev.ops;
CREATE SCHEMA IF NOT EXISTS insurance_ci_dev.ref;
CREATE SCHEMA IF NOT EXISTS insurance_ci_dev.ml;
-- Managed volume: stored in the metastore's default managed storage, not in the landing bucket.
-- The landing bucket has a 14-day S3 lifecycle rule (infra/terraform landing_expiration_days) that
-- would delete the generated CI data, so the CI landing data must not live there.
CREATE VOLUME IF NOT EXISTS insurance_ci_dev.bronze.landing_vol;
-- The CI service principal `github-ci` owns what the CI bundle deploys, so it needs full rights on
-- this catalog only. The grant is not in this file because it names the service principal's application
-- ID. Run it once in the SQL editor, see docs/CI_SETUP.md ("CI catalog setup and re-creation").
