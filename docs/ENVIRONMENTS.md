# Environments

One codebase, two bundle targets. Nothing in the pipeline code names an environment.

| | dev | prod |
|---|---|---|
| Bundle target | `-t dev` | `-t prod` |
| Catalog | `insurance_dev` | `insurance_prod` |
| Resource names | `[dev <user>] insurance-...-dev` | `insurance-...-prod` |
| Landing path | `s3://<landing-bucket>/landing` | `s3://<landing-bucket>/landing_prod` |
| Deployed by | developer CLI, optionally CI | CI workflow with manual approval |
| Schedules | paused | paused (enable when needed) |

## Create an environment
```bash
python scripts/apply_sql.py <env> <warehouse_id> setup/01_unity_catalog.sql
data/generator/upload_to_volume.sh data/generated insurance_<env>
BUNDLE_VAR_alert_email=you@example.com databricks bundle deploy -t <env>
databricks bundle run batch_job -t <env>
python scripts/apply_sql.py <env> <warehouse_id> governance/01_pii_masking.sql governance/02_grants.sql monitoring/01_health_views.sql
```
`scripts/apply_sql.py` rewrites the catalog name, the job suffix and the landing path for the chosen
environment, and skips statements on objects that do not exist yet.

## Promotion
1. Merge to `main`. CI validates the bundle and runs the tests.
2. Run the **Deploy (prod)** workflow. A reviewer approves it in the `prod` GitHub environment.
3. The workflow validates and deploys the bundle to prod. It does not run any pipeline.

Set up once: a GitHub environment `prod` with required reviewers, the repository variable
`DATABRICKS_DEPLOY_PROD=true`, and the secret `ALERT_EMAIL`. The CI service principal also needs
`CREATE` on the prod catalog and access to the prod resources.
