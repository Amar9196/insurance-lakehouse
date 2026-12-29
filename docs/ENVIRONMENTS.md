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
| Acceptance tests | yes, the only target they run against (`mode: development`, `[dev <user>]` names, paused schedules) | never |

## Create an environment
```bash
python scripts/apply_sql.py <env> <warehouse_id> setup/01_unity_catalog.sql setup/02_landing_external_volume.sql --landing-bucket <landing-bucket>
# without AWS use setup/02_landing_managed_volume.sql and drop --landing-bucket
data/generator/upload_to_volume.sh data/generated insurance_<env>
BUNDLE_VAR_alert_email=you@example.com databricks bundle deploy -t <env>
databricks bundle run batch_job -t <env>
python scripts/apply_sql.py <env> <warehouse_id> governance/01_pii_masking.sql monitoring/01_health_views.sql
databricks bundle run ml_job -t <env>
python scripts/apply_sql.py <env> <warehouse_id> governance/02_grants.sql
```
`scripts/apply_sql.py` rewrites the catalog name, the job suffix and the landing path for the chosen
environment (`--landing-bucket` or the `LANDING_BUCKET` variable fills in the bucket name; the first-time walkthrough is [docs/GETTING_STARTED.md](GETTING_STARTED.md)), and skips statements on objects that do not exist yet. Run the grants last: the analyst grants name the
`ops.v_*` views (created by `monitoring/01_health_views.sql`), `ml.claim_severity_metrics` and
`gold.claim_severity_predictions` (created by the ML job), and a grant on a missing object is skipped, not applied.
`apply_sql.py` waits for slow statements (it polls up to 10 minutes) and shows the CLI error text on failure.

## Promotion
1. Merge to `main`. CI validates the bundle (dev and prod) and runs the unit tests. The live acceptance suite is not part of CI; run it manually against dev if you want it as evidence.
2. Run the **Deploy (prod)** workflow. A reviewer approves it in the `prod` GitHub environment.
3. The workflow validates and deploys the bundle to prod. It does not run any pipeline.

## Set up once (outside the repository)
These settings live in GitHub and Databricks, so no code change enforces them. Check each one.

1. **GitHub `prod` environment** (Settings > Environments > prod):
   - Deployment branches: selected branches, `main` only. The workflow also stops itself when it is
     not run from `main`, but the branch policy is the control that holds.
   - Required reviewers: at least one person who is not the author of the change.
   - Environment secrets: put the prod `DATABRICKS_CLIENT_ID` and `DATABRICKS_CLIENT_SECRET` in the `prod`
     environment, and `ALERT_EMAIL`. An environment secret takes precedence over a repository secret of the
     same name, so the workflow needs no change. Keep the repository-level secrets pointing at the dev
     service principal only, so a branch workflow cannot reach prod.
   - Repository variable `DATABRICKS_DEPLOY_PROD=true` enables the job. The deploy job fails when
     `ALERT_EMAIL` is empty.
2. **Prod service principal**: needs `CREATE` on the prod catalog and access to the prod resources.
3. **`run_as` and `permissions`**: the `prod` target is `mode: production` with a `root_path` under
   `/Workspace/Users/<deploying user or service principal>/`, so only that principal can edit the
   deployed code (a `/Workspace/Shared` path would be writable by every workspace user). It
   does not set `run_as` or `permissions`, because they name workspace principals. Add a `run_as` service
   principal and a `permissions` list for the prod target in `databricks.yml` before the first prod deploy.
4. **Validate prod**: `databricks bundle validate -t prod` passes with no warnings against the dev
   workspace (validate only; nothing was deployed). CI runs it on every pull request once Databricks
   credentials exist. A prod deploy has not been run from this repository.
5. **Groups**: the prod catalog reuses the account-level groups `data_engineer` and `analyst` from dev.
   `data_engineer` therefore sees unmasked PII in prod. Separate prod groups need new groups in the account
   console and a per-environment group name in `apply_sql.render`; neither is done. Decide this before
   loading real data.
6. **Analyst check for the dashboard**: dashboard queries run with the viewer's credentials. After the
   grants run, open the dashboard once as a user in `analyst` (and share it with viewer credentials) and
   confirm that the Pipeline health and Claim severity model pages load. The quarantine tables are not granted.

## Test environment

The live acceptance suite (`tests/acceptance`, see `docs/TESTING.md`) runs against dev only, never prod. It deploys the dev bundle, so it uses the same `[dev <user>]` resources with paused schedules. A guard (`check_dev_catalog` in `tests/acceptance/conftest.py`) refuses any catalog whose name does not end in `_dev`; `ACCEPTANCE_ALLOW_NON_DEV=1` overrides it. Streaming and prod acceptance are out of scope and are future work.

The order of the SQL steps in "Create an environment" matters for one acceptance test: the dashboard dataset test for `ds_health` and `ds_jobruns` skips unless `monitoring/01_health_views.sql` has been applied.
