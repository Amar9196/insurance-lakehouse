# CI for Databricks

The `bundle` job in `ci.yml` validates the Databricks bundle on every pull request. The `deploy`
workflow deploys the bundle to the dev target after a merge to `main`. Both skip until the
repository has Databricks credentials.

## One-time setup
1. A workspace service principal `github-ci` with `CAN_USE` on the SQL warehouse and `USE CATALOG`
   and `USE SCHEMA` on `insurance_dev`.
2. An OAuth secret for it (shown once):
   ```bash
   databricks service-principal-secrets-proxy create <service-principal-id>
   ```
3. GitHub repository settings, **Settings > Secrets and variables > Actions**:
   | Type | Name | Value |
   |---|---|---|
   | Variable | `DATABRICKS_HOST` | workspace URL, for example `https://dbc-xxxx.cloud.databricks.com` |
   | Secret | `DATABRICKS_CLIENT_ID` | the service principal application ID |
   | Secret | `DATABRICKS_CLIENT_SECRET` | the OAuth secret |
   | Variable (optional) | `DATABRICKS_DEPLOY` | `true` to enable deploy on merge to `main` |
   | Variable (optional) | `DATABRICKS_ACCEPTANCE` | `true` to allow the manual `Acceptance` workflow (runs jobs, costs credits; see `docs/TESTING.md`) |

## Prod deployment
`deploy-prod.yml` runs in the GitHub environment `prod`. Create it under Settings > Environments with
deployment branches limited to `main`, required reviewers, and the environment secrets
`DATABRICKS_CLIENT_ID`, `DATABRICKS_CLIENT_SECRET` (a prod service principal) and `ALERT_EMAIL`.
Environment secrets override repository secrets of the same name, so the dev service principal above stays
at repository level and cannot deploy to prod. Enable the job with the variable `DATABRICKS_DEPLOY_PROD=true`.
Other prod settings are in `docs/ENVIRONMENTS.md`. The workflows pin `databricks/setup-cli` to a release commit.

## Notes
- Validation needs only read access. Deployment creates its own copy of the pipelines, jobs and
  dashboard under the service principal, named `[dev github-ci] ...`. Leave `DATABRICKS_DEPLOY`
  unset to run validation only.
- Deployment does not run any pipeline, so it costs nothing by itself.
- Remove the variable and secrets when the workspace is deleted. The jobs then skip again.
