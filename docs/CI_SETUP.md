# CI for Databricks

The `bundle` job in `ci.yml` validates the Databricks bundle (dev and prod targets) on every pull request. The `deploy`
workflow deploys the bundle to the dev target after a merge to `main`. The manual `acceptance` workflow runs the live
acceptance tests against dev, and the manual `deploy-prod` workflow deploys prod (see below). All of them skip until the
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

## Acceptance workflow

`acceptance.yml` is `workflow_dispatch` only: it never runs on a push or pull request. It deploys the dev bundle, runs `batch_job` and `ml_job` and asserts on the results, so it spends Databricks credits (per-run cost: not measured). Details are in `docs/TESTING.md`.

- It runs in the GitHub environment `dev` (Settings > Environments). Create the environment before the first run.
- It runs only when `DATABRICKS_HOST` is set and `DATABRICKS_ACCEPTANCE` is `true`. Leave the second variable unset to keep the workflow disabled.
- It sets `ACCEPTANCE_REQUIRE_CREDENTIALS=1`, so a failed login fails the job instead of skipping every test, and `ACCEPTANCE_ALLOWED_HOST` from `vars.DATABRICKS_HOST`, so the suite stops if the SDK points at another workspace.
- The job has a 150-minute timeout and the concurrency group `acceptance-dev`, so two runs never overlap.
- `workflow_dispatch` can run from any branch with the `dev` environment's secrets. Configure required reviewers or a branch policy on the `dev` environment (recommendation in `docs/TESTING.md`).
- The service principal needs more than validation does: permission to deploy the dev bundle, to run the jobs, and `CAN_USE` on the SQL warehouse. Whether `github-ci` has all of these is to be confirmed; this repository does not record it.
- Prod and streaming are outside acceptance scope; the suite refuses a catalog whose name does not end in `_dev`.
