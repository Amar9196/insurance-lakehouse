# Project Gallery

Screenshots from the running Databricks workspace and AWS account. Unless a caption says otherwise they come from an earlier recorded run. Personal identifiers (email,
AWS account ID, external ID, workspace ID) are masked.

The images were captured at different points in the project. Figures in a caption describe what
that image shows, not the output of the current code.

## 1. Dashboard

![Overview KPIs](images/dashboard_overview_kpis.png)
**Overview page.** Earned premium $911K, incurred loss $579K, loss ratio 63.5% and 126 claims.
Monthly loss ratio against a 65% target line, and loss ratio by region.

![Overview quality](images/dashboard_overview_quality.png)
**Overview page, lower half.** Loss ratio by coverage, average claim amount by claim type, claims
per 100 policy-months by region, and the Gold data quality check table. The image shows 8 checks,
7 passing and one warning (`fact_claim_policy_resolved`, 1 of 162 claims), a claim whose policy was
quarantined in Silver. The pipeline now writes 20 checks, and claims with an unresolved policy are
kept in the marts as `UNKNOWN`.

![Streaming KPIs](images/dashboard_streaming_kpis.png)
**Streaming page.** 1.57K claims opened, $8.25M claimed, 225 fraud alerts and 30 quarantined events.
Claims opened and paid per 5-minute window, and fraud alerts by rule.

![Streaming alerts](images/dashboard_streaming_alerts.png)
**Streaming page, lower half.** The fraud alert table (repeated first notice of loss within 24 hours)
and quarantined events by the quality rule they failed.

![Pipeline health KPIs](images/dashboard_pipeline_health_kpis.png)
**Pipeline health page.** 34 pipeline updates, 1 failed, a 97.1% success rate and an 86.75 s average
update duration. The failed update belongs to `insurance-stream-dev` (3 succeeded, 1 failed of 4);
the other three pipelines show 10 successful updates each. Data comes from the Databricks system tables.

![Pipeline health job runs](images/dashboard_pipeline_health_jobs.png)
**Pipeline health page, job runs.** Ten job runs on 29 December, all `SUCCEEDED`. The
`insurance-batch-daily-dev` runs took 204 to 205 s and the `insurance-ml-severity-dev` runs 75 to 92 s.
The run ID column is masked.

![Claim severity model KPIs](images/dashboard_claim_severity_model.png)
**Claim severity model page.** Cross-validated MAE of $2.23k for the model against $2.58k for the
baseline, 13.52% lower, trained on 159 claims. The charts compare average actual and predicted
claim amount by claim type and show the error by type on the training claims.

![Claim severity predictions](images/dashboard_claim_severity_predictions.png)
**Claim severity model page, predictions table.** Claims with actual and predicted amount, scored on
the training claims, so the cross-validated figures above are the accuracy measure. Seven pages of rows.

## 2. Orchestration

![Jobs and pipelines](images/jobs_pipelines_list.png)
**Jobs and Pipelines.** Four ETL pipelines (Bronze, Silver, Gold, streaming) and two jobs. Both
schedules are paused. The red run on the streaming pipeline is its first run, which failed on a
Kinesis column name and was fixed.

![Batch job runs](images/job_batch_runs.png)
**Batch job run history.** Four tasks (`bronze`, `silver`, `gold`, `dq_gate`) per run. Schedule is
06:00 UTC and paused.

![Batch job graph](images/job_batch_run_graph.png)
**Batch job run graph.** Bronze 31 s, Silver 31 s, Gold 41 s, quality gate 8 s, total 1 min 54 s.
The run read 59,531 rows across 38 queries. Three pipeline tasks and one SQL task.

![Batch job timeline](images/job_batch_run_timeline.png)
**Batch job timeline.** Sequential execution: each task starts when its upstream task finishes.

![Batch job tasks](images/job_batch_run_tasks.png)
**Batch job task list.** Task types, resources and dependencies. The gate is a SQL file that fails the
run when an ERROR-level check fails.

![Prod jobs and pipelines](images/jobs_pipelines_prod.png)
**Jobs and Pipelines in prod.** The `insurance-batch-prod`, `insurance-gold-prod` and
`insurance-silver-prod` pipelines show a successful run, and the `insurance-stream-prod` job has a paused
schedule. Prod is deployed from `main` only, after approval. The "Run as" column is masked.

## 3. Pipelines

![Bronze run history](images/pipeline_batch_run_history.png)
**Bronze pipeline runs.** Five successful runs between Dec 25 and Dec 28, from 26 seconds
(incremental) to 5 minutes (full refresh of 90 days of data).

![Bronze graph](images/pipeline_bronze_graph.png)
**Bronze graph.** Seven Auto Loader sources reading CSV files from the S3-backed landing volume,
each feeding a streaming table.

![Bronze overview](images/pipeline_bronze_overview.png)
**Bronze pipeline page.** Seven tables, 3 to 5 seconds each, deployed by the `insurance-lakehouse`
Asset Bundle to the dev target.

![Silver graph](images/pipeline_silver_graph.png)
**Silver graph.** Every Bronze table produces a validated Silver table and a quarantine table.

![Silver overview](images/pipeline_silver_overview.png)
**Silver pipeline page.** 14 tables: seven Silver and seven quarantine.

![Gold graph](images/pipeline_gold_graph.png)
**Gold graph.** SCD Type 2 dimensions built with AUTO CDC from Silver change records, the claim and
premium facts, three KPI marts and the quality check table.

![Gold overview](images/pipeline_gold_overview.png)
**Gold pipeline page.** 19 tables and views in one declarative pipeline.

![Streaming graph](images/pipeline_stream_graph.png)
**Streaming graph.** Two Kinesis streams feed Bronze tables, then Silver events and quarantine, then
the event fact, the 5-minute KPI table and the fraud alert view. The fraud alerts join to the batch
`dim_policy` and `fact_claim` and recompute on each run.

![Streaming overview](images/pipeline_stream_overview.png)
**Streaming pipeline page.** Nine tables with output record counts (for example 464 raw claim
events, 444 after validation and deduplication, 225 fraud alerts).

## 4. Unity Catalog

![Catalog tree](images/catalog_tree.png)
**Catalog.** The `insurance_dev` catalog with the bronze, silver, gold, ops and ref schemas.

![Bronze tables](images/catalog_bronze_tables.png)
**Bronze tables.** Seven batch tables and two streaming tables.

![Bronze flows](images/catalog_bronze_flows.png)
**Bronze flows.** The ingestion flows behind each Bronze table.

![Landing volume](images/catalog_bronze_volume.png)
**Landing volume.** `landing_vol`, an external volume on the S3 landing bucket.

![Silver tables](images/catalog_silver_tables.png)
**Silver tables.** Validated and deduplicated entities, including the two event tables.

![Silver flows](images/catalog_silver_flows.png)
**Silver flows.** One flow per Silver table.

![Gold tables](images/catalog_gold_tables.png)
**Gold tables.** 19 objects: dimensions, SCD Type 2 history tables, facts, marts, and the masked
customer view.

![Gold flows](images/catalog_gold_flows.png)
**Gold flows.** The AUTO CDC flows for the dimensions and claim state, and the streaming flows for
the event fact and the 5-minute KPIs.

![Fact claim](images/catalog_fact_claim_overview.png)
**`gold.fact_claim`.** Columns, description and the tabs for permissions, lineage and quality.

![Fact claim lineage](images/catalog_fact_claim_lineage.png)
**`gold.fact_claim` lineage.** Upstream: `claim_state`, `dim_policy`, `fact_claim_payment`.
Downstream: the three KPI marts and the quality check table.

![Fact claim lineage graph](images/catalog_fact_claim_lineage_graph.png)
**`gold.fact_claim` lineage graph.** Column-level view. Upstream: `claim_state`, `dim_policy` and
`fact_claim_payment`. Downstream: `mart_loss_ratio`, `mart_claim_severity`, `mart_claim_frequency`
and the `ops.dq_gold_checks` table.

![DQ checks lineage](images/catalog_dq_gold_checks_lineage.png)
**`ops.dq_gold_checks` lineage and the `ops` schema.** The quality table is fed by Gold dimensions and
facts and Silver tables, and it is read by the batch job and the dashboard. The tree shows the
quarantine tables and the checkpoints volume.
![dim_customer SCD2 sample](images/catalog_dim_customer_scd2.png)
**`gold.dim_customer` sample data.** `zip`, `risk_tier`, `updated_at`, `valid_from`, `valid_to` and
`is_current`. Closed rows carry a `valid_to` date and `is_current = false`; the open row for each
customer has `valid_to = null` and `is_current = true`, the SCD Type 2 history built by AUTO CDC.

![Prod catalog schemas](images/catalog_prod_schemas.png)
**Catalog tree with `insurance_prod`.** The prod catalog next to `insurance_dev`, with the bronze,
default, gold, information_schema, ops, ref and silver schemas.

![DQ checks query](images/sql_dq_gold_checks_20_rows.png)
**`ops.dq_gold_checks` query result.** All 20 Gold checks: 19 `PASS` at `ERROR` severity and one `FAIL`
at `WARN` severity, `fact_claim_policy_resolved` (1 of 162 claims). Claims with an unresolved policy stay
in the marts as `UNKNOWN`. Checked at 2026-12-29 10:33 UTC.

## 5. Cloud integration

![External locations](images/uc_external_locations.png)
**External locations.** `ins_lake_landing` and `ins_lake_uc`, each backed by an S3 bucket.

![Credentials](images/uc_credentials.png)
**Credentials.** Two storage credentials (IAM roles created by the Databricks automated setup) and
the `kinesis_reader` service credential.

![S3 buckets](images/aws_s3_buckets.png)
**AWS S3.** The two project buckets created with Terraform. Other buckets in the account are masked.

## 6. Source control

![GitHub repository](images/github_repo.png)
**GitHub repository.** Main branch with 44 commits, the CI workflows, and a successful `dev`
deployment check. The work was merged through pull requests from feature branches.

## 7. Machine learning
![MLflow experiments](images/mlflow_experiments_list.png)
**MLflow experiments.** One experiment, `insurance-lakehouse-claim-severity`, last modified
2026-12-29 16:04:30 IST. The creator column is masked.

![MLflow runs](images/mlflow_experiment_runs.png)
**MLflow experiment runs.** Seven `gradient_boosting` runs of 5.7 to 6.3 s, each linked to a model
version in `insurance_dev.ml.claim_severity`.

![Champion alias](images/uc_model_champion_alias.png)
**Unity Catalog model.** `insurance_dev.ml.claim_severity` has seven versions. Version 7 holds the
`champion` alias. A new version is promoted only when it beats the current champion. The registering
user in the activity log is masked.

![Claim severity predictions table](images/table_claim_severity_predictions.png)
**`gold.claim_severity_predictions`.** Ten rows from the SQL editor with actual amount, predicted amount,
model version 7 and absolute error, for example `CLM00000079`: 5584.45 actual, 5861.48 predicted.

## 8. Testing

Screenshots below come from the 29 December runs. Terminal and GitHub captures have emails, local paths, account IDs and avatars masked. The text that follows the screenshots lists the shots still missing.

![Unit test run](images/pytest_cov_start.png)
**Unit and static tier, start.** `pytest --cov` collected 346 items, deselected the 54 acceptance tests and
selected 292. Test files run from `tests/infra/test_terraform.py` to `tests/test_workflows.py`. Masked lines hide the
working directory.

![Coverage summary](images/pytest_coverage_summary.png)
**Coverage summary.** 292 passed, 54 deselected, 1 warning in 26.02 s. Coverage is 99% over 701
statements, 1 missed line and 2 partial branches (`generator/batch.py` and `events/generator.py`).

![Terraform plan](images/terraform_plan_no_changes.png)
**Terraform plan.** `terraform plan` against the project buckets reports no changes: the infrastructure
matches the configuration. The caller identity, account ID and budget lines are masked.

![CI runs](images/github_actions_ci_runs.png)
**GitHub Actions, CI workflow.** 59 runs of `ci.yml`, all green in the visible rows, for pull requests
and pushes to `main`. The profile avatar is masked.

![CI run detail](images/github_actions_ci_run_detail.png)
**GitHub Actions, CI run #59.** Push to `main` (merge of pull request #28), success in 1 min 28 s: `python`
1 min 21 s, `terraform` 15 s, `bundle` 10 s.

![Acceptance runs](images/github_actions_acceptance_runs.png)
**GitHub Actions, Acceptance workflow.** Two manual runs on `main`, both green: #2 (10 min 1 s) and #1 (1 min 49 s).
The profile avatar is masked.

![Acceptance run detail](images/github_actions_acceptance_run_detail.png)
**GitHub Actions, Acceptance run #2.** Manually triggered at commit `9ce91a6` on `main`, success in 10 min 1 s, one
job `acceptance` (9 min 37 s). The avatars are masked.

![Acceptance run log](images/github_actions_acceptance_run_log.png)
**Acceptance run #2, pytest log.** 54 items collected, one WARN line for `fact_claim_policy_resolved` (1 rows),
3 skips (streaming dashboard datasets, stream pipeline out of scope), 51 passed, 3 skipped in 522.21 s (8 min 42 s).

**Design (not a recorded result).** Three tiers: unit tests (pure Python and local Spark, no credentials), static infrastructure and configuration checks (Terraform `fmt` and `validate`, `bundle validate` for dev and prod), and a live acceptance suite on the `dev` workspace. The acceptance suite is manual only. It runs one `batch_job` and one `ml_job`, then checks job state, 12 Gold tables, the 20 Gold quality checks, ML metrics and predictions, and 11 dashboard queries. Streaming and prod are out of scope. Flowcharts are in [DESIGN.md](DESIGN.md) sections 7, 10 and 11, and commands are in [TESTING.md](TESTING.md).

**Results.** Newest acceptance run: GitHub Actions Acceptance #2 (commit 9ce91a6): 51 passed, 0 failed, 3 skipped (streaming dashboard datasets, out of scope) in 522.21 s (8 min 42 s). Final-review run against dev (commit 07d3987, report of the other session): 54 passed, 0 failed, 0 skipped in 7 min 03 s. Earlier run 2 (29 December 11:56 IST, no commit tied): 53 passed, 0 failed, 0 skipped in 408.35 s (6 min 48 s). Newest `ops.dq_gold_checks` read (29 Dec 16:03 IST, dev): 20 checks, 19 pass, 1 WARN fail (`fact_claim_policy_resolved`, 1 of 162 rows); the acceptance test requires all 20 check names. Acceptance cost per run: not measured. Unit result: 292 passed, 0 skipped, 54 acceptance tests deselected, coverage 99% over 701 statements (final-review run, commit cbe0878). Earlier baseline: 276 passed, 53 deselected, 691 statements (f1f65a5).

Screenshots still to capture:
1. GitHub Actions `Deploy (prod)` run or workflow page showing the `require-main` job and the `prod` environment approval (optional).
2. Dashboard overview page with the quality table showing all 20 checks. This replaces `dashboard_overview_quality.png`, which shows the older 8-row table and appears in section 1 of this gallery. The 20-row check table is shown in section 4.
3. Batch job run with the `dq_gate` task for the run that the acceptance suite started.
