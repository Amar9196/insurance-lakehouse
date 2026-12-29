# Insurance Lakehouse Platform

A personal auto insurance lakehouse on **Databricks and AWS**, with a batch pipeline and a streaming
pipeline that share one governed data model.

![CI](https://github.com/Amar9196/insurance-lakehouse/actions/workflows/ci.yml/badge.svg)

| | |
|---|---|
| **Platform** | Databricks (serverless, Unity Catalog, Lakeflow Declarative Pipelines, Lakeflow Jobs, AI/BI) |
| **AWS** | S3, Kinesis Data Streams, IAM, AWS Budgets |
| **Languages** | Python (PySpark), SQL |
| **Infrastructure as code** | Terraform (AWS), Databricks Asset Bundles |
| **CI/CD** | GitHub Actions |

## Architecture

```mermaid
flowchart LR
    subgraph SRC["Sources"]
        A1["Synthetic batch files<br/>(Faker generator)"]
        A2["Event producer<br/>claims + telematics"]
    end
    subgraph AWS["AWS (us-east-1)"]
        B1[("S3 landing")]
        B2["Kinesis Data Streams"]
    end
    subgraph DBX["Databricks + Unity Catalog"]
        C1["Auto Loader"]
        C2["Structured Streaming"]
        C3[("Bronze")]
        C4[("Silver<br/>+ quarantine")]
        C5[("Gold<br/>SCD2 dims, facts, marts, fraud alerts")]
        C6["AI/BI dashboard"]
    end
    A1 --> B1 --> C1 --> C3
    A2 --> B2 --> C2 --> C3
    C3 --> C4 --> C5 --> C6
```

More diagrams (batch flow, streaming flow, data model, CI/CD): [docs/DESIGN.md](docs/DESIGN.md).

## What it does

**Batch pipeline**
- Auto Loader ingests daily CSV files from an S3-backed Unity Catalog volume into Bronze, keeping every column as a string. New source columns arrive as new Bronze columns; Silver ignores them because it selects fixed columns.
- Silver types the columns, applies quality rules, deduplicates the rows that pass, and sends failing rows to quarantine tables with the names of the rules they failed.
- Gold holds SCD Type 2 customer and policy dimensions (AUTO CDC), claim and premium facts, and KPI marts for loss ratio, claim frequency and claim severity.
- A Lakeflow Job runs Bronze, Silver, Gold and a data quality gate. The gate stops the run if any ERROR-level check fails or the checks table is empty.

**Streaming pipeline**
- Claim lifecycle and telematics events flow through Kinesis into Bronze, then Silver (schema enforcement, validation, then a 10-minute watermark and deduplication by `event_id`; malformed events and events more than 5 minutes in the future go to quarantine).
- Gold has an append-only claim event fact, 5-minute window KPIs, and fraud alerts: repeated first notice of loss within 24 hours, claims far above the coverage average (the only rule that uses batch history), and telematics anomalies.

**Testing**

- Three tiers: unit tests that need no credentials (pure Python and local Spark), static infrastructure and configuration checks (Terraform `fmt` and `validate`, bundle validation), and a live acceptance suite that runs the batch and ML jobs on the `dev` workspace. The acceptance suite is manual and opt-in, and it covers neither streaming nor prod. See [Testing](#testing) and [docs/TESTING.md](docs/TESTING.md).
- The Gold quality gate has 20 checks. Only one has WARN severity; a failing ERROR check stops the batch job.

**Governance**
- Unity Catalog with `data_engineer` and `analyst` groups. Analysts read the Gold tables the dashboard uses (plus the `ops` and `ml` tables it needs), and read customers through a masked view that hides names, address, email, date of birth and zip. See [docs/GOVERNANCE.md](docs/GOVERNANCE.md).

## Results on the sample run

The table below is an earlier recorded run, taken before the quality gate grew to its current 20 checks. It is not the result of the current design. The dashboard screenshot `dashboard_overview_quality.png` was captured in that run and shows the older 8-row quality table.

Batch: 90 days, about 10,800 customer records, 10,500 policy records and 317 claims.

The Gold pipeline writes 20 checks to `ops.dq_gold_checks` on every run. The job stops if an ERROR check fails.

| Checks | Count | Severity | Result on the sample run |
|---|---|---|---|
| SCD2 continuity (`dim_customer`, `dim_policy`) | 2 | ERROR | Pass |
| One current version per customer and policy | 2 | ERROR | Pass |
| Fact and dimension counts match Silver (`dim_customer_matches_silver`, `fact_claim_matches_silver`) | 2 | ERROR | Pass |
| Payments link to a claim (`fact_claim_payment_has_claim`) | 1 | ERROR | Pass |
| Key Gold tables are not empty (`*_not_empty`) | 5 | ERROR | Pass |
| No entity has more than half of its validated rows in quarantine (`*_quarantine_share`) | 7 | ERROR | Pass |
| Claim linked to a policy version (`fact_claim_policy_resolved`) | 1 | WARN | Fails when a claim's policy did not resolve; the job continues |

Claims whose policy did not resolve (for example because the policy row was quarantined) stay in the
marts under region and coverage `UNKNOWN`. In the first recorded run the WARN check reported 1 of 162
claims. Loss ratio for Jan to Mar in that run: 0.64, 0.68, 0.59. These figures come from that run, not
from the current code.

Streaming, an earlier run (first recorded in the README commit 4dee55a on 2026-12-28; the run's own commit and date were not recorded): about 12,000 events in a 10 minute run. Silver removed duplicates and quarantined malformed events. Gold produced 179 fraud alerts across three rules. The paper (Table XVI, Figs. 28 and 30) reports a different run with 12,344 events and 225 fraud alerts, and the gallery screenshots show the same 225 alerts. The two runs are separate and both sets of figures are kept.

### Test results

These are not results of the earlier recorded batch run. Each figure names the run it belongs to. The newest acceptance run is the GitHub Actions run at 9ce91a6; the final-review run and the older run 2 figures are kept beside it, not overwritten.

| Tier | Result |
|---|---|
| Unit and static (default `pytest`) | Last local run: 292 passed, 0 skipped, 54 acceptance tests deselected; coverage 99% over 701 statements (final-review run, commit cbe0878, from the other session's report; earlier baseline 276 passed, 53 deselected, 691 statements) |
| Acceptance tests collected, passed, failed, skipped | Final-review run against dev (commit 07d3987, report of the other session): 54 passed, 0 failed, 0 skipped in 7 min 03 s. Earlier acceptance run 2 (recorded 29 December 11:56 IST, before that commit, not tied to a commit): 53 passed, 0 failed, 0 skipped in 408.35 s (6 min 48 s) |
| Acceptance, newest run (GitHub Actions Acceptance #2, commit 9ce91a6) | 54 collected: 51 passed, 0 failed, 3 skipped (streaming dashboard datasets, stream pipeline out of scope) in 522.21 s (8 min 42 s); the run took 10m 1s in total. Screenshots: [docs/PROJECT_GALLERY.md](docs/PROJECT_GALLERY.md) |
| Acceptance duration | 7 min 03 s (final-review run, 07d3987). Run 2: 408.35 s (6 min 48 s) |
| Quality checks in run 2 | The acceptance test that requires all 20 check names passed. The log prints one WARN-severity check failing: `fact_claim_policy_resolved` (1 row). Newest `ops.dq_gold_checks` read (29 Dec 16:03 IST, dev): 20 checks, 19 PASS (ERROR severity), 1 FAIL (WARN) `fact_claim_policy_resolved`, 1 of 162 rows. That table state belongs to a later batch run whose acceptance result is not recorded, not to run 2 |
| Acceptance cost per run | Not measured |

## Screenshots

| | |
|---|---|
| ![Dashboard overview](docs/images/dashboard_overview_kpis.png) | ![Streaming dashboard](docs/images/dashboard_streaming_kpis.png) |
| ![Gold pipeline](docs/images/pipeline_gold_graph.png) | ![Streaming pipeline](docs/images/pipeline_stream_graph.png) |
| ![Batch job](docs/images/job_batch_run_graph.png) | ![Lineage](docs/images/catalog_fact_claim_lineage_graph.png) |

More screenshots with explanations: [docs/PROJECT_GALLERY.md](docs/PROJECT_GALLERY.md).

## Repository layout

```
├── batch/pipelines/        Bronze, Silver, Gold pipeline sources
├── batch/jobs/             Data quality gate
├── streaming/pipelines/    Streaming Bronze, Silver, Gold
├── streaming/producer/     Kinesis event producer
├── src/insurance_lakehouse/ Shared Python package (config, data and event generators)
├── data/generator/         Batch data generator and upload script
├── dashboards/             AI/BI dashboard definition and generator
├── governance/             PII masking and grants
├── ml/claim_severity/      Claim severity training, scoring and promotion logic
├── monitoring/             Health views over Databricks system tables
├── scripts/                apply_sql.py: apply SQL files to an environment
├── infra/terraform/        AWS infrastructure
├── resources/              Databricks Asset Bundle resources
├── setup/                  Unity Catalog setup SQL
├── tests/                  Unit tests, and tests/acceptance for a live workspace
├── docs/                   Design, AWS setup, governance, testing, environments
└── .github/workflows/      CI, deploy (dev), deploy-prod, acceptance
```

## Run it

**Step-by-step guide with the expected result of every command: [docs/GETTING_STARTED.md](docs/GETTING_STARTED.md).**

Requirements: Python 3.10+, the Databricks CLI, and a Databricks workspace with Unity Catalog, serverless compute and a SQL warehouse. Java 17 is needed only for the Spark unit tests. Terraform and the AWS CLI are needed only on the AWS path; without AWS the landing volume is a managed volume.

The short version (details, checks and troubleshooting are in the guide):

```bash
# 1. Python environment and tests
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
ruff check . && pytest

# 2. Databricks login and warehouse
databricks auth login --host <workspace-url>
databricks warehouses list                          # note the warehouse id
export BUNDLE_VAR_warehouse_id=<warehouse-id>       # needed unless the warehouse is named "Serverless Starter Warehouse"
export BUNDLE_VAR_alert_email=you@example.com       # job failure emails

# 3. Catalog and landing volume (with AWS: terraform apply in infra/terraform first, see docs/AWS_SETUP.md)
python scripts/apply_sql.py dev <warehouse-id> setup/01_unity_catalog.sql setup/02_landing_managed_volume.sql
#    with AWS use setup/02_landing_external_volume.sql --landing-bucket <name_prefix>-ins-lake-landing

# 4. Data, deploy, run
python data/generator/generate.py --out data/generated --days 90 --customers 5000
data/generator/upload_to_volume.sh data/generated insurance_dev
databricks bundle deploy -t dev
databricks bundle run batch_job -t dev
databricks bundle run ml_job -t dev                 # after batch_job, reads the Gold tables

# 5. Monitoring views (the dashboard Pipeline health page reads them)
python scripts/apply_sql.py dev <warehouse-id> monitoring/01_health_views.sql

# 6. Optional governance, after creating account groups data_engineer and analyst
python scripts/apply_sql.py dev <warehouse-id> governance/01_pii_masking.sql governance/02_grants.sql
```

The dashboard is deployed by the bundle. Open **Dashboards > `[dev <your-user>] Insurance KPIs (dev)`** in the workspace.

Test tiers, prerequisites and the live acceptance suite: [Testing](#testing) and [docs/TESTING.md](docs/TESTING.md).

Streaming demo (Kinesis costs about $0.72 per day while it exists):

```bash
cd infra/terraform && terraform apply -var enable_kinesis=true   # then create the service credential, see docs/AWS_SETUP.md
python streaming/producer/producer.py --sink kinesis --ticks 600
databricks bundle run stream_pipeline -t dev
```

## Testing

| Tier | What it checks | Needs | Command |
|---|---|---|---|
| 1. Unit | Config, generator, events, CLI, features, modeling, promotion rule, SQL text, workflow and bundle YAML, dashboard builder. Pipeline files run unmodified against a fake `dlt` and local Spark (marker `spark`) | Python 3.10+, Java 17 for Spark tests | `ruff check . && pytest --cov --cov-report=term-missing` |
| 2. Static infrastructure | `terraform fmt -check` and `validate` (skipped without the binary), variable checks. CI also runs `bundle validate` for dev and prod | none, or Terraform | included in `pytest`; CI jobs `terraform` and `bundle` |
| 3. Live acceptance | Deploys the `dev` bundle, runs `batch_job` and `ml_job` once, asserts on job state, 12 Gold tables, the 20 quality checks, ML metrics and predictions, and 11 dashboard queries | Databricks `dev` workspace, AWS, Databricks CLI login | `pip install -e ".[acceptance]"` then `pytest tests/acceptance -m acceptance -rs` |

Default `pytest` never runs tier 3 (`addopts = "-m 'not acceptance'"`). **The acceptance command deploys to the `dev` workspace and starts the batch and ML jobs, which spend Databricks credits. Per-run cost has not been measured.** It runs only when you ask for it: locally with the command above, or through the manual `Acceptance` GitHub workflow (`workflow_dispatch`, `dev` environment, needs the `DATABRICKS_ACCEPTANCE` variable). It refuses catalogs whose name does not end in `_dev`. Environment switches, prerequisites and the dry-run description are in [docs/TESTING.md](docs/TESTING.md); the flows are drawn in [docs/DESIGN.md](docs/DESIGN.md) sections 7, 10 and 11.

## Machine learning

`ml/claim_severity/` trains a gradient boosting model that predicts the amount of a claim from claim,
policy, vehicle and customer attributes. The `insurance-ml-severity` job trains and scores in two tasks. Only claims whose policy resolved are
used, because the feature query joins inner; claims with an unresolved policy get no prediction:

1. `train`: reads features from Gold, compares the model with a baseline (the geometric mean of claim amounts, which is the mean on log scale)
   using 5-fold cross-validation, logs the run to MLflow and registers the model in Unity Catalog
   (`<catalog>.ml.claim_severity`). It moves the `champion` alias to the new version when the version beats the
   baseline and the current champion, both measured on the same folds with today's data (a champion with the
   same settings is refreshed on newer data). The metrics table records whether each run was promoted.
   The job fails with a clear message when fewer than 5 claims are available.
2. `score`: resolves the `champion` alias once, loads that version and writes `gold.claim_severity_predictions`. Claims are scored on data the model was trained on, so the predictions table is not an accuracy measure.

On the sample data the model's cross-validated mean absolute error is $2,232 against $2,581 for the baseline
(13.5% lower). Synthetic claim amounts depend mostly on claim type, so the gain is modest by design.
The dashboard has a Claim severity model page.

## Environments

Two bundle targets, `dev` and `prod`, with separate catalogs and the same code. The prod deployment runs
through a manually approved workflow. See [docs/ENVIRONMENTS.md](docs/ENVIRONMENTS.md).

## Monitoring

`monitoring/01_health_views.sql` creates views over the Databricks system tables (`ops.v_pipeline_updates`,
`ops.v_job_runs`, `ops.v_pipeline_health_daily`) and the dashboard has a Pipeline health page.
The batch, streaming and ML jobs email on failure. The address comes from the `alert_email` bundle variable and is not stored in the repo:

```bash
BUNDLE_VAR_alert_email=you@example.com databricks bundle deploy -t dev
```

## Design decisions

| Decision | Reason |
|---|---|
| Medallion layers with a quarantine path | Raw data stays replayable. Bad rows are visible, not silently dropped. |
| AUTO CDC for SCD Type 2 | History is built declaratively from change records and handles out-of-order data. |
| Auto Loader with string-only Bronze | A source type change cannot lose records. Typing happens in Silver. |
| Severity on quality checks | The job stops on real defects. Known data issues are reported without blocking. |
| Fraud rules as materialized views | Deterministic and duplicate-free. Alerts update at each pipeline run, not per event. |
| Masked view for PII | Pipeline-managed tables cannot carry column masks. The base table is not granted to analysts. |
| Databricks automated external location setup | Least-privilege IAM role created by Databricks, no hand-edited trust policy. |
| Kinesis behind a Terraform switch | Provisioned shards cost money while idle, so streams exist only while needed. |

## Limitations

- Data is synthetic. The generator uses fixed distributions, not a real insurer's data.
- Fraud alerts refresh on each pipeline run. Per-event alerting would need a stateful streaming job.
- Window KPIs exclude events later than the 10 minute watermark. Silver's deduplication may also drop events older than the watermark, so whether late events reach `fact_claim_event` has not been verified on a real run. See the reconciliation steps in [docs/TESTING.md](docs/TESTING.md).
- `_rescued_data` is not inspected anywhere; schema drift is handled only by adding Bronze columns.
- Acceptance tests run only against `dev` and cover the batch job, the ML job and the dashboard queries. Streaming and prod are outside acceptance scope and are future work. Only 6 of the 11 dashboard datasets must return rows.
- Not unit tested: `streaming/pipelines/kinesis_probe.py`, the `train.py` and `score.py` orchestration, and engine behavior (watermark, `dropDuplicatesWithinWatermark`, Auto Loader, Kinesis source, AUTO CDC semantics). Coverage excludes the three files that cannot be imported without a workspace. No automated test checks masking behavior or live grants; one unit test only checks the text of `governance/02_grants.sql`. The full list is in [docs/TESTING.md](docs/TESTING.md).
- The `prod` bundle target is configured but has no `run_as` or `permissions` yet and shares the dev account groups. See [docs/ENVIRONMENTS.md](docs/ENVIRONMENTS.md).
- The streaming job is one triggered task every 15 minutes and is paused by default. The batch generator uses Faker only; `data/sample` is empty.

## Teardown

```bash
cd infra/terraform && terraform destroy
databricks bundle destroy -t dev
databricks bundle destroy -t prod     # only if prod was deployed
```
`terraform destroy` removes only the AWS resources in this repo (the S3 buckets must be empty or
you must empty them first, because versioning is on). Bundle destroy removes jobs, pipelines and the
dashboard, not the catalog tables. Then delete the external locations and storage credentials in Catalog Explorer, remove the IAM roles
Databricks created, and cancel the Databricks plan.
