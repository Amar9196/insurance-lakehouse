# Getting started

This guide takes you from nothing to a working copy of the project in your own Databricks workspace. Follow the parts in order. Every step has a **Run** block with the command and a **You should see** line that tells you it worked. Parts marked **(Optional)** can be skipped.

Placeholders you replace with your own values:

| Placeholder | Meaning |
|---|---|
| `<workspace-url>` | Your workspace address, for example `https://dbc-xxxxxxxx-xxxx.cloud.databricks.com` |
| `<warehouse-id>` | The ID of a SQL warehouse in your workspace (part 6 shows how to get it) |
| `<landing-bucket>` | The S3 landing bucket name, `<name_prefix>-ins-lake-landing` (AWS path only) |
| `you@example.com` | Your own email address |

Commands are written for macOS, Linux and WSL, run from the repository root unless a step says otherwise.

## Contents

0. [What you get and what it costs](#0-what-you-get-and-what-it-costs)
1. [Prerequisites](#1-prerequisites)
2. [Get the code](#2-get-the-code)
3. [Run the unit tests](#3-run-the-unit-tests)
4. [Choose a path: with AWS or without AWS](#4-choose-a-path-with-aws-or-without-aws)
5. [Path A only: create the AWS buckets and connect them](#5-path-a-only-create-the-aws-buckets-and-connect-them)
6. [Log in to Databricks and find the SQL warehouse](#6-log-in-to-databricks-and-find-the-sql-warehouse)
7. [Create the catalog and the landing volume](#7-create-the-catalog-and-the-landing-volume)
8. [Generate and upload the data](#8-generate-and-upload-the-data)
9. [Set the alert email](#9-set-the-alert-email)
10. [Deploy the bundle](#10-deploy-the-bundle)
11. [Run the batch job and the ML job](#11-run-the-batch-job-and-the-ml-job)
12. [Create the monitoring views](#12-create-the-monitoring-views)
13. [Open the dashboard](#13-open-the-dashboard)
14. [(Optional) Governance: PII masking and grants](#14-optional-governance-pii-masking-and-grants)
15. [(Optional) Streaming with Kinesis](#15-optional-streaming-with-kinesis)
16. [(Optional) Acceptance tests and GitHub CI](#16-optional-acceptance-tests-and-github-ci)
17. [(Optional) Prod](#17-optional-prod)
18. [Troubleshooting](#18-troubleshooting)
19. [Teardown](#19-teardown)

## 0. What you get and what it costs

You get a batch insurance data platform on Databricks, built from synthetic data:

- A generator for seven entities (agents, coverages, customers, vehicles, policies, claims, claim payments).
- A Lakeflow batch pipeline in three stages (Bronze, Silver, Gold) with 20 data quality checks, run by the job `batch_job`.
- A gradient boosting model for claim severity, trained and scored by the job `ml_job`.
- A dashboard with the pages Overview, Streaming, Pipeline health, Claim severity model and Filters.
- Optional: PII masking and grants, a Kinesis streaming pipeline, and a live acceptance test suite.

Cost, from what this repository states:

- **Databricks:** the jobs run on serverless compute and use your Databricks credits. The cost of one run has not been measured. A full acceptance run (deploy plus both jobs plus assertions) took about 7 minutes on a Small serverless SQL warehouse. Set a budget alert in your account before you start.
- **AWS (Path A only):** two S3 buckets, empty until you upload data, cost little. Terraform also creates a monthly AWS Budget (default limit 25 USD) that emails you.
- **Kinesis (optional part 15):** about 0.72 USD per day while the streams exist. They are not created unless you ask.

## 1. Prerequisites

### 1.1 What the Databricks workspace needs

- Unity Catalog enabled, and a metastore with a storage root (without one, `CREATE CATALOG` fails, see [troubleshooting](#18-troubleshooting)).
- Permission to create a catalog (metastore admin, or `CREATE CATALOG` granted to you).
- Serverless compute for jobs and pipelines.
- A SQL warehouse you can use.
- To see the Pipeline health page: read access to `system.lakeflow` (part 12).

### 1.2 Tools on your computer

| Tool | Needed for | Version | Check |
|---|---|---|---|
| Python | Everything | 3.10 or newer | `python3 --version` |
| Git | Getting the code | any | `git --version` |
| Java | Only the Spark unit tests (part 3) | 17 | `java -version` |
| Databricks CLI | Everything | 1.33.0 (the version CI uses) | `databricks --version` |
| Terraform | Path A only | 1.5 or newer | `terraform version` |
| AWS CLI | Path A only | v2 | `aws --version` |

Install commands:

```bash
# macOS (Homebrew)
brew install python@3.11 git openjdk@17 databricks/tap/databricks
brew install terraform awscli              # Path A only
export JAVA_HOME=$(/usr/libexec/java_home -v 17 2>/dev/null || echo /opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home)
export PATH="$JAVA_HOME/bin:$PATH"

# Debian or Ubuntu
sudo apt-get update && sudo apt-get install -y python3 python3-venv git openjdk-17-jdk
# Databricks CLI: https://docs.databricks.com/dev-tools/cli/install
# Terraform and AWS CLI (Path A only): https://developer.hashicorp.com/terraform/install and https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html
```

Windows: use WSL (Ubuntu) and follow the Linux commands. The upload script in part 8 is a bash script, so plain PowerShell does not run it. Git Bash also works.

The CLI can be a different version than 1.33.0, but 1.33.0 is the one the project is validated with. To install that exact version, use the release page: `https://github.com/databricks/cli/releases/tag/v1.33.0`.

**Run** the version checks:

```bash
python3 --version && git --version && databricks --version
java -version          # only for the Spark tests
```

**You should see** `Python 3.10` or higher, a Git version, `Databricks CLI v1.33.0` (or newer), and for Java a line containing `17`. Without Java 17 you can still do everything except the Spark tests in part 3.

## 2. Get the code

**Run:**

```bash
git clone https://github.com/Amar9196/insurance-lakehouse.git
cd insurance-lakehouse
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

**You should see** pip finishing without errors. It downloads PySpark and scikit-learn, so it takes a few minutes. Check with `python -c "import insurance_lakehouse; print('ok')"`, which prints `ok`.

Keep the virtual environment active (`source .venv/bin/activate`) in every new terminal. The commands below use `python` from it.

## 3. Run the unit tests

These tests need no cloud account. They show your local setup is correct.

**Run** the lint and the whole suite (needs Java 17):

```bash
ruff check .
pytest
```

**You should see** `All checks passed!` from ruff, then pytest ending with a line like `... passed, 54 deselected` and no failures. The 54 deselected tests are the live acceptance tests (part 16), which `pytest` never runs by default. The number of passed tests grows as tests are added.

**Run** this instead if Java 17 is not installed:

```bash
pytest -m "not spark and not acceptance"
```

**You should see** a line like `NNN passed, NNN deselected` with no failures (the Spark and acceptance tests are deselected).

Do not use `pytest -m "not spark"` on its own. It replaces the default filter and also collects the acceptance tests, which then skip.

## 4. Choose a path: with AWS or without AWS

| | Path A: with AWS | Path B: without AWS |
|---|---|---|
| Landing volume | External volume on an S3 bucket | Managed volume in the metastore's storage |
| Needs | AWS account, Terraform, AWS CLI | Only a Databricks workspace |
| Works on Databricks Free Edition | No (needs your own AWS account) | Intended for it, if the workspace lets you create a catalog |
| Streaming with Kinesis (part 15) | Yes | No |
| Terraform budget guardrail | Yes | No |
| S3 lifecycle rule (landing files expire after 14 days) | Yes | No, managed volume data stays until you delete it |
| Parts to do | 1 to 14 (and optional 15 to 17) | 1 to 4, then 6 to 14 (skip part 5) |

If you only want to see the batch pipeline, the ML job and the dashboard, choose Path B. Every later step says which `02` SQL file belongs to your path.

## 5. Path A only: create the AWS buckets and connect them

Skip this part on Path B. The full reference is [docs/AWS_SETUP.md](AWS_SETUP.md); this part is the short version.

### 5.1 Log in to AWS

**Run:**

```bash
aws login --profile insurance-lakehouse     # or aws configure sso, or any profile you already use
export AWS_PROFILE=insurance-lakehouse
aws sts get-caller-identity
```

**You should see** JSON with your `Account` and `Arn`. Check the account is the one you intend to use.

### 5.2 Create the buckets with Terraform

Choose a `name_prefix` that is unique worldwide, because S3 bucket names are global (lowercase letters, digits and hyphens, for example `acme-demo-7f3`).

**Run:**

```bash
cd infra/terraform
cp example.tfvars terraform.tfvars
# edit terraform.tfvars: set name_prefix and budget_email, leave landing_expiration_days at 14
terraform init
terraform plan
terraform apply
terraform output landing_bucket
cd ../..
```

**You should see** `terraform plan` listing the resources to add (two buckets with their settings and one budget), `Apply complete!` after you type `yes`, and the last command printing `<name_prefix>-ins-lake-landing`. That value is your `<landing-bucket>`. The second bucket, `<name_prefix>-ins-lake-uc`, is the lake bucket. `terraform.tfvars` is ignored by Git, so your values stay local.

### 5.3 Connect the buckets to Unity Catalog

In the workspace: **Catalog > Connect > External locations > Create external location > Automated**, select your AWS account and the lake bucket. Repeat for the landing bucket, or reuse the credential. Details and the manual route are in [docs/AWS_SETUP.md](AWS_SETUP.md) section 3. Menu names change between Databricks releases; look for "External locations" under Catalog.

**Run** in the SQL editor (**SQL Editor** in the sidebar):

```sql
SHOW EXTERNAL LOCATIONS;
```

**You should see** one row whose URL starts with `s3://<landing-bucket>` (or a parent path) and one for the lake bucket.

Optional: if your metastore has no storage root, or you want the tables in the lake bucket, set the catalog's managed location to the lake bucket's external location after part 7 and before the first pipeline run (see [docs/AWS_SETUP.md](AWS_SETUP.md) section 4).

## 6. Log in to Databricks and find the SQL warehouse

### 6.1 Log in

**Run:**

```bash
databricks auth login --host <workspace-url>
databricks auth profiles
databricks current-user me
```

**You should see** a browser window asking you to approve the login, then a profile list with `Valid` set to `YES`, then JSON containing your own user name. If you have several profiles, add `--profile <name>` to every `databricks` command, or run `export DATABRICKS_CONFIG_PROFILE=<name>` once.

### 6.2 Find the warehouse

**Run:**

```bash
databricks warehouses list
```

**You should see** a table with the columns `ID`, `Name`, `Size` and `State`, for example:

```
ID                Name                          Size   State
0123456789abcdef  Serverless Starter Warehouse  Small  STOPPED
```

Write down the `ID`. That is your `<warehouse-id>`. A `STOPPED` warehouse starts by itself on the first statement, which adds about a minute.

If no warehouse exists, create one: **SQL Warehouses > Create SQL warehouse**, type **Serverless**, size 2X-Small or Small.

### 6.3 Tell the bundle which warehouse to use

The bundle looks the warehouse up by the name `Serverless Starter Warehouse`. If your warehouse has another name, or you have none with that name, the deploy fails. You do not need to edit any file. Set the ID in an environment variable instead:

```bash
export BUNDLE_VAR_warehouse_id=<warehouse-id>
```

You can also pass `--var warehouse_id=<warehouse-id>` to a `databricks bundle` command. It is safe to set the variable even when your warehouse has the default name. Keep it set in every terminal where you run `databricks bundle`.

**You should see** nothing printed. Part 10 proves it works (`Validation OK!`).

## 7. Create the catalog and the landing volume

`scripts/apply_sql.py` runs a SQL file on your warehouse through the CLI. The files are written for the `dev` environment, so the catalog is `insurance_dev`.

Run **exactly one** of the two commands below. Run it again at any time, it is safe to repeat.

**Path A (with AWS)**, external volume on your landing bucket:

```bash
python scripts/apply_sql.py dev <warehouse-id> setup/01_unity_catalog.sql setup/02_landing_external_volume.sql --landing-bucket <landing-bucket>
```

**Path B (without AWS)**, managed volume:

```bash
python scripts/apply_sql.py dev <warehouse-id> setup/01_unity_catalog.sql setup/02_landing_managed_volume.sql
```

**You should see** two lines, one per file:

```
setup/01_unity_catalog.sql: 7 statements ran for dev
setup/02_landing_managed_volume.sql: 1 statements ran for dev
```

(The second file name is `setup/02_landing_external_volume.sql` on Path A.) The first run can take a minute while the warehouse starts. If `apply_sql.py` stops with a message that the file "needs a bucket", you forgot `--landing-bucket` on Path A.

**Check it** in the SQL editor:

```sql
SHOW SCHEMAS IN insurance_dev;
DESCRIBE VOLUME insurance_dev.bronze.landing_vol;
```

**You should see** the schemas `bronze`, `silver`, `gold`, `ops`, `ref` and `ml` (plus `default` and `information_schema`, which Databricks adds). The volume row shows `MANAGED` as the volume type on Path B and `EXTERNAL` with your `s3://<landing-bucket>/landing` location on Path A.

## 8. Generate and upload the data

The numbers in the README and the acceptance ranges assume 90 days and 5000 customers.

**Run:**

```bash
python data/generator/generate.py --out data/generated --days 90 --customers 5000
```

**You should see** one line per entity, about:

```
agents                 25 rows
coverages               5 rows
customers          10,771 rows
vehicles            5,909 rows
policies           10,509 rows
claims                317 rows
claim_payments        120 rows
```

and folders `agents coverages customers vehicles policies claims claim_payments` under `data/generated`. The generator is seeded, so the same command gives the same data. It takes a few seconds and about 4 MB.

**Run** the upload (the folder is the first argument and the catalog the second):

```bash
data/generator/upload_to_volume.sh data/generated insurance_dev
databricks fs ls dbfs:/Volumes/insurance_dev/bronze/landing_vol
```

**You should see** one `... -> dbfs:/Volumes/...` line per file while it uploads (about 430 files, one to three minutes), the closing line `Uploaded agents coverages customers vehicles policies claims claim_payments from data/generated to dbfs:/Volumes/insurance_dev/bronze/landing_vol`, and the listing showing the seven folders `agents claim_payments claims coverages customers policies vehicles`.

If the script says `Permission denied`, run `chmod +x data/generator/upload_to_volume.sh` or start it with `bash data/generator/upload_to_volume.sh ...`.

## 9. Set the alert email

The jobs email this address on failure. The repository only holds a placeholder (`noreply@example.com`).

**Run:**

```bash
export BUNDLE_VAR_alert_email=you@example.com
```

**You should see** nothing printed. Keep it set in the terminal where you run `databricks bundle deploy`. Without it the deploy still works and the failure emails go to the placeholder address, which nobody reads.

## 10. Deploy the bundle

**Run:**

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle summary -t dev
```

**You should see** `Validation OK!`, then deploy output ending in `Deployment complete!`, then a summary that lists one dashboard, three jobs (`batch_job`, `ml_job`, `stream_job`) and four pipelines (`batch_pipeline`, `silver_pipeline`, `gold_pipeline`, `stream_pipeline`), each with a URL.

Things to know:

- The `dev` target prefixes every name with `[dev <your-user>]`, for example `[dev jane] insurance-batch-daily-dev`. Find them in **Jobs & Pipelines** in the sidebar.
- All schedules are paused. Nothing runs until you start it.
- Deploying creates the objects but does not run a pipeline or move data.
- `stream_job` and `stream_pipeline` are created even if you never use streaming. They stay idle.

## 11. Run the batch job and the ML job

### 11.1 Batch job

**Run:**

```bash
databricks bundle run batch_job -t dev
```

**You should see** a run URL, progress lines, and finally a line ending in `TERMINATED SUCCESS`. The job has four tasks that run in order: `bronze`, `silver`, `gold`, `dq_gate`. All four must show success in **Jobs & Pipelines > (your job) > Runs**. The first run takes several minutes (pipeline start-up dominates).

**Check the quality results** in the SQL editor:

```sql
SELECT status, severity, count(*) AS checks
FROM insurance_dev.ops.dq_gold_checks
GROUP BY ALL;
```

**You should see** 20 checks in total. 19 are severity `ERROR` and must all be `PASS`. One check, `fact_claim_policy_resolved`, has severity `WARN`. It can be `FAIL` (in the recorded run it reported 1 claim of 162) and that does not stop the job.

If `dq_gate` fails, the job run shows `FAILED` on that task and the task output names the rule: some `ERROR` check has status `FAIL`. Run `SELECT * FROM insurance_dev.ops.dq_gold_checks WHERE status = 'FAIL'` to see which. Re-run the job after fixing the cause (most often partial data in the landing volume, so repeat part 8).

### 11.2 ML job

Run this **after** the batch job succeeded, because it reads the Gold tables.

**Run:**

```bash
databricks bundle run ml_job -t dev
```

**You should see** `TERMINATED SUCCESS` for the tasks `train` and `score`. The job trains a model, registers it as `insurance_dev.ml.claim_severity` and writes `insurance_dev.gold.claim_severity_predictions` and `insurance_dev.ml.claim_severity_metrics`.

**Check:**

```sql
SELECT count(*) FROM insurance_dev.gold.claim_severity_predictions;
```

**You should see** a number above 0 (one row per scored claim).

## 12. Create the monitoring views

The dashboard page Pipeline health reads three views over Databricks system tables. Create them after the jobs ran, so the views have rows to show.

**Run:**

```bash
python scripts/apply_sql.py dev <warehouse-id> monitoring/01_health_views.sql
```

**You should see** `monitoring/01_health_views.sql: 3 statements ran for dev`.

**Check** in the SQL editor:

```sql
SELECT * FROM insurance_dev.ops.v_pipeline_updates LIMIT 5;
```

**You should see** rows, one per pipeline update. System tables lag by a few minutes, so a run from the last minutes may not show yet.

If the statement fails with a permission error, or the views stay empty after an hour, the `lakeflow` system schema is probably not enabled in your metastore. A metastore admin can enable it:

```bash
databricks metastores current                              # shows your metastore_id
databricks system-schemas enable <metastore-id> lakeflow
```

(The usage is `databricks system-schemas enable METASTORE_ID SCHEMA_NAME`.) The caller must be an account admin or metastore admin. Your user also needs `SELECT` on the `system.lakeflow` tables.

## 13. Open the dashboard

In the workspace sidebar choose **Dashboards** and open **`[dev <your-user>] Insurance KPIs (dev)`**. The link is also in `databricks bundle summary -t dev`.

**You should see** these pages with data:

| Page | Data |
|---|---|
| Overview | Loss ratio, claim frequency, claim severity, quality check table (needs part 11.1) |
| Claim severity model | Model metrics and predictions (needs part 11.2) |
| Pipeline health | Pipeline updates and job runs (needs part 12) |
| Filters | Filter controls shared by the pages |
| Streaming | Empty unless you run part 15 |

The dashboard runs its queries on the SQL warehouse, so the first load can take a minute while the warehouse starts. A table showing no rows means that dataset is empty, which is expected for the Streaming page without Kinesis.

You now have a working project. The remaining parts are optional.

## 14. (Optional) Governance: PII masking and grants

Needs two account-level groups, `data_engineer` and `analyst`. In the account console (`accounts.cloud.databricks.com`): **User management > Groups**, create both, add users, and assign both groups to your workspace. See [docs/GOVERNANCE.md](GOVERNANCE.md) for the access model. Account admin rights are required; the scripts do not create groups.

Run the masking script now, and the grants after parts 11 and 12 (a grant on an object that does not exist yet is skipped, not applied).

**Run:**

```bash
python scripts/apply_sql.py dev <warehouse-id> governance/01_pii_masking.sql
python scripts/apply_sql.py dev <warehouse-id> governance/02_grants.sql
```

**You should see** a line per file such as `governance/01_pii_masking.sql: 2 statements ran for dev`. Lines starting with `skipped (object does not exist yet)` mean that object is not created yet: run the missing job or the monitoring views, then run the grants again.

**Check:**

```sql
SELECT * FROM insurance_dev.gold.dim_customer_masked LIMIT 3;
```

**You should see** real names for you if you are in `data_engineer` or a workspace admin, and `***` for first name, last name and address for anyone else.

## 15. (Optional) Streaming with Kinesis

Path A only. **Costs about 0.72 USD per day while the streams exist.** Do part 5 first. Full reference: [docs/AWS_SETUP.md](AWS_SETUP.md) section 5.

**Run:**

```bash
cd infra/terraform
terraform apply -var enable_kinesis=true
terraform output kinesis_role_arn
cd ../..
```

**You should see** two new streams (`claim-events`, `telematics-events`) and the role ARN. Then, in Databricks, create a service credential named `kinesis_reader` from that role (**Catalog > Credentials > Create credential > Service credential**). If Databricks shows an external ID other than `0000`, set it with `-var kinesis_role_external_id=<id>` and apply again. The steps are in [docs/AWS_SETUP.md](AWS_SETUP.md) section 5.

**Run** the producer (it needs the policies from part 8 in `data/generated`) and the stream pipeline:

```bash
python streaming/producer/producer.py --sink kinesis --ticks 600
databricks bundle run stream_pipeline -t dev
```

**You should see** the producer ending with `sent=<n> failed=0`, and the pipeline finishing. The dashboard Streaming page then has data. To preview events without AWS use `--sink stdout --ticks 3`.

**Stop the cost when done:**

```bash
cd infra/terraform && terraform apply -var enable_kinesis=false && cd ../..
```

**You should see** the two streams destroyed.

## 16. (Optional) Acceptance tests and GitHub CI

The acceptance suite deploys the `dev` bundle, runs both jobs and asserts on the results. **It spends Databricks credits.** It refuses a catalog whose name does not end in `_dev`. Details, switches and the last recorded run are in [docs/TESTING.md](TESTING.md).

**Run:**

```bash
pip install -e ".[acceptance]"
pytest tests/acceptance -m acceptance -rs
```

**You should see** all tests passing (the recorded run was 54 passed, in about 7 minutes). Tests that need monitoring views or data skip with a hint on what is missing. If your warehouse is not named `Serverless Starter Warehouse`, also run `export ACCEPTANCE_WAREHOUSE_ID=<warehouse-id>` first.

To run CI in your own GitHub fork (unit tests, bundle validation, manual acceptance and prod deploy workflows), follow [docs/CI_SETUP.md](CI_SETUP.md). It needs a service principal and GitHub secrets.

## 17. (Optional) Prod

A second environment with the catalog `insurance_prod`, created from the same files. Read [docs/ENVIRONMENTS.md](ENVIRONMENTS.md) first. Before the first prod deploy, add a `run_as` service principal and a `permissions` list for the prod target in `databricks.yml` (the file deliberately leaves them out because they name your workspace principals).

**Run** the catalog setup for prod (Path A shown; on Path B use `setup/02_landing_managed_volume.sql` without the flag):

```bash
python scripts/apply_sql.py prod <warehouse-id> setup/01_unity_catalog.sql setup/02_landing_external_volume.sql --landing-bucket <landing-bucket>
databricks bundle validate -t prod
```

**You should see** `7 statements ran for prod` and `1 statements ran for prod`, then `Validation OK!`. The catalog is `insurance_prod` and the external volume points at `s3://<landing-bucket>/landing_prod`. The rest of the flow (upload, deploy, run) is in [docs/ENVIRONMENTS.md](ENVIRONMENTS.md).

## 18. Troubleshooting

| What you see | Cause | Fix |
|---|---|---|
| `databricks: command not found` | CLI not installed or not on `PATH` | Redo part 1.2 and open a new terminal. |
| `Error: failed to resolve warehouse: ... EndpointInfo named '...' does not exist` on `bundle validate` or `deploy` | No warehouse is named `Serverless Starter Warehouse` | `export BUNDLE_VAR_warehouse_id=<warehouse-id>` (part 6.3). |
| `Error: cannot resolve bundle auth configuration` (for example `has no <name> profile configured`), or a login or token error | Not logged in, expired login, or the wrong profile name | Run `databricks auth login --host <workspace-url>` again. With several profiles add `--profile <name>` or `export DATABRICKS_CONFIG_PROFILE=<name>`. |
| `apply_sql.py` stops with `databricks CLI failed` and an error from the SQL API | Wrong `<warehouse-id>`, or you may not use that warehouse | Copy the `ID` from `databricks warehouses list` and check you have `CAN USE` on it. |
| `apply_sql.py` stops on `CREATE CATALOG` with an error about missing storage or a managed location | The metastore may have no storage root | In Catalog Explorer create the catalog `insurance_dev` yourself with a managed location (the external location of the lake bucket on Path A), then run part 7 again. See [docs/AWS_SETUP.md](AWS_SETUP.md) section 4. |
| `apply_sql.py` stops on `CREATE CATALOG` with a permission error | Your user may not create catalogs | Ask a metastore admin for `CREATE CATALOG`, or to create `insurance_dev` and give you `ALL PRIVILEGES` on it. |
| `apply_sql.py` says the file "needs a bucket" | Path A command without `--landing-bucket` | Add `--landing-bucket <landing-bucket>` (the output of `terraform output landing_bucket`) or use `setup/02_landing_managed_volume.sql` (Path B). |
| `apply_sql.py` says `invalid bucket name` | You passed `s3://...`, upper case or `_` | Pass only the bucket name, such as `acme-demo-7f3-ins-lake-landing`. |
| `apply_sql.py` stops on `CREATE EXTERNAL VOLUME` with an error about the location or a permission | The external location for the landing bucket is missing, or your user lacks `CREATE EXTERNAL VOLUME` on it | Redo part 5.3 for the landing bucket, check `SHOW EXTERNAL LOCATIONS`, and check the bucket name has no typo. |
| Terraform fails creating a bucket because the name already exists | S3 bucket names are global | Choose another `name_prefix` in `terraform.tfvars`. |
| `upload_to_volume.sh: Permission denied` | Script is not executable | `chmod +x data/generator/upload_to_volume.sh`, or run `bash data/generator/upload_to_volume.sh ...`. |
| `generate.py`: `ModuleNotFoundError: No module named 'insurance_lakehouse'` | The venv is not active or `pip install -e` was skipped | `source .venv/bin/activate && pip install -e ".[dev]"`. |
| `producer.py`: `At least one policy is required` | No generated policies where it looks | Run part 8 first, or pass `--policies-dir <folder>`. |
| `pytest`: Spark tests error or are skipped | Java 17 not found | Install Java 17 and set `JAVA_HOME` (part 1.2), or use `pytest -m "not spark and not acceptance"`. |
| `batch_job` fails in `dq_gate` with `ops.dq_gold_checks is empty`, or with a failed `ERROR` check | The landing volume was empty or incomplete, so Gold has no data | Check `databricks fs ls dbfs:/Volumes/insurance_dev/bronze/landing_vol/customers`, redo part 8, run the job again (part 11.1). |
| Pipeline error that a table is "managed by another pipeline" | A second deployment (another user, or a CI copy) writes to the same catalog | Use one deployment per catalog. Delete the older pipelines first (`databricks bundle destroy -t dev` from the old checkout). See [docs/CI_SETUP.md](CI_SETUP.md). |
| `ml_job` fails reading Gold tables, or says fewer than 5 claims | `batch_job` has not succeeded yet, or the data set is too small | Run `batch_job` first (part 11.1) and use the 90-day, 5000-customer data. |
| Dashboard Pipeline health page is empty | Monitoring views missing or empty, or `system.lakeflow` not enabled | Part 12. |
| `apply_sql.py` prints `skipped (object does not exist yet)` | The statement names a table or view that is not created yet | Expected for governance grants before the jobs ran. Run the missing step, then repeat the command. |
| `Validation failed` about `run_as` or `permissions` on `-t prod` | Prod target needs principals from your workspace | See part 17. |

## 19. Teardown

Do these in order. Teardown deletes data.

**1. Remove the Databricks jobs, pipelines and dashboard:**

```bash
databricks bundle destroy -t dev
```

**You should see** a list of the resources to delete and a prompt. After you confirm, `Destroy complete!`.

**2. Remove the catalog and everything in it** (tables, the model, the landing volume and the files you uploaded; on Path B the data lives only in the managed volume, so this deletes it). Run in the SQL editor:

```sql
DROP CATALOG IF EXISTS insurance_dev CASCADE;
```

**You should see** the statement succeed, and `SHOW CATALOGS` no longer lists `insurance_dev`. Repeat for `insurance_prod` if you created it (and run `databricks bundle destroy -t prod`).

**3. Path A only: remove the AWS resources.** The S3 buckets have versioning on, so they must be empty before `terraform destroy`:

```bash
aws s3 rm s3://<landing-bucket> --recursive
cd infra/terraform && terraform destroy && cd ../..
```

Versioned objects also need removing: in the S3 console choose the bucket, **Empty**. Then in Databricks delete the external locations and storage credentials (**Catalog > External Data**), remove the IAM roles Databricks created in AWS, and delete `terraform.tfvars` if you want. If you enabled Kinesis, `terraform destroy` removes the streams too.

**You should see** `Destroy complete!` from Terraform, and no buckets left in the S3 console.
