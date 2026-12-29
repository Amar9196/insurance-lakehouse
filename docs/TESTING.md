# Testing

## Unit suite (no cloud credentials)

    pip install -e ".[dev]"
    ruff check .
    pytest --cov --cov-report=term-missing

Spark-backed tests carry the `spark` marker and use one session-scoped local SparkSession
(`tests/conftest.py`). They skip when pyspark or Java is missing, so install a JDK 17 for the full
run. CI installs Java with `actions/setup-java`.

The pipeline files in `batch/pipelines` and `streaming/pipelines` need the Lakeflow runtime (`dlt`,
a global `spark`). `tests/conftest.py::load_pipeline` runs them unmodified against a fake `dlt`
module and a stub `spark`, so table names, expectations and SQL text are tested directly.

Coverage sources are `src`, `scripts`, `ml`, `batch`, `streaming` and `dashboards`. The only
omission is `dashboards/build_dashboard.py`, which its tests run in a subprocess.

## Not unit tested, and why

| Code | Reason |
| --- | --- |
| `streaming/pipelines/kinesis_probe.py` | One-shot top-level script with no functions; needs a live Kinesis stream. |
| `ml/claim_severity/train.py`, `score.py` orchestration | MLflow logging, model registry alias lookup, `saveAsTable` and argparse need a live workspace. The pure logic lives in `modeling.py`, `features.py` and `promotion.py` and is tested. |
| `withWatermark`, `dropDuplicatesWithinWatermark`, `readStream.table`, Auto Loader, Kinesis source | Only exist in structured streaming or the Lakeflow runtime. The wrappers are tested for metadata, call order and delegation to the extracted helpers. |
| `create_auto_cdc_flow` semantics, `expect_*` row dropping | Done by the pipeline engine. Rule expressions are tested on batch DataFrames. |
| `terraform plan` | Needs AWS credentials and provider downloads. Run it manually. `tests/infra/test_terraform.py` runs `fmt -check` and `validate` when the `terraform` binary exists, plus static variable checks. |

## Test pyramid and commands
| Tier | Needs | Command |
| --- | --- | --- |
| Unit: pure Python, config, YAML, SQL text, dashboard JSON, terraform static checks | Python 3.10+ | `pip install -e ".[dev]"` then `ruff check . && pytest` |
| Unit: local Spark (marker `spark`) | Java 17 | `pytest -m spark` |
| Coverage | Java 17 for the Spark part | `pytest --cov --cov-report=term-missing` |
| Acceptance: live `dev` workspace (marker `acceptance`) | Databricks workspace and AWS, see below | `pip install -e ".[acceptance]"` then `pytest tests/acceptance -m acceptance -rs` |
The default `pytest` never runs acceptance tests. `pyproject.toml` sets `addopts = "-m 'not acceptance'"`,
and `tests/acceptance/conftest.py` marks everything under that directory. Passing `-m acceptance`
on the command line replaces the default expression. Without it the tests are deselected, so the
no-credentials unit suite cannot be skipped or broken by them. With `-m acceptance` but no
credentials, every test skips with the message "Acceptance tests need Databricks credentials ...".
`tests/test_acceptance_helpers.py` runs in the default suite: it tests the harness helpers with fake
SDK objects and proves the marker exclusion with a `pytest --collect-only` subprocess.

## Acceptance suite
### Prerequisites
1. A provisioned `dev` target: the landing volume (an S3 external location per `docs/AWS_SETUP.md`, or a
   managed volume), catalog setup (`setup/01_unity_catalog.sql` plus one `setup/02_landing_*` file), and
   generated data in the landing volume. [docs/GETTING_STARTED.md](GETTING_STARTED.md) parts 5 to 8 walk through it:
   ```bash
   python data/generator/generate.py --out data/generated --days 90 --customers 5000
   data/generator/upload_to_volume.sh data/generated insurance_dev
   ```
   The suite skips with a hint if `/Volumes/<catalog>/bronze/landing_vol` is empty (it fails
   instead in strict mode), and fails if the volume cannot be read.
2. A SQL warehouse named `Serverless Starter Warehouse` (the lookup in `databricks.yml`), or set
   `ACCEPTANCE_WAREHOUSE_ID` for the assertions and `BUNDLE_VAR_warehouse_id` for the bundle deploy.
3. The Databricks CLI on `PATH` and authentication, either:
   - `databricks auth login --host https://<your-workspace>.cloud.databricks.com`, or
   - the same variables as `.github/workflows/deploy.yml`: `DATABRICKS_HOST`,
     `DATABRICKS_AUTH_TYPE=oauth-m2m`, `DATABRICKS_CLIENT_ID`, `DATABRICKS_CLIENT_SECRET`
     (service principal setup in `docs/CI_SETUP.md`).
   The Databricks SDK (`pip install -e ".[acceptance]"`) reads the same configuration.
4. Optional: apply `monitoring/01_health_views.sql` so the `ds_health` and `ds_jobruns` dashboard
   datasets run instead of skipping.
### Environment variables
| Variable | Default | Effect |
| --- | --- | --- |
| `ACCEPTANCE_CATALOG` | `insurance_dev` | Catalog to test. Passed to the bundle as `--var catalog=...`. |
| `ACCEPTANCE_WAREHOUSE_ID` | lookup by name | SQL warehouse for assertions. |
| `ACCEPTANCE_SKIP_DEPLOY` | unset | `1` reuses the already deployed dev bundle. |
| `ACCEPTANCE_SKIP_RUN` | unset | `1` asserts on the latest finished job runs and current tables without starting jobs. The "new row" assertions skip. The runs may be stale, so a result under this flag is not acceptance evidence. |
| `ACCEPTANCE_DESTROY` | unset | `1` runs `databricks bundle destroy -t dev --auto-approve` at the end. |
| `ACCEPTANCE_MIN/MAX_CUSTOMERS`, `_POLICIES`, `_CLAIMS` | `5500`/`6300`, `5500`/`6300`, `10`/`500` | Range for current `dim_customer`, current `dim_policy` and `fact_claim`. Defaults match `generate.py --days 90 --customers 5000`; change them if you generated a different volume. |
| `ACCEPTANCE_REQUIRE_CREDENTIALS` | unset | `1` turns a failed login into a test failure instead of a skip. `acceptance.yml` sets it so a bad secret cannot produce a green run of skips. |
| `ACCEPTANCE_ALLOWED_HOST` | unset | If set, the suite fails unless the SDK workspace host equals it. `acceptance.yml` sets it to `vars.DATABRICKS_HOST`. The host is always printed at the start (`-s` or a failure shows it). |
| `ACCEPTANCE_ALLOW_NON_DEV` | unset | The suite refuses a catalog whose name does not end in `_dev`, because it deploys and overwrites tables. `1` overrides the guard. |
### Deploy or reuse
The default deploys (`databricks bundle deploy -t dev`) at the start of the session, because the
tests must exercise the code in the checked-out branch. `ACCEPTANCE_SKIP_DEPLOY=1` reuses the
deployed bundle for fast reruns. The `dev` target is `mode: development`, so resources are named
`[dev <user>] ...` and schedules are paused: a deploy never touches prod or another developer's copy.
The suite starts one batch job run and one ML job run per session and every test reads those results.
### What the tests check
| File | Checks |
| --- | --- |
| `test_batch_job.py` | `batch_job` result is SUCCESS and tasks `bronze`, `silver`, `gold`, `dq_gate` are all SUCCESS. |
| `test_gold_quality.py` | `ops.dq_gold_checks` has no row with `status = 'FAIL' AND severity = 'ERROR'` (the predicate of `batch/jobs/dq_gate.sql`); all 20 check names exist; only `fact_claim_policy_resolved` has WARN severity; a failing WARN check is printed and must be that one (a WARN failure never fails the job). |
| `test_gold_tables.py` | 12 gold tables are non-empty; `dim_coverage` = 5; `dim_date` = 1826; current `dim_customer`, current `dim_policy` and `fact_claim` counts inside the generator ranges; current `dim_customer` equal to distinct `silver.customers`; `fact_claim` equals distinct `silver.claims`; `sum(mart_claim_severity.claim_count)` equals `count(fact_claim)`, and the same for `mart_claim_frequency` and for `mart_loss_ratio` against non-REJECTED claims; quarantine share below 10% per entity (generator dirty rate is 1%). |
| `test_ml_job.py` | `train` and `score` SUCCESS; `ml.claim_severity_metrics` grows by exactly 1; newest row has `model_cv_mae > 0`, `baseline_cv_mae > 0`, finite `improvement_pct` and a boolean `promoted`; when the latest run promoted, the newest `promoted IS NOT FALSE` row is the champion version; `max(scored_at)` of `gold.claim_severity_predictions` is later than before the run; predictions count equals the `feature_sql` row count with unique `claim_id`; alias `champion` points at a version that has a row in the metrics table (it can stay on an older version when promotion rejects the new model). |
| `test_dashboard_queries.py` | Each of the 11 dataset queries in `dashboards/insurance_kpis.lvdash.json` runs on the warehouse with catalog and schema `gold`, as in `resources/dashboard.yml`. Batch and ML datasets (`ds_loss`, `ds_freq`, `ds_sev`, `ds_dq`, `ds_pred`, `ds_metrics`) must return at least one row. `ds_health` and `ds_jobruns` only have to execute and may return zero rows, because they read monitoring views and job history that can legitimately be empty (they skip when the monitoring views are missing). Streaming datasets skip when their tables are missing. |
The stream job and pipeline are out of scope (they need Kinesis and cost about $0.72 per day).
### Dry-run explanation (what a run does, in order)
1. Skip checks: tests are selected by `-m acceptance`; the SDK, the `databricks` CLI and a working
   login (`current_user.me()`) must exist, otherwise everything skips with the credentials message.
2. `bundle` fixture: deploys to `dev`, reads job ids from `databricks bundle summary -t dev --output json`.
3. `batch_run`: checks the landing volume has files, runs `batch_job`, waits up to 60 minutes and cancels the run on timeout. If the run did not succeed, the data tests skip (so stale tables cannot pass) and `test_batch_job.py` fails. The same applies to `ml_job`. Before the deploy, the suite fails if the catalog is not a `*_dev` catalog or if the CLI and SDK point at different workspaces.
4. Batch tests then query the warehouse; none of them writes anything.
5. `ml_run`: records the metrics row count and `max(scored_at)`, runs `ml_job`, which appends a metrics row and rewrites the predictions table.
6. ML tests compare to the recorded values. Dashboard tests run each dataset query wrapped as `SELECT * FROM (<query>) LIMIT 5`.
7. Teardown destroys the bundle only when `ACCEPTANCE_DESTROY=1`.
Last acceptance run against the dev target (deploy, `batch_job`, `ml_job`): 54 passed, 0 skipped, about 7 minutes, command `ACCEPTANCE_REQUIRE_CREDENTIALS=1 pytest tests/acceptance -m acceptance -rs`.
### Cost and cleanup
One run starts the three batch pipelines and an ML training, which use Databricks credits (the
batch job is incremental, the ML job is small). Nothing is dropped after a run, because the tests
are repeatable by design: pipelines are incremental, the predictions table is overwritten, and the
metrics table is append-only, so the tests compare to a snapshot taken before the run instead of an
absolute count. The deployed `[dev <user>]` bundle stays in place (schedules paused, no idle cost).
Use `ACCEPTANCE_DESTROY=1` to remove it. Destroying the bundle does not drop the catalog tables.
### GitHub Actions
`.github/workflows/acceptance.yml` is `workflow_dispatch` only (never on push or pull request). The
job runs only when the repository variable `DATABRICKS_HOST` is set and `DATABRICKS_ACCEPTANCE` is
`true`, in the `dev` environment, with the same oauth-m2m secrets as `deploy.yml`.
The workflow sets `ACCEPTANCE_CATALOG=insurance_ci_dev`, so it deploys and runs against that catalog and reads `/Volumes/insurance_ci_dev/bronze/landing_vol`. The catalog, its managed landing volume with generated data (`--days 90 --customers 5000`), the monitoring views and the service principal's grants must already exist; `docs/CI_SETUP.md` has the creation and re-creation recipe (`setup/03_ci_catalog.sql`).

The CI run executes as the GitHub service principal, which needs its own access: `USE CATALOG`,
`READ VOLUME` on `bronze.landing_vol`, `ALL PRIVILEGES` on the schemas it writes, and `CAN USE` on
the warehouse (adding it to the `data_engineer` group covers the catalog grants). It also deploys
its own `[dev <service principal>]` copy of the pipelines. Lakeflow lets only one pipeline manage a
table, so if a developer's dev pipelines already own the tables in that catalog, the CI copy cannot
write them. CI therefore uses its own catalog, `insurance_ci_dev` (a name ending in `_dev`, as the suite requires). To test locally against `insurance_dev`, run the suite as the developer who owns the dev pipelines.

A permission error on the landing volume fails the run. An empty or missing volume fails it in
strict mode (`ACCEPTANCE_REQUIRE_CREDENTIALS=1`, set by the workflow), so CI cannot pass on skips.

## Manual checks after a real run
Two behaviours cannot be verified offline and have not been verified on a real run:
- Late events in streaming Silver. `dropDuplicatesWithinWatermark` may drop events older than the 10 minute
  watermark, so "late events stay in `fact_claim_event`" is unconfirmed.
- `_rescued_data` in Bronze. With `addNewColumns`, Auto Loader may not populate it; nothing reads it.

Reconcile after one streaming run (replace the catalog name):
1. `SELECT count(*) FROM insurance_dev.bronze.claim_events` (and `telematics_events`): raw records.
2. `SELECT count(*) FROM insurance_dev.silver.claim_events`, and the matching `ops.quarantine_claim_events`.
3. Count the duplicates: `SELECT count(*) - count(DISTINCT event_id)` over the parsed Bronze payloads.
4. Expect bronze = silver + quarantine + duplicates. A shortfall means events were dropped late;
   compare the missing `event_id`s with their `event_ts` against the watermark.
5. Check `gold.fact_claim_event` holds the Silver claim events (same count).
For the batch path, run `SELECT * FROM insurance_dev.ops.dq_gold_checks WHERE status = 'FAIL'`, and check a
Bronze file with an added column: the new column appears in Bronze, and `_rescued_data` is empty or filled.
Record what you find here and in the README limitations.

## Coverage figure

The report only lists importable modules. `kinesis_probe.py`, `train.py` and `score.py` cannot be
imported without a live workspace, so coverage never sees them and the total does not include them.
Last local run (Java 17, pyspark, terraform installed): 99% over 701 statements, 292 passed, 0 skipped, 54 acceptance tests deselected.
Last acceptance run (final-review run against dev, commit 07d3987, from the other session's report): 54 passed, 0 failed, 0 skipped in 7 min 03 s. Earlier run 2 (recorded 29 December 11:56 IST, not tied to a commit): 53 passed, 0 failed, 0 skipped in 408.35 s (6 min 48 s). Newest `ops.dq_gold_checks` (29 Dec 16:03 IST): 20 checks, 19 pass, 1 WARN fail (`fact_claim_policy_resolved`, 1 of 162 rows).

## Conclusion
The test design checks the platform at three tiers. Unit and static tests (292 passed, 99% coverage over 701 statements) verify the code without a workspace, and 54 acceptance tests (54 passed on dev) verify the deployed batch and ML path. Streaming, prod and late-event handling are not covered and stay listed as limitations.

Note on the manual workflow: `workflow_dispatch` can run from any branch with the `dev` environment's
secrets. Configure required reviewers or a branch policy on the `dev` GitHub environment.
