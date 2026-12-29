# Insurance Lakehouse Platform: Technical Design

Personal auto insurance lakehouse on Databricks and AWS, with batch and streaming pipelines.
All diagrams are Mermaid and render natively on GitHub.

---

## 1. End-to-End Architecture

The platform has two ingestion paths into one governed lakehouse. Batch files are generated with Faker (no open dataset is used and `data/sample` is empty), land in S3, and are loaded with Auto Loader. Claim and telematics events are published to Kinesis and read with Structured Streaming. Both paths feed the same Bronze, Silver, and Gold layers in Unity Catalog, which store their data on S3 through a Unity Catalog storage credential. A SQL warehouse serves the Gold layer to the AI/BI dashboard.

```mermaid
flowchart LR
    subgraph SRC["Data Sources"]
        A1["Faker generator"]
        A2["Event producer<br/>claims + telematics"]
    end

    subgraph AWS["AWS (us-east-1)"]
        B1[("S3 Landing<br/>batch files")]
        B2["Kinesis Data Streams"]
        B3[("S3 Lake<br/>UC storage + checkpoints")]
        B4["UC storage credential<br/>(IAM role)"]
    end

    subgraph DBX["Databricks + Unity Catalog"]
        C1["Auto Loader"]
        C2["Structured Streaming"]
        C3[("Bronze")]
        C4[("Silver")]
        C5[("Gold")]
        C6["SQL Warehouse"]
    end

    D1["AI/BI Dashboard"]

    A1 --> B1 --> C1 --> C3
    A2 --> B2 --> C2 --> C3
    C3 --> C4 --> C5 --> C6 --> D1
    B4 -.access.-> B3
    C3 -.stored on.-> B3
    C4 -.stored on.-> B3
    C5 -.stored on.-> B3
```

---

## 2. Batch Pipeline Flow

The batch pipeline runs daily as one Lakeflow Job. Auto Loader ingests new files into Bronze with audit metadata. Silver applies quality checks: rows are validated first, then valid rows are cleansed and deduplicated, and invalid rows go to a quarantine table. Gold builds SCD Type 2 dimensions for customers and policies, loads the claim, payment, and premium facts, and refreshes the KPI marts (loss ratio, claim frequency, claim severity). Claims whose policy did not resolve appear under `UNKNOWN`; the loss ratio mart excludes REJECTED claims, the other two count all reported claims. The gold quality gate runs at the end. It has 20 checks (`batch/pipelines/gold_quality.py`): SCD continuity and one-current-version for both dimensions (4), two reference checks (2), two checks that Gold matches Silver (2), five non-empty checks (5) and seven quarantine-share checks (7). Results are stored in `ops.dq_gold_checks`. Only `fact_claim_policy_resolved` has WARN severity; the other 19 are ERROR. A final gate task fails the job if any ERROR-severity check failed. The live acceptance suite reads the same table and asserts that all 20 names exist and that no ERROR check failed (section 11). The pipeline fails a quarantine-share check when quarantine holds more than 50% of validated rows; the acceptance suite uses a stricter 10% bound on the same data. The files in S3 are generated and uploaded outside the job.

```mermaid
flowchart TD
    S["Daily job trigger"] --> I["Auto Loader ingest<br/>(files already in S3 landing)"]
    I --> BR[("Bronze<br/>raw + metadata")]
    BR --> V{"Quality checks"}
    V -- pass --> SI[("Silver<br/>clean, deduplicated")]
    V -- fail --> Q[("Quarantine")]
    SI --> D1["SCD2 dimensions<br/>customer, policy"]
    SI --> D2["Facts<br/>claim, payment, premium"]
    D1 --> M["KPI marts<br/>loss ratio, frequency, severity"]
    D2 --> M
    M --> DQ["Quality checks"]
    DQ --> GT["DQ gate<br/>fails job on ERROR"]
    DQ -.results.-> OPS[("ops.dq_gold_checks")]
    GT -.reads.-> OPS
```

---

## 3. Streaming Pipeline Flow

The streaming pipeline processes claim and telematics events within minutes of arrival. Raw events are stored unchanged in Bronze. Silver parses them against a fixed schema and validates them (events that fail a rule, including an `event_ts` more than 5 minutes in the future, go to quarantine tables). The valid events then get a 10-minute watermark and are deduplicated by `event_id`. Gold then does three things: appends events to `fact_claim_event`, computes 5-minute window KPIs, and evaluates fraud rules. Of the three fraud rules only one, a claim far above the coverage average, uses batch history (`fact_claim`); the repeated-FNOL rule reads `fact_claim_event` and the telematics rule reads Silver. They are materialized views that are recomputed on every pipeline update, so alerts are deterministic and never duplicated. The 5-minute KPI windows close once the watermark passes. Events later than the watermark are not counted in the window table. The deduplication step may also drop events older than the watermark, so whether such late events still reach `fact_claim_event` is not verified. After a real run, reconcile Bronze against Silver and quarantine (steps in `docs/TESTING.md`). The streaming path is outside the live acceptance suite (it needs Kinesis, about $0.72 per day while provisioned); streaming acceptance is future work.

```mermaid
flowchart TD
    P["Event producer"] --> K["Kinesis<br/>claim-events, telematics-events"]
    K --> RS["Structured Streaming read"]
    RS --> BR[("Bronze stream<br/>raw payload + shard metadata")]
    BR --> PA["Parse + validate<br/>(failures to quarantine)"]
    PA --> WM["Watermark 10 min"]
    WM --> DD["Deduplicate by event_id"]
    DD --> SI[("Silver stream")]
    SI --> F1["Append fact_claim_event"]
    SI --> F2["5-minute window KPIs"]
    SI --> F3["Fraud rules<br/>(materialized view)"]
    HIST[("Batch fact_claim<br/>history")] --> F3
    F3 --> AL[("Fraud alerts")]
    F1 --> G[("Gold")]
    F2 --> G
    AL --> G
```

---

## 4. Medallion Layers and Governance

Data is organized in Unity Catalog under the catalog `insurance_dev`. Bronze holds raw append-only data, Silver holds cleansed and conformed entities, and Gold holds the dimensional model and marts. The `ops` schema stores data quality results and quarantined rows, `ref` holds the PII masking function, and `ml` holds the claim severity model and its metrics. Data engineers have read and write access. Analysts read Gold with PII columns masked, plus the few `ops` and `ml` objects the dashboard queries; they cannot read Bronze, Silver or quarantine tables.

```mermaid
flowchart LR
    subgraph UC["Unity Catalog: insurance_dev"]
        direction LR
        BZ[("bronze<br/>raw, append-only")]
        SV[("silver<br/>cleansed, conformed")]
        GD[("gold<br/>dimensional + marts")]
        OP[("ops<br/>DQ results, quarantine")]
        RF[("ref<br/>masking function")]
        ML[("ml<br/>model + metrics")]
    end
    BZ --> SV --> GD
    SV -.-> OP
    RF -.-> GD
    GD --> ML

    DE(["data_engineer"]) -- "read / write" --> UC
    AN(["analyst"]) -- "read, PII masked" --> GD
```

---

## 5. Gold Data Model

Gold uses a star schema. Customer and policy dimensions are SCD Type 2, so each change creates a new row with `valid_from`, `valid_to` (both timestamps), and `is_current`. This lets claims and premiums be analyzed against the customer and policy attributes that were true at the time. Claim, payment, and premium are the main facts (the premium fact holds `earned_premium`, one twelfth of the annual premium per active policy month), and `fact_claim_event` holds the streaming event history for each claim. Only key columns are shown in the diagram.

```mermaid
erDiagram
    DIM_CUSTOMER ||--o{ DIM_POLICY : owns
    DIM_POLICY ||--o{ FACT_POLICY_PREMIUM : bills
    DIM_POLICY ||--o{ FACT_CLAIM : covers
    DIM_VEHICLE ||--o{ DIM_POLICY : insured_on
    DIM_AGENT ||--o{ DIM_POLICY : sells
    DIM_COVERAGE ||--o{ FACT_CLAIM : classifies
    DIM_DATE ||--o{ FACT_CLAIM : opened_on
    FACT_CLAIM ||--o{ FACT_CLAIM_PAYMENT : paid_by
    FACT_CLAIM ||--o{ FACT_CLAIM_EVENT : tracked_by

    DIM_CUSTOMER {
        string customer_key PK
        string customer_id
        timestamp valid_from
        timestamp valid_to
        boolean is_current
    }
    DIM_POLICY {
        string policy_key PK
        string policy_id
        timestamp valid_from
        timestamp valid_to
        boolean is_current
    }
    FACT_CLAIM {
        string claim_id PK
        string policy_key FK
        decimal claim_amount
        string status
    }
    FACT_CLAIM_PAYMENT {
        string payment_id PK
        string claim_id FK
        decimal amount
    }
    FACT_CLAIM_EVENT {
        string event_id PK
        string claim_id FK
        string event_type
        timestamp event_ts
    }
    FACT_POLICY_PREMIUM {
        string policy_key FK
        date month
        decimal earned_premium
    }
```

---

## 6. AWS and Databricks Integration

Terraform provisions the AWS resources: two S3 buckets, Kinesis streams, budget alerts, and an optional IAM role that lets Databricks read Kinesis. The Unity Catalog storage credential and its S3 IAM role are not managed by Terraform. They are created through the Databricks automated external location setup (see `docs/AWS_SETUP.md`), which creates a least-privilege role, the storage credential, and the external location. External locations on that credential give Databricks governed access to both buckets without long-lived access keys. The Kinesis streams exist only when `enable_kinesis=true` and are encrypted with the AWS managed key. The event producer is a local script that publishes to Kinesis with the caller's AWS credentials. No secrets manager is used.

```mermaid
flowchart LR
    TF["Terraform"] --> S3A[("S3 Landing")]
    TF --> S3B[("S3 Lake")]
    TF --> KN["Kinesis"]
    TF --> IAM["Kinesis access role"]
    TF --> BUD["AWS Budgets"]
    DBXS["Databricks automated<br/>external location setup"] --> SC["UC Storage Credential<br/>(IAM role)"]
    SC --> EL["UC External Locations"]
    EL --> S3A
    EL --> S3B
    IAM --> KN
    KN --> DB["Databricks compute"]
    PROD["Event producer"] --> KN
```

---

## 7. CI/CD Flow

Every change goes through a pull request. The `CI` workflow (`ci.yml`) runs three parallel jobs. The `python` job runs `ruff check .` and `pytest --cov` (Java 17 is installed for the Spark tests; acceptance tests are deselected by default). The `terraform` job runs `fmt -check -recursive`, `init -backend=false` and `validate`. The `bundle` job runs `databricks bundle validate` for the `dev` and `prod` targets and runs only when the repository variable `DATABRICKS_HOST` is set. There is no `terraform plan` and no Terraform apply workflow; both are run by hand. If any job fails, the change goes back to the branch. After merge to `main`, `Deploy (dev)` (`deploy.yml`) deploys the bundle to the development target when `DATABRICKS_DEPLOY` is `true`, which creates or updates the jobs, pipelines, and dashboard. The `Acceptance` workflow (`acceptance.yml`) is started by hand only (`workflow_dispatch`), runs in the `dev` environment with a 150-minute timeout, and is never triggered by a push or pull request. It spends Databricks credits (section 11). `Deploy (prod)` (`deploy-prod.yml`) is also manual. Its `require-main` job fails unless the workflow runs from `main`. The deploy job then waits for approval in the `prod` GitHub environment, checks that the `ALERT_EMAIL` secret is set, validates the prod target and deploys it. It does not run any pipeline.

```mermaid
flowchart LR
    DEV["Developer"] --> BR["Feature branch"]
    BR --> PR["Pull request or push to main"]
    subgraph CI["CI workflow (ci.yml)"]
        direction TB
        PY["python job<br/>ruff, pytest --cov<br/>acceptance deselected"]
        TF["terraform job<br/>fmt -check, init, validate"]
        BV["bundle job<br/>validate dev and prod<br/>only if DATABRICKS_HOST is set"]
    end
    PR --> PY
    PR --> TF
    PR --> BV
    PY --> OK{"All jobs pass?"}
    TF --> OK
    BV --> OK
    OK -- no --> BR
    OK -- yes --> MG["Merge to main"]
    MG --> DP["Deploy (dev)<br/>bundle deploy -t dev<br/>if DATABRICKS_DEPLOY is true"]
    DP --> JOBS["Jobs, pipelines, dashboard in dev"]
    DP -.-> ACC["Acceptance workflow<br/>manual only, dev environment<br/>batch_job and ml_job runs, assertions"]
    ACC -.-> JOBS
    MAN(["Manual start"]) --> RM{"require-main<br/>ref is main?"}
    RM -- no --> STOP["Fail"]
    RM -- yes --> APPR["prod environment<br/>required reviewers"]
    APPR --> PV["bundle validate -t prod"]
    PV --> PD["bundle deploy -t prod<br/>no pipeline run"]
```

---
## 8. Job Orchestration

Three jobs run the platform. The batch job executes four tasks in order: bronze, silver, gold, and the data quality gate. The KPI marts are built inside the gold pipeline. Landing files and refreshing the dashboard are not job tasks. The streaming job is a single triggered task that updates the streaming pipeline (Bronze, Silver and Gold stream stages) every 15 minutes. The ML job trains and scores the claim severity model. All schedules are paused by default. The large-claim fraud rule depends on batch-produced claim history, which links the streaming and batch jobs.

```mermaid
flowchart LR
    subgraph JB["Batch Job"]
        direction LR
        b1["bronze"] --> b2["silver"] --> b3["gold<br/>(incl. marts)"] --> b4["dq_gate"]
    end
    subgraph JS["Streaming Job (15 min)"]
        direction LR
        s1["stream pipeline<br/>bronze, silver, gold"]
    end
    JB -. "provides history for fraud rules" .-> JS
```

---

## 9. ML Claim Severity and Monitoring

The ML job (`resources/ml_job.yml`) has two tasks. `train` (`ml/claim_severity/train.py`) fits a gradient boosting model on log claim amount, measures 5-fold cross-validated MAE, and compares it with a baseline that predicts the geometric mean. It registers the model in Unity Catalog and writes the evaluation, including a `promoted` flag, to `ml.claim_severity_metrics`. The new version gets the `champion` alias only if it beats the baseline and either no champion exists, its cross-validated MAE is strictly lower than the champion's re-scored on the same folds with today's data, or the champion was trained with identical settings (then it is refreshed on newer data). The dashboard shows the newest row that was not rejected. `score` loads the champion and writes `gold.claim_severity_predictions`. The live acceptance suite runs `ml_job` once and asserts that both tasks succeed, that the metrics table grows by one row, that the newest row is sane, that predictions are newer than before the run with one prediction per claim, and that the `champion` alias points at a version recorded in the metrics table (section 11). The promotion rule is unit tested in `tests/test_promotion.py`.

Monitoring views in `monitoring/01_health_views.sql` read Databricks system tables and publish `ops.v_pipeline_updates`, `ops.v_job_runs`, and `ops.v_pipeline_health_daily` for run status and duration.

```mermaid
flowchart LR
    G[("Gold features")] --> TR["train"]
    TR --> REG["UC model registry<br/>alias: champion"]
    TR --> MET[("ml.claim_severity_metrics")]
    REG --> SC["score"]
    SC --> PRED[("gold.claim_severity_predictions")]
    SYS[("system tables")] --> MON[("ops health views")]
```

---

## 10. Testing Tiers

The suite has three tiers. Higher tiers give more evidence about the real platform, cost more, and run less often. Tier 1 and tier 2 need no Databricks or AWS credentials. Tier 3 deploys the `dev` bundle, runs jobs and spends credits, so it is manual only.

- **Tier 1, unit tests.** `tests/test_*.py`: pure Python (config, generator, events, CLI, features, modeling, `promotion.py`, SQL text, workflow and bundle YAML, dashboard builder) and local-Spark tests (marker `spark`, Java 17 needed). `tests/conftest.py::load_pipeline` loads the pipeline files unmodified against a fake `dlt` module and a stub `spark`. `tests/test_acceptance_helpers.py` tests the acceptance harness with fake SDK objects.
- **Tier 2, static infrastructure and configuration.** `tests/infra/test_terraform.py` (`fmt -check`, `validate`, variable checks; skips when the `terraform` binary is missing), plus the CI `terraform` and `bundle` jobs.
- **Tier 3, live acceptance.** `tests/acceptance/` (24 test functions in five modules, marker `acceptance`) against the deployed `dev` bundle.

The default `pytest` never runs tier 3, because `pyproject.toml` sets `addopts = "-m 'not acceptance'"`. Not covered by any tier: Lakeflow engine behavior (`create_auto_cdc_flow`, `expect_*` row dropping), watermarks and `dropDuplicatesWithinWatermark`, Auto Loader, the Kinesis source, `kinesis_probe.py`, the `train.py` and `score.py` orchestration, `terraform plan`, masking behavior and live grants (one unit test checks the text of `governance/02_grants.sql`), the streaming path and prod. Unit result (final-review run, commit cbe0878): 292 passed, 0 skipped, 54 acceptance tests deselected, 99% coverage over 701 statements. Earlier baseline: 276 passed, 53 deselected, 691 statements (f1f65a5).

```mermaid
flowchart BT
    T1["Tier 1: unit tests<br/>pure Python and local Spark<br/>fake dlt loader, no credentials<br/>every pull request and locally"]
    T2["Tier 2: static infra and config<br/>terraform fmt and validate<br/>bundle validate dev and prod<br/>every pull request"]
    T3["Tier 3: live acceptance on dev<br/>batch_job, ml_job, tables,<br/>dashboard queries<br/>manual only, spends credits"]
    T1 --> T2 --> T3
    N1["Not covered: engine semantics, streaming,<br/>prod, masking behavior,<br/>live grants, terraform plan"]
    T3 -.-> N1
```

---

## 11. Acceptance Run Flow

`pytest tests/acceptance -m acceptance -rs` runs session-scoped fixtures in `tests/acceptance/conftest.py` in this order. All SQL assertions are read-only.

1. **Selection and credentials.** `-m acceptance` overrides the default deselection. Without the SDK, the `databricks` CLI or a working login, every test skips. With `ACCEPTANCE_REQUIRE_CREDENTIALS=1` (set by the workflow) they fail instead.
2. **Guards.** The catalog must end in `_dev` (`ACCEPTANCE_ALLOW_NON_DEV=1` overrides). The SDK host must equal `ACCEPTANCE_ALLOWED_HOST` when set and match the CLI host. The host is printed.
3. **Deploy.** `databricks bundle deploy -t dev` (skipped with `ACCEPTANCE_SKIP_DEPLOY=1`). The dev target is `mode: development`: names are `[dev <user>] ...` and schedules are paused.
4. **Landing data.** The suite skips with a hint if the landing volume is empty.
5. **Batch run.** One `batch_job` run with a 60-minute timeout; a timed-out run is cancelled. If it fails, data tests skip and `test_batch_job.py` fails.
6. **Batch assertions.** Job and four tasks succeed. Twelve gold tables are non-empty, with fixed counts for `dim_coverage` and `dim_date`, ranges for current customers, policies and claims, equality with distinct Silver rows, marts that reconcile to `fact_claim`, and quarantine share under 10% per entity. The quality gate: no `FAIL` row with `ERROR` severity in `ops.dq_gold_checks`, and exactly the 20 expected check names. WARN failures are printed, not asserted.
7. **ML run.** Depends on a successful batch run. The suite snapshots the `ml.claim_severity_metrics` row count and `max(scored_at)` of `gold.claim_severity_predictions`, then runs `ml_job` (`train`, `score`).
8. **ML assertions.** Both tasks succeed, metrics grow by one row, the newest row is sane, predictions are newer than the snapshot, one prediction per claim, and the `champion` alias maps to a recorded version.
9. **Dashboard queries.** All 11 dataset queries in `dashboards/insurance_kpis.lvdash.json` execute. Six batch and ML datasets must return rows. `ds_health` and `ds_jobruns` may be empty. Streaming datasets skip if their tables are missing.
10. **Teardown.** `bundle destroy -t dev` runs only with `ACCEPTANCE_DESTROY=1`. Catalog tables are never dropped.

The acceptance suite does not cover streaming or prod. Both are out of scope and listed as future work: a streaming run needs Kinesis (about $0.72 per day provisioned), and the suite refuses non-`_dev` catalogs. Two streaming behaviors stay unverified: late events in streaming Silver, and `_rescued_data` in Bronze. Per-run acceptance cost: not measured. Final-review acceptance run against dev (commit 07d3987): 54 passed, 0 failed, 0 skipped in 7 min 03 s. Earlier run 2 (29 December, no commit tied): 53 passed, 0 failed, 0 skipped in 408.35 s (6 min 48 s). One WARN-severity quality check fails, `fact_claim_policy_resolved` (1 of 162 rows). The acceptance test that requires all 20 check names passed.

```mermaid
flowchart TD
    A["pytest tests/acceptance -m acceptance"] --> C{"SDK, CLI and login work?"}
    C -- no --> SK["Skip all tests<br/>or fail if ACCEPTANCE_REQUIRE_CREDENTIALS=1"]
    C -- yes --> G{"Guards: catalog ends in _dev<br/>host matches allowed host"}
    G -- no --> FL["Fail before deploy"]
    G -- yes --> DEP["bundle deploy -t dev"]
    DEP --> LV{"Landing volume has files?"}
    LV -- no --> SK2["Skip with hint"]
    LV -- yes --> BR["Run batch_job<br/>bronze, silver, gold, dq_gate<br/>60 min timeout"]
    BR --> BA["Batch assertions<br/>job and tasks, 12 gold tables,<br/>counts and marts, quarantine share,<br/>20 quality checks, no ERROR failure"]
    BR --> SNAP["Snapshot metrics row count<br/>and max scored_at"]
    SNAP --> ML["Run ml_job<br/>train, score"]
    ML --> MA["ML assertions<br/>metrics plus one row, sane values,<br/>fresh predictions, champion alias"]
    BA --> DQ["Dashboard queries<br/>11 execute, 6 return rows"]
    MA --> DQ
    DQ --> TDN{"ACCEPTANCE_DESTROY=1?"}
    TDN -- yes --> DS["bundle destroy -t dev"]
    TDN -- no --> FIN["Done: bundle stays deployed"]
    DS --> FIN
```

---
## 12. Repository Layout

The repository is a single monorepo. Shared Python code lives in `src/insurance_lakehouse` and is used by both pipelines. `batch` and `streaming` hold the pipeline code and job definitions for each mode. `infra/terraform` holds AWS infrastructure, and `databricks.yml` defines the Databricks resources. `data` contains the generator (`data/sample` is empty), `ml/claim_severity` holds the model code, `monitoring` the health views, `setup` and `governance` the Unity Catalog SQL, `scripts` the `apply_sql.py` helper, `resources` the bundle resources, `tests` the unit and acceptance tests, and `.github/workflows` the CI/CD definitions.

```mermaid
flowchart TD
    R["insurance-lakehouse"] --> D["docs"]
    R --> I["infra/terraform"]
    R --> DB["databricks.yml"]
    R --> SRC["src/insurance_lakehouse"]
    R --> BA["batch"]
    R --> ST["streaming"]
    R --> DA["data"]
    R --> TE["tests"]
    R --> GH[".github/workflows"]
    R --> ML["ml/claim_severity"]
    R --> MO["monitoring"]
    R --> SC["scripts"]
    R --> SE["setup + governance"]
    R --> RE["resources"]
    BA --> BA1["pipelines"]
    BA --> BA2["jobs"]
    ST --> ST1["producer"]
    ST --> ST2["pipelines"]
    ST --> ST3["jobs"]
    DA --> DA1["generator"]
    DA --> DA2["sample"]
```
