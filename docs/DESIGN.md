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

The batch pipeline runs daily as one Lakeflow Job. Auto Loader ingests new files into Bronze with audit metadata. Silver applies quality checks: rows are validated first, then valid rows are cleansed and deduplicated, and invalid rows go to a quarantine table. Gold builds SCD Type 2 dimensions for customers and policies, loads the claim, payment, and premium facts, and refreshes the KPI marts (loss ratio, claim frequency, claim severity). Claims whose policy did not resolve appear under `UNKNOWN`; the loss ratio mart excludes REJECTED claims, the other two count all reported claims. Quality checks (SCD continuity, non-empty tables, quarantine share) run at the end, and gold quality results are stored in `ops.dq_gold_checks`. A final gate task fails the job if any ERROR-severity check failed. The files in S3 are generated and uploaded outside the job.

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

The streaming pipeline processes claim and telematics events within minutes of arrival. Raw events are stored unchanged in Bronze. Silver parses them against a fixed schema and validates them (events that fail a rule, including an `event_ts` more than 5 minutes in the future, go to quarantine tables). The valid events then get a 10-minute watermark and are deduplicated by `event_id`. Gold then does three things: appends events to `fact_claim_event`, computes 5-minute window KPIs, and evaluates fraud rules. Of the three fraud rules only one, a claim far above the coverage average, uses batch history (`fact_claim`); the repeated-FNOL rule reads `fact_claim_event` and the telematics rule reads Silver. They are materialized views that are recomputed on every pipeline update, so alerts are deterministic and never duplicated. The 5-minute KPI windows close once the watermark passes. Events later than the watermark are not counted in the window table. The deduplication step may also drop events older than the watermark, so whether such late events still reach `fact_claim_event` is not verified. After a real run, reconcile Bronze against Silver and quarantine (steps in `docs/TESTING.md`).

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

Every change goes through a pull request. GitHub Actions runs lint, unit tests, Terraform `fmt -check`, `init` and `validate`, and Databricks `bundle validate` for the dev and prod targets (the bundle job skips until the repository has Databricks credentials). There is no `terraform plan` and no Terraform apply workflow; both are run by hand. If any check fails, the change goes back to the branch. After merge to main, the bundle is deployed to the development target, which creates or updates the jobs, pipelines, and dashboard. The prod target is deployed only by the manually started `Deploy (prod)` workflow, which needs approval in the `prod` GitHub environment and does not run any pipeline.

```mermaid
flowchart LR
    DEV["Developer"] --> BR["Feature branch"]
    BR --> PR["Pull request"]
    PR --> L["ruff lint"]
    PR --> T["pytest"]
    PR --> BV["bundle validate"]
        PR --> TP["terraform fmt + validate"]
    L --> OK{"All pass?"}
    T --> OK
    BV --> OK
    TP --> OK
    OK -- yes --> MG["Merge to main"]
    OK -- no --> BR
    MG --> DP["bundle deploy<br/>dev target"]
    MG --> PD["Deploy (prod)<br/>manual approval"]
    DP --> JOBS["Jobs + Pipelines + Dashboard"]
```

---

## 8. Job Orchestration

Three jobs run the platform. The batch job executes four tasks in order: bronze, silver, gold, and the data quality gate. The KPI marts are built inside the gold pipeline. Landing files and refreshing the dashboard are not job tasks. The streaming job is a single triggered task that updates the streaming pipeline (Bronze, Silver and Gold stream stages) every 15 minutes. The ML job trains and scores the claim severity model. All schedules are paused by default. The large-claim fraud rule depends on batch-produced claim history, which links the streaming and batch jobs.

```mermaid
flowchart LR
    subgraph subgraph JB["Batch Job"]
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

The ML job (`resources/ml_job.yml`) has two tasks. `train` (`ml/claim_severity/train.py`) fits a gradient boosting model on log claim amount, measures 5-fold cross-validated MAE, and compares it with a baseline that predicts the geometric mean. It registers the model in Unity Catalog and writes the evaluation, including a `promoted` flag, to `ml.claim_severity_metrics`. The new version gets the `champion` alias only if it beats the baseline and either no champion exists, its cross-validated MAE is strictly lower than the champion's re-scored on the same folds with today's data, or the champion was trained with identical settings (then it is refreshed on newer data). The dashboard shows the newest row that was not rejected. `score` loads the champion and writes `gold.claim_severity_predictions`.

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

## 10. Repository Layout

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
