# Insurance Lakehouse Platform: Technical Design

Personal auto insurance lakehouse on Databricks and AWS, with batch and streaming pipelines.
All diagrams are Mermaid and render natively on GitHub.

---

## 1. End-to-End Architecture

The platform has two ingestion paths into one governed lakehouse. Batch files are generated from open datasets, land in S3, and are loaded with Auto Loader. Claim and telematics events are published to Kinesis and read with Structured Streaming. Both paths feed the same Bronze, Silver, and Gold layers in Unity Catalog, which store their data on S3 through an IAM role. A SQL warehouse serves the Gold layer to the AI/BI dashboard.

```mermaid
flowchart LR
    subgraph SRC["Data Sources"]
        A1["Open datasets<br/>+ Faker generator"]
        A2["Event producer<br/>claims + telematics"]
    end

    subgraph AWS["AWS (us-east-1)"]
        B1[("S3 Landing<br/>batch files")]
        B2["Kinesis Data Streams"]
        B3[("S3 Lake<br/>UC storage + checkpoints")]
        B4["IAM Role"]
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

The batch pipeline runs daily as one Lakeflow Job. Auto Loader ingests new files into Bronze with audit metadata. Silver applies quality checks: valid rows are cleansed and deduplicated, and invalid rows go to a quarantine table. Gold builds SCD Type 2 dimensions for customers and policies, loads the claim, payment, and premium facts, and refreshes the KPI marts (loss ratio, claim frequency, claim severity). Reconciliation checks run at the end, and all quality results are stored in `ops.dq_results`.

```mermaid
flowchart TD
    S["Daily job trigger"] --> G["Generate and land files<br/>in S3"]
    G --> I["Auto Loader ingest"]
    I --> BR[("Bronze<br/>raw + metadata")]
    BR --> V{"Quality checks"}
    V -- pass --> SI[("Silver<br/>clean, deduplicated")]
    V -- fail --> Q[("Quarantine")]
    SI --> D1["SCD2 dimensions<br/>customer, policy"]
    SI --> D2["Facts<br/>claim, payment, premium"]
    D1 --> M["KPI marts<br/>loss ratio, frequency, severity"]
    D2 --> M
    M --> DQ["Reconciliation checks"]
    DQ --> R["Dashboard refresh"]
    V -.results.-> OPS[("ops.dq_results")]
    DQ -.results.-> OPS
```

---

## 3. Streaming Pipeline Flow

The streaming pipeline processes claim and telematics events within minutes of arrival. Raw events are stored unchanged in Bronze. Silver parses them against a fixed schema, applies a 10-minute watermark to handle late events, and removes duplicates by `event_id`. Gold then does three things: appends events to `fact_claim_event`, computes 5-minute window KPIs, and evaluates fraud rules. The fraud rules compare incoming events with batch claim history. They are materialized views that are recomputed on every pipeline update, so alerts are deterministic and never duplicated. The 5-minute KPI windows close once the watermark passes. Events later than the watermark are kept in `fact_claim_event` but not counted in the window table.

```mermaid
flowchart TD
    P["Event producer"] --> K["Kinesis<br/>claim-events, telematics-events"]
    K --> RS["Structured Streaming read"]
    RS --> BR[("Bronze stream<br/>raw payload + shard metadata")]
    BR --> PA["Parse + enforce schema"]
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

Data is organized in Unity Catalog under the catalog `insurance_dev`. Bronze holds raw append-only data, Silver holds cleansed and conformed entities, and Gold holds the dimensional model and marts. The `ops` schema stores data quality results, audit records, and quarantined rows, and `ref` holds lookup data. Data engineers have read and write access. Analysts have read access to Gold only, with PII columns masked.

```mermaid
flowchart LR
    subgraph UC["Unity Catalog: insurance_dev"]
        direction LR
        BZ[("bronze<br/>raw, append-only")]
        SV[("silver<br/>cleansed, conformed")]
        GD[("gold<br/>dimensional + marts")]
        OP[("ops<br/>DQ, audit, quarantine")]
        RF[("ref<br/>lookups")]
    end
    BZ --> SV --> GD
    SV -.-> OP
    RF --> SV

    DE(["data_engineer"]) -- "read / write" --> UC
    AN(["analyst"]) -- "read, PII masked" --> GD
```

---

## 5. Gold Data Model

Gold uses a star schema. Customer and policy dimensions are SCD Type 2, so each change creates a new row with `valid_from`, `valid_to`, and `is_current`. This lets claims and premiums be analyzed against the customer and policy attributes that were true at the time. Claim, payment, and premium are the main facts, and `fact_claim_event` holds the streaming event history for each claim. Only key columns are shown in the diagram.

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
        date valid_from
        date valid_to
        boolean is_current
    }
    DIM_POLICY {
        string policy_key PK
        string policy_id
        date valid_from
        date valid_to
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
        decimal premium
    }
```

---

## 6. AWS and Databricks Integration

Terraform provisions the AWS resources: two S3 buckets, Kinesis streams, an IAM role, and budget alerts. The IAM role trusts Databricks through an external ID and is registered in Unity Catalog as a storage credential. External locations on that credential give Databricks governed access to both buckets without long-lived access keys. The event producer reads its configuration from Secrets Manager and publishes to Kinesis.

```mermaid
flowchart LR
    TF["Terraform"] --> S3A[("S3 Landing")]
    TF --> S3B[("S3 Lake")]
    TF --> KN["Kinesis"]
    TF --> IAM["IAM Role<br/>external ID trust"]
    TF --> BUD["AWS Budgets"]

    IAM --> SC["UC Storage Credential"]
    SC --> EL["UC External Locations"]
    EL --> S3A
    EL --> S3B
    KN --> DB["Databricks compute"]
    SEC["Secrets Manager"] --> PROD["Event producer"]
    PROD --> KN
```

---

## 7. CI/CD Flow

Every change goes through a pull request. GitHub Actions runs lint, unit tests, Databricks bundle validation, and a Terraform plan. If any check fails, the change goes back to the branch. After merge to main, the bundle is deployed to the development target, which creates or updates the jobs, pipelines, and dashboard. Terraform apply is a separate manual step that needs approval.

```mermaid
flowchart LR
    DEV["Developer"] --> BR["Feature branch"]
    BR --> PR["Pull request"]
    PR --> L["ruff lint"]
    PR --> T["pytest"]
    PR --> BV["bundle validate"]
    PR --> TP["terraform plan"]
    L --> OK{"All pass?"}
    T --> OK
    BV --> OK
    TP --> OK
    OK -- yes --> MG["Merge to main"]
    OK -- no --> BR
    MG --> DP["bundle deploy<br/>dev target"]
    MG --> TA["terraform apply<br/>(manual approval)"]
    DP --> JOBS["Jobs + Pipelines + Dashboard"]
```

---

## 8. Job Orchestration

Two jobs run the platform. The batch job runs daily and executes seven tasks in order, from landing files to refreshing the dashboard. The streaming job runs the Bronze, Silver, and Gold stream stages. It uses `availableNow` triggers for scheduled runs and continuous mode for live demonstrations. The streaming fraud rules depend on batch-produced claim history, which links the two jobs.

```mermaid
flowchart LR
    subgraph JB["Batch Job (daily)"]
        direction LR
        b1["land"] --> b2["bronze"] --> b3["silver"] --> b4["gold"] --> b5["marts"] --> b6["dq check"] --> b7["dashboard"]
    end
    subgraph JS["Streaming Job"]
        direction LR
        s1["bronze stream"] --> s2["silver stream"] --> s3["gold stream"]
    end
    JB -. "provides history for fraud rules" .-> JS
```

---

## 9. Repository Layout

The repository is a single monorepo. Shared Python code lives in `src/insurance_lakehouse` and is used by both pipelines. `batch` and `streaming` hold the pipeline code and job definitions for each mode. `infra/terraform` holds AWS infrastructure, and `databricks.yml` defines the Databricks resources. `data` contains the generator and small sample files, `tests` holds unit tests, and `.github/workflows` holds the CI/CD definitions.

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
    BA --> BA1["pipelines"]
    BA --> BA2["jobs"]
    ST --> ST1["producer"]
    ST --> ST2["pipelines"]
    ST --> ST3["jobs"]
    DA --> DA1["generator"]
    DA --> DA2["sample"]
```
