# Insurance Lakehouse Platform

Personal auto insurance lakehouse on Databricks and AWS with batch and streaming pipelines.

- Design: [docs/DESIGN.md](docs/DESIGN.md)
- Batch: `batch/` (Auto Loader, Bronze/Silver/Gold, SCD Type 2, KPI marts)
- Streaming: `streaming/` (Kinesis, Structured Streaming, fraud rules)
- Infrastructure: `infra/terraform/` (S3, Kinesis, IAM, Budgets)
- Deployment: `databricks.yml` (Databricks Asset Bundle)

## Getting started

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
ruff check . && pytest
```

Generate synthetic batch data:

```bash
python data/generator/generate.py --out data/generated --days 30 --customers 5000
```

AWS infrastructure:

```bash
cd infra/terraform
cp example.tfvars terraform.tfvars   # fill in values
terraform init && terraform plan
```

Load data into Databricks (after running `setup/01_unity_catalog.sql`):

```bash
data/generator/upload_to_volume.sh data/generated insurance_dev
```

Run the batch job (Bronze, Silver, Gold, quality gate):

```bash
databricks bundle deploy -t dev
databricks bundle run batch_job -t dev
```

The bundle also deploys the KPI dashboard (`dashboards/insurance_kpis.lvdash.json`).

Databricks bundle:

```bash
databricks auth login --host https://<your-workspace>.cloud.databricks.com
databricks bundle validate -t dev
databricks bundle deploy -t dev
```
