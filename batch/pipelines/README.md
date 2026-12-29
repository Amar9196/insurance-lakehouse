Batch pipeline sources.

| File | Layer | Status |
|---|---|---|
| `bronze_ingest.py` | Bronze (Auto Loader) | Done |
| `silver_transform.py` | Silver and quarantine | Done |
| `gold_dimensions.py` | Gold SCD2 dimensions (AUTO CDC) | Done |
| `gold_facts.py` | Gold claim, payment and premium facts | Done |
| `gold_marts.py` | Gold KPI marts | Done |
| `gold_quality.py` | Data quality checks into `ops.dq_gold_checks` | Done |
