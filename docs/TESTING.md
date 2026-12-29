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

## Acceptance tests

Acceptance tests (marker `acceptance`) need a deployed Databricks dev target and are a separate
deliverable from the unit suite. They are not part of the default `pytest` run. Unit test
docstrings that mention them refer to that tier.

## Coverage figure

The report only lists importable modules. `kinesis_probe.py`, `train.py` and `score.py` cannot be
imported without a live workspace, so coverage never sees them and the total does not include them.
Last local run (Java 17, pyspark): 99% over 641 statements, 207 passed, 2 skipped (terraform).
