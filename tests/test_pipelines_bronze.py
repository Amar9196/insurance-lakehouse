"""Tests for batch/pipelines/bronze_ingest.py.

The Auto Loader source (`cloudFiles`) only exists in the Lakeflow runtime. `_load` is run against
a recording stand-in for `spark.readStream`, which checks the options and path it builds. The
actual file ingestion is covered by the acceptance tests (bronze row counts).
"""
import pytest

pytestmark = pytest.mark.spark

ROOT = "/Volumes/insurance_dev/bronze/landing_vol"


@pytest.fixture(scope="module")
def bronze(load_pipeline, spark):
    return load_pipeline("batch/pipelines/bronze_ingest.py", {"landing_root": ROOT})


def test_entities(bronze):
    assert bronze.ENTITIES == [
        "agents", "coverages", "customers", "vehicles", "policies", "claims", "claim_payments",
    ]


def test_landing_root_comes_from_conf(bronze):
    assert bronze.LANDING_ROOT == ROOT


def test_one_table_per_entity_with_change_data_feed(bronze):
    assert set(bronze.dlt.tables) == set(bronze.ENTITIES)
    for e, t in bronze.dlt.tables.items():
        assert t["table_properties"] == {"quality": "bronze", "delta.enableChangeDataFeed": "true"}
        assert e in t["comment"]


def test_load_builds_auto_loader_stream_for_the_entity_folder(bronze):
    stream = bronze.spark.readStream
    stream.calls.clear()
    bronze.dlt.tables["claims"]["fn"]()
    assert stream.args_of("format") == [("cloudFiles",)]
    options = dict(stream.args_of("option"))
    assert options == {
        "cloudFiles.format": "csv",
        "header": "true",
        "cloudFiles.inferColumnTypes": "false",
        "cloudFiles.schemaEvolutionMode": "addNewColumns",
    }
    assert stream.args_of("load") == [(f"{ROOT}/claims",)]
    added = [a[0] for a in stream.args_of("withColumn")]
    assert added == ["_ingest_ts", "_source_file", "_ingest_date"]
