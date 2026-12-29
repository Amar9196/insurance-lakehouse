import pytest

pytestmark = pytest.mark.spark


def test_add_ingest_metadata(spark):
    from pyspark.sql import functions as F

    from insurance_lakehouse.metadata import add_ingest_metadata

    df = spark.createDataFrame([("a", "/v/claims/f.csv")], "id string, path string")
    df = df.withColumn("_metadata", F.struct(F.col("path").alias("file_path"))).drop("path")
    out = add_ingest_metadata(df, "batch-1").collect()[0]
    assert out["_source_file"] == "/v/claims/f.csv"
    assert out["_batch_id"] == "batch-1"
    assert out["_ingest_ts"] is not None
