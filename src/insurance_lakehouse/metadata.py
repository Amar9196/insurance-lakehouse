"""Ingestion metadata helpers shared by batch and streaming Bronze layers."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def add_ingest_metadata(df: DataFrame, batch_id: str) -> DataFrame:
    """Add audit columns used for lineage and reprocessing."""
    return (
        df.withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_batch_id", F.lit(batch_id))
    )
