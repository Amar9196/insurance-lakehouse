"""Streaming Bronze: raw Kinesis records stored unchanged with Kinesis metadata.

Pipeline configuration:
    catalog_name        Unity Catalog catalog
    kinesis_credential  Unity Catalog service credential with read access to the streams
    aws_region          AWS region of the streams
"""

import dlt
from pyspark.sql import functions as F

CATALOG = spark.conf.get("catalog_name")  # noqa: F821 (provided by the pipeline runtime)
CREDENTIAL = spark.conf.get("kinesis_credential")  # noqa: F821
REGION = spark.conf.get("aws_region")  # noqa: F821

STREAMS = {"claim-events": "claim_events", "telematics-events": "telematics_events"}


def _bronze(stream: str, name: str) -> None:
    @dlt.table(
        name=f"{CATALOG}.bronze.stream_{name}",
        comment=f"Raw records from the Kinesis stream {stream}. Append-only.",
        table_properties={"quality": "bronze"},
    )
    def _load():
        return (
            spark.readStream.format("kinesis")  # noqa: F821
            .option("streamName", stream)
            .option("region", REGION)
            .option("initialPosition", "earliest")
            .option("serviceCredential", CREDENTIAL)
            .load()
            .select(
                F.col("data").cast("string").alias("payload"),
                "stream",
                "shardId",
                "partitionKey",
                "sequenceNumber",
                "approximateArrivalTimestamp",
                F.current_timestamp().alias("_ingest_ts"),
            )
        )


for _stream, _name in STREAMS.items():
    _bronze(_stream, _name)
