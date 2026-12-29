"""Connectivity test: read the claim stream from Kinesis with a Unity Catalog service credential
and write what arrives to a Delta table. Run once to confirm the connector works on serverless.

Dev only by design: the catalog, region, stream and credential names below are for the dev setup
in docs/AWS_SETUP.md. Edit them before using the probe on another environment."""

STREAM = "claim-events"
CREDENTIAL = "kinesis_reader"
TARGET = "insurance_dev.ops.kinesis_probe"
CHECKPOINT = "/Volumes/insurance_dev/ops/checkpoints/kinesis_probe"

df = (
    spark.readStream.format("kinesis")  # noqa: F821
    .option("streamName", STREAM)
    .option("region", "us-east-1")
    .option("initialPosition", "earliest")
    .option("serviceCredential", CREDENTIAL)
    .load()
)

query = (
    df.selectExpr(
        "partitionKey", "sequenceNumber", "approximateArrivalTimestamp",
        "cast(data AS STRING) AS payload",
    )
    .writeStream.option("checkpointLocation", CHECKPOINT)
    .trigger(availableNow=True)
    .toTable(TARGET)
)
query.awaitTermination()
print("probe finished")
