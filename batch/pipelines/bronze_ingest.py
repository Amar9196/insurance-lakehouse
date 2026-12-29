"""Bronze layer: incremental ingestion of raw batch files with Auto Loader.

One streaming table per entity. All columns are kept as strings so that no
source record is lost to a type mismatch. Typing and validation happen in Silver.
Auto Loader runs with schema evolution `addNewColumns`: a new source column arrives as a new Bronze
column, which Silver ignores because it selects fixed columns. Nothing in the pipelines reads
`_rescued_data`; whether it is populated in this mode has not been verified on a real run.

Pipeline configuration:
    landing_root  Root path of the landing volume, for example
                  /Volumes/insurance_dev/bronze/landing_vol
"""

import dlt
from pyspark.sql import functions as F

ENTITIES = [
    "agents",
    "coverages",
    "customers",
    "vehicles",
    "policies",
    "claims",
    "claim_payments",
]

LANDING_ROOT = spark.conf.get("landing_root")  # noqa: F821 (provided by the pipeline runtime)


def _bronze_table(entity: str) -> None:
    @dlt.table(
        name=entity,
        comment=f"Raw {entity} files ingested with Auto Loader. Append-only.",
        table_properties={"quality": "bronze", "delta.enableChangeDataFeed": "true"},
    )
    def _load():
        return (
            spark.readStream.format("cloudFiles")  # noqa: F821
            .option("cloudFiles.format", "csv")
            .option("header", "true")
            .option("cloudFiles.inferColumnTypes", "false")
            .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
            .load(f"{LANDING_ROOT}/{entity}")
            .withColumn("_ingest_ts", F.current_timestamp())
            .withColumn("_source_file", F.col("_metadata.file_path"))
            .withColumn(
                "_ingest_date",
                F.to_date(F.regexp_extract("_metadata.file_path", r"ingest_date=([0-9-]+)", 1)),
            )
        )


for _entity in ENTITIES:
    _bronze_table(_entity)
