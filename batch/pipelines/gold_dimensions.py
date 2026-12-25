"""Gold dimensions.

* dim_customer, dim_policy: SCD Type 2. AUTO CDC builds the history from the Silver
  change records, and a materialized view exposes it with valid_from, valid_to,
  is_current and a surrogate key.
* dim_vehicle, dim_agent, dim_coverage, dim_date: plain dimensions.

Pipeline configuration:
    catalog_name  Unity Catalog catalog that holds the silver and gold schemas
"""

import dlt

CATALOG = spark.conf.get("catalog_name")  # noqa: F821 (provided by the pipeline runtime)
AUDIT_COLS = ["_ingest_ts", "_source_file", "_ingest_date"]


def _scd2_dimension(entity: str, key: str, silver_table: str, name: str) -> None:
    """Create <name>_scd2 (AUTO CDC) and the <name> view with friendly SCD columns."""

    @dlt.view(name=f"{name}_changes")
    def _changes():
        return spark.readStream.table(f"{CATALOG}.silver.{silver_table}")  # noqa: F821

    dlt.create_streaming_table(
        name=f"{name}_scd2",
        comment=f"SCD Type 2 history of {entity}, maintained by AUTO CDC.",
        table_properties={"quality": "gold"},
    )
    dlt.create_auto_cdc_flow(
        target=f"{name}_scd2",
        source=f"{name}_changes",
        keys=[key],
        sequence_by="updated_at",
        stored_as_scd_type=2,
        except_column_list=AUDIT_COLS,
        track_history_except_column_list=["updated_at"],
    )

    @dlt.table(
        name=name,
        comment=f"{entity} dimension with valid_from, valid_to and is_current.",
        table_properties={"quality": "gold"},
    )
    def _dimension():
        return spark.sql(  # noqa: F821
            f"""
            SELECT
              sha2(concat_ws('|', {key}, cast(`__START_AT` AS STRING)), 256) AS {entity}_key,
              * EXCEPT (`__START_AT`, `__END_AT`),
              `__START_AT` AS valid_from,
              `__END_AT`   AS valid_to,
              `__END_AT` IS NULL AS is_current
            FROM {name}_scd2
            """
        )


_scd2_dimension("customer", "customer_id", "customers", "dim_customer")
_scd2_dimension("policy", "policy_id", "policies", "dim_policy")


@dlt.table(name="dim_vehicle", comment="Vehicle dimension.", table_properties={"quality": "gold"})
def dim_vehicle():
    return spark.sql(  # noqa: F821
        f"""
        SELECT vehicle_id, customer_id, vin, make, model, year, vehicle_value
        FROM {CATALOG}.silver.vehicles
        """
    )


@dlt.table(name="dim_agent", comment="Agent dimension.", table_properties={"quality": "gold"})
def dim_agent():
    return spark.sql(  # noqa: F821
        f"SELECT agent_id, name, region, state FROM {CATALOG}.silver.agents"
    )


@dlt.table(
    name="dim_coverage", comment="Coverage dimension.", table_properties={"quality": "gold"}
)
def dim_coverage():
    return spark.sql(  # noqa: F821
        f"SELECT coverage_code, coverage_name, base_rate FROM {CATALOG}.silver.coverages"
    )


@dlt.table(name="dim_date", comment="Calendar dimension.", table_properties={"quality": "gold"})
def dim_date():
    return spark.sql(  # noqa: F821
        """
        SELECT
          cast(date_format(d, 'yyyyMMdd') AS INT) AS date_key,
          d AS date,
          year(d) AS year,
          quarter(d) AS quarter,
          month(d) AS month,
          date_format(d, 'MMMM') AS month_name,
          day(d) AS day,
          dayofweek(d) AS day_of_week,
          dayofweek(d) IN (1, 7) AS is_weekend
        FROM (SELECT explode(sequence(DATE'2023-01-01', DATE'2027-12-31', INTERVAL 1 DAY)) AS d)
        """
    )
