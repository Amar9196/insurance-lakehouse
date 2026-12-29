"""Streaming Gold: event fact, real-time KPIs and fraud alerts.

* fact_claim_event          append-only claim lifecycle events
* mart_realtime_claims_5min claim counts and amounts per 5 minute event-time window
* fraud_alerts              rule based alerts, recomputed on every pipeline update from the
                            event fact, the telematics events and the batch history
"""

import dlt
from pyspark.sql import functions as F

CATALOG = spark.conf.get("catalog_name")  # noqa: F821 (provided by the pipeline runtime)


@dlt.table(
    name=f"{CATALOG}.gold.fact_claim_event",
    comment="Claim lifecycle events from the stream.",
    table_properties={"quality": "gold"},
)
def fact_claim_event():
    return spark.readStream.table(f"{CATALOG}.silver.claim_events").select(  # noqa: F821
        "event_id", "claim_id", "policy_id", "event_type", "amount", "event_ts",
        F.to_date("event_ts").alias("event_date"),
        F.col("approximateArrivalTimestamp").alias("arrived_at"),
    )


def _five_minute_agg(events):
    return events.groupBy(F.window("event_ts", "5 minutes").alias("w")).agg(
        F.sum(F.when(F.col("event_type") == "FNOL", 1).otherwise(0)).alias("claims_opened"),
        F.sum(F.when(F.col("event_type") == "FNOL", F.col("amount")).otherwise(0)).alias(
            "amount_opened"
        ),
        F.sum(F.when(F.col("event_type") == "APPROVED", 1).otherwise(0)).alias("claims_approved"),
        F.sum(F.when(F.col("event_type") == "REJECTED", 1).otherwise(0)).alias("claims_rejected"),
        F.sum(F.when(F.col("event_type") == "PAID", 1).otherwise(0)).alias("claims_paid"),
        F.count("*").alias("events"),
    ).select(
        F.col("w.start").alias("window_start"),
        F.col("w.end").alias("window_end"),
        "claims_opened", "amount_opened", "claims_approved", "claims_rejected", "claims_paid",
        "events",
    )


@dlt.table(
    name=f"{CATALOG}.gold.mart_realtime_claims_5min",
    comment="Claim events per 5 minute window. A window is final once the 10 minute watermark "
    "passes, so events later than that are in fact_claim_event but not in this table.",
    table_properties={"quality": "gold"},
)
def mart_realtime_claims_5min():
    events = (
        spark.readStream.table(f"{CATALOG}.silver.claim_events")  # noqa: F821
        .withWatermark("event_ts", "10 minutes")
    )
    return _five_minute_agg(events)


@dlt.table(
    name=f"{CATALOG}.gold.fraud_alerts",
    comment="Fraud rule hits: repeated FNOL, large claim versus coverage average, telematics "
    "anomaly.",
    table_properties={"quality": "gold"},
)
def fraud_alerts():
    return spark.sql(  # noqa: F821
        f"""
        WITH repeated AS (
          SELECT policy_id, claim_id, event_ts,
                 'REPEATED_FNOL_24H' AS rule, 'HIGH' AS severity,
                 concat('FNOL events on the policy in 24h: ', n) AS detail
          FROM (
            SELECT policy_id, claim_id, event_ts,
                   count(*) OVER (PARTITION BY policy_id ORDER BY unix_timestamp(event_ts)
                                  RANGE BETWEEN 86400 PRECEDING AND CURRENT ROW) AS n
            FROM {CATALOG}.gold.fact_claim_event WHERE event_type = 'FNOL'
          ) WHERE n >= 3
        ),
        coverage_avg AS (
          SELECT coverage_code, avg(claim_amount) AS avg_amount
          FROM {CATALOG}.gold.fact_claim GROUP BY coverage_code
        ),
        current_policy AS (
          SELECT policy_id, coverage_code FROM {CATALOG}.gold.dim_policy WHERE is_current
        ),
        large AS (
          SELECT e.policy_id, e.claim_id, e.event_ts,
                 'LARGE_CLAIM_VS_COVERAGE_AVG' AS rule, 'MEDIUM' AS severity,
                 concat('Amount ', round(e.amount, 2), ' vs coverage average ',
                        round(c.avg_amount, 2)) AS detail
          FROM {CATALOG}.gold.fact_claim_event e
          JOIN current_policy p ON p.policy_id = e.policy_id
          JOIN coverage_avg c ON c.coverage_code = p.coverage_code
          WHERE e.event_type = 'FNOL' AND e.amount > 4 * c.avg_amount
        ),
        telematics AS (
          SELECT policy_id, CAST(NULL AS STRING) AS claim_id, event_ts,
                 'TELEMATICS_ANOMALY' AS rule, 'LOW' AS severity,
                 concat('Speed ', speed, ' with hard braking') AS detail
          FROM {CATALOG}.silver.telematics_events
          WHERE speed >= 120 AND hard_brake
        ),
        alerts AS (
          SELECT * FROM repeated UNION ALL SELECT * FROM large UNION ALL SELECT * FROM telematics
        )
        SELECT sha2(concat_ws('|', policy_id, coalesce(claim_id, ''), rule,
                              cast(event_ts AS STRING)), 256) AS alert_id,
               policy_id, claim_id, rule, severity, detail, event_ts,
               current_timestamp() AS detected_at
        FROM alerts
        """
    )
