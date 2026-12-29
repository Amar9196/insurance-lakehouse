"""Streaming Silver: parsed, validated and deduplicated events.

For each event stream:
  * `<catalog>.silver.<name>`            events that pass all quality rules
  * `<catalog>.ops.quarantine_<name>`    events that fail a rule, with the failed rule names

Quality rules run first on every parsed row. Only rows that pass all rules are watermarked and
deduplicated (one row per `event_id` within a 10 minute event-time watermark), so a malformed
event can neither advance the watermark nor collapse into another malformed event. Quarantine
reads the parsed rows before any deduplication and keeps every failing row.
`event_ts_not_future` rejects events more than MAX_FUTURE_SECONDS (5 minutes, half the watermark)
ahead of the current time, so one far-future timestamp cannot push the watermark forward and make
later normal events count as late.
"""

import dlt
from pyspark.sql import functions as F

CATALOG = spark.conf.get("catalog_name")  # noqa: F821 (provided by the pipeline runtime)
WATERMARK = "10 minutes"
MAX_FUTURE_SECONDS = 300
EVENT_TS_NOT_FUTURE = (
    f"unix_timestamp(event_ts) <= unix_timestamp(current_timestamp()) + {MAX_FUTURE_SECONDS}"
)

EVENTS = {
    "claim_events": {
        "schema": (
            "event_id STRING, claim_id STRING, policy_id STRING, event_type STRING, "
            "amount DOUBLE, event_ts STRING"
        ),
        "cols": {
            "event_id": "trim(event_id)",
            "claim_id": "trim(claim_id)",
            "policy_id": "trim(policy_id)",
            "event_type": "upper(trim(event_type))",
            "amount": "try_cast(amount AS DECIMAL(12,2))",
            "event_ts": "try_cast(event_ts AS TIMESTAMP)",
        },
        "rules": {
            "event_id_present": "event_id IS NOT NULL AND event_id <> ''",
            "claim_id_present": "claim_id IS NOT NULL AND claim_id <> ''",
            "policy_id_present": "policy_id IS NOT NULL AND policy_id <> ''",
            "event_type_valid": "event_type IN ('FNOL','UPDATED','APPROVED','REJECTED','PAID')",
            "amount_positive": "amount > 0",
            "event_ts_present": "event_ts IS NOT NULL",
            "event_ts_not_future": EVENT_TS_NOT_FUTURE,
        },
    },
    "telematics_events": {
        "schema": (
            "event_id STRING, policy_id STRING, vehicle_id STRING, speed DOUBLE, "
            "hard_brake BOOLEAN, latitude DOUBLE, longitude DOUBLE, event_ts STRING"
        ),
        "cols": {
            "event_id": "trim(event_id)",
            "policy_id": "trim(policy_id)",
            "vehicle_id": "trim(vehicle_id)",
            "speed": "speed",
            "hard_brake": "hard_brake",
            "latitude": "latitude",
            "longitude": "longitude",
            "event_ts": "try_cast(event_ts AS TIMESTAMP)",
        },
        "rules": {
            "event_id_present": "event_id IS NOT NULL AND event_id <> ''",
            "policy_id_present": "policy_id IS NOT NULL AND policy_id <> ''",
            "vehicle_id_present": "vehicle_id IS NOT NULL AND vehicle_id <> ''",
            "speed_plausible": "speed BETWEEN 0 AND 250",
            "location_valid": "latitude BETWEEN -90 AND 90 AND longitude BETWEEN -180 AND 180",
            "event_ts_present": "event_ts IS NOT NULL",
            "event_ts_not_future": EVENT_TS_NOT_FUTURE,
        },
    },
}

KEPT = [
    "stream", "shardId", "partitionKey", "sequenceNumber", "approximateArrivalTimestamp",
    "_ingest_ts",
]


def _safe(expr: str) -> str:
    return f"coalesce({expr}, false)"


def _parse(df, name: str):
    cfg = EVENTS[name]
    parsed = df.withColumn("_e", F.from_json("payload", cfg["schema"])).select(
        "payload", *KEPT, "_e.*"
    )
    cols = [F.expr(e).alias(c) for c, e in cfg["cols"].items()]
    return parsed.select(*cols, "payload", *KEPT)


def _parsed(name: str):
    return _parse(spark.readStream.table(f"{CATALOG}.bronze.stream_{name}"), name)  # noqa: F821


def _passes_expr(rules: dict):
    return F.expr(" AND ".join(f"({r})" for r in rules.values()))


def _failed_rules_col(rules: dict):
    return F.filter(
        F.array(*[F.when(~F.expr(r), F.lit(n)) for n, r in rules.items()]),
        lambda x: x.isNotNull(),
    )


def _define(name: str) -> None:
    cfg = EVENTS[name]
    rules = {n: _safe(e) for n, e in cfg["rules"].items()}

    @dlt.table(
        name=f"{CATALOG}.silver.{name}",
        comment=f"Validated and deduplicated {name}.",
        table_properties={"quality": "silver"},
    )
    # The explicit filter in the query is the real gate. The expectation repeats the rules so the
    # pipeline UI shows a per-rule metric; with the filter first, its drop counts stay near zero.
    @dlt.expect_all_or_drop(rules)
    def _silver():
        passes = _passes_expr(rules)
        return (
            _parsed(name)
            .filter(passes)
            .withWatermark("event_ts", WATERMARK)
            .dropDuplicatesWithinWatermark(["event_id"])
            .drop("payload")
        )

    @dlt.table(
        name=f"{CATALOG}.ops.quarantine_{name}",
        comment=f"{name} that failed at least one silver quality rule.",
        table_properties={"quality": "quarantine"},
    )
    def _quarantine():
        failed = _failed_rules_col(rules)
        return _parsed(name).withColumn("_failed_rules", failed).filter(F.size("_failed_rules") > 0)


for _name in EVENTS:
    _define(_name)
