Streaming pipeline sources.

| File | Layer |
|---|---|
| `stream_bronze.py` | Bronze: raw Kinesis records with metadata |
| `stream_silver.py` | Silver: parsed and validated events, then watermark and deduplication; failing events go to quarantine |
| `stream_gold.py` | Gold: claim event fact, 5-minute KPIs, fraud alerts |
| `kinesis_probe.py` | One-off connectivity test for the Kinesis connector |

Silver order: validate, then `withWatermark` (10 minutes), then `dropDuplicatesWithinWatermark` on `event_id`.
`event_ts` must not be more than 5 minutes ahead of the clock. The deduplication may drop events older than the
watermark, so late-event handling is unverified; see the reconciliation steps in `docs/TESTING.md`.

Known behavior of `stream_gold.py`:
- `REPEATED_FNOL_24H` emits one alert for every FNOL from the third in a 24 hour window onward, so a burst of N FNOLs on one policy produces N-2 alerts. The thresholds (3 events, 24 hours, 4x the coverage average, speed 120) are constants in the SQL.
- `mart_realtime_claims_5min` is a triggered-run table, so the newest 5-minute window stays open until a later event moves the watermark past it.
- `fraud_alerts` is recomputed on each update from `fact_claim_event`, the Silver telematics events and the batch `dim_policy` and `fact_claim`.
- Stream names, the `kinesis_reader` credential and the region come from the pipeline configuration in `resources/stream_pipeline.yml`; `kinesis_probe.py` is dev only.
