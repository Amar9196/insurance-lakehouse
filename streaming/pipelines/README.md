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
