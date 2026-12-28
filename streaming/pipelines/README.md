Streaming pipeline sources.

| File | Layer |
|---|---|
| `stream_bronze.py` | Bronze: raw Kinesis records with metadata |
| `stream_silver.py` | Silver: parsed, validated, deduplicated events, plus quarantine |
| `stream_gold.py` | Gold: claim event fact, 5-minute KPIs, fraud alerts |
| `kinesis_probe.py` | One-off connectivity test for the Kinesis connector |
