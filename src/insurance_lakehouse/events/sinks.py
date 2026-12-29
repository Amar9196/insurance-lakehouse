"""Destinations for generated events."""

from __future__ import annotations

import json
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

from insurance_lakehouse.events.generator import RAW_KEY, Event


def encode(payload: dict) -> str:
    return payload[RAW_KEY] if RAW_KEY in payload else json.dumps(payload)


KINESIS_BATCH_LIMIT = 500


class KinesisSink:
    """Sends events to Kinesis Data Streams with PutRecords, retrying failed records once.

    A PutRecords call that raises counts its whole chunk as failed after one retry.
    """

    def __init__(self, client):
        self.client = client

    def send(self, events: list[Event]) -> int:
        """Return the number of records that could not be delivered."""
        by_stream: dict[str, list[Event]] = defaultdict(list)
        for e in events:
            by_stream[e.stream].append(e)
        failed_total = 0
        for stream, items in by_stream.items():
            for i in range(0, len(items), KINESIS_BATCH_LIMIT):
                chunk = items[i : i + KINESIS_BATCH_LIMIT]
                failed_total += self._put(stream, chunk, retry=True)
        return failed_total

    def _put(self, stream: str, chunk: list[Event], retry: bool) -> int:
        records = [
            {"Data": encode(e.payload).encode(), "PartitionKey": e.key} for e in chunk
        ]
        try:
            resp = self.client.put_records(StreamName=stream, Records=records)
        except Exception:  # botocore is not imported here; treat any client error alike
            return self._put(stream, chunk, retry=False) if retry else len(chunk)
        if not resp.get("FailedRecordCount"):
            return 0
        failed = [c for c, r in zip(chunk, resp["Records"], strict=True) if "ErrorCode" in r]
        return self._put(stream, failed, retry=False) if retry else len(failed)


class FileSink:
    """Writes newline-delimited JSON files, one folder per stream.

    Used for local tests and as the S3 fallback source: upload the folder to the landing
    bucket and read it with Auto Loader instead of Kinesis.
    """

    def __init__(self, out_dir: Path):
        self.out_dir = Path(out_dir)
        self._n = 0

    def send(self, events: list[Event]) -> int:
        by_stream: dict[str, list[Event]] = defaultdict(list)
        for e in events:
            by_stream[e.stream].append(e)
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
        self._n += 1
        for stream, items in by_stream.items():
            folder = self.out_dir / stream
            folder.mkdir(parents=True, exist_ok=True)
            with open(folder / f"batch-{stamp}-{self._n:06d}.json", "w") as f:
                for e in items:
                    f.write(encode(e.payload) + "\n")
        return 0
