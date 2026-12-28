"""Event producer for the streaming pipeline.

Examples:
    # Preview events on screen
    python streaming/producer/producer.py --sink stdout --ticks 3

    # Write JSON files (local test or S3 fallback source)
    python streaming/producer/producer.py --sink file --out-dir data/generated/events --ticks 60

    # Publish to Kinesis (streams must exist, see docs/AWS_SETUP.md)
    AWS_PROFILE=<profile> python streaming/producer/producer.py --sink kinesis --ticks 300
"""

import argparse
import time
from datetime import datetime, timezone
from pathlib import Path

from insurance_lakehouse.events import EventGenerator, FileSink, KinesisSink, load_policies
from insurance_lakehouse.events.sinks import encode


class StdoutSink:
    def send(self, events):
        for e in events:
            print(e.stream, encode(e.payload))
        return 0


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--sink", choices=["kinesis", "file", "stdout"], default="stdout")
    p.add_argument("--policies-dir", type=Path, default=Path("data/generated/full"))
    p.add_argument("--out-dir", type=Path, default=Path("data/generated/events"))
    p.add_argument("--region", default="us-east-1")
    p.add_argument("--ticks", type=int, default=60, help="number of ticks to run")
    p.add_argument("--tick-seconds", type=float, default=1.0)
    p.add_argument("--claims-per-tick", type=int, default=3)
    p.add_argument("--telematics-per-tick", type=int, default=10)
    p.add_argument("--seed", type=int, default=None, help="random seed (default: time based)")
    p.add_argument("--malformed-rate", type=float, default=0.01)
    p.add_argument("--claim-prefix", default=None, help="claim id prefix, unique per run")
    a = p.parse_args()

    if a.sink == "kinesis":
        import boto3

        sink = KinesisSink(boto3.client("kinesis", region_name=a.region))
    elif a.sink == "file":
        sink = FileSink(a.out_dir)
    else:
        sink = StdoutSink()

    prefix = a.claim_prefix or datetime.now(timezone.utc).strftime("S%m%d%H%M")
    seed = a.seed if a.seed is not None else int(time.time())
    gen = EventGenerator(
        load_policies(a.policies_dir),
        seed=seed,
        claim_prefix=prefix,
        malformed_rate=a.malformed_rate,
    )
    sent = failed = 0
    for _ in range(a.ticks):
        events = gen.tick(datetime.now(timezone.utc), a.claims_per_tick, a.telematics_per_tick)
        failed += sink.send(events)
        sent += len(events)
        time.sleep(a.tick_seconds)
    print(f"sent={sent} failed={failed}")


if __name__ == "__main__":
    main()
