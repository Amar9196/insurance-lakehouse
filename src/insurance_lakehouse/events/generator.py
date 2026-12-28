"""Generates claim lifecycle and telematics events for the streaming pipeline.

Events reference real policies from the batch data so that the streaming fraud rules can
join to batch history. The generator injects the data problems the pipeline must handle:
late events, duplicate events and a few fraud patterns.

Schemas (see docs/DESIGN.md):
  claim-events:      event_id, claim_id, policy_id, event_type, amount, event_ts
  telematics-events: event_id, policy_id, vehicle_id, speed, hard_brake, latitude, longitude,
                     event_ts
"""

from __future__ import annotations

import csv
import random
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path

from insurance_lakehouse.config import Settings
from insurance_lakehouse.generator import reference as ref

RAW_KEY = "__raw__"  # payload that is sent as-is instead of JSON encoded
CLAIM_STAGES = ["FNOL", "UPDATED", "DECISION", "PAID"]


@dataclass(frozen=True)
class Event:
    stream: str
    key: str  # partition key
    payload: dict


def load_policies(root: Path) -> list[dict]:
    """Read the latest version of each ACTIVE policy from generated batch files."""
    latest: dict[str, dict] = {}
    for f in sorted((Path(root) / "policies").glob("ingest_date=*/*.csv")):
        with open(f) as fh:
            for row in csv.DictReader(fh):
                if not row["policy_id"] or not row["vehicle_id"]:
                    continue
                prev = latest.get(row["policy_id"])
                if prev is None or row["updated_at"] >= prev["updated_at"]:
                    latest[row["policy_id"]] = row
    return [
        {"policy_id": r["policy_id"], "vehicle_id": r["vehicle_id"]}
        for r in latest.values()
        if r["status"] == "ACTIVE"
    ]


class EventGenerator:
    def __init__(
        self,
        policies: list[dict],
        seed: int = 7,
        late_rate: float = 0.02,
        duplicate_rate: float = 0.01,
        fraud_rate: float = 0.02,
        max_late_minutes: int = 30,
        malformed_rate: float = 0.0,
        claim_prefix: str = "STR",
        settings: Settings | None = None,
    ):
        if not policies:
            raise ValueError("At least one policy is required")
        self.policies = policies
        self.rng = random.Random(seed)
        self.late_rate = late_rate
        self.duplicate_rate = duplicate_rate
        self.fraud_rate = fraud_rate
        self.max_late_minutes = max_late_minutes
        self.claim_prefix = claim_prefix
        self.malformed_rate = malformed_rate
        self.settings = settings or Settings()
        self._claim_seq = 0
        self._open: dict[str, dict] = {}  # claim_id -> lifecycle state

    # ---------- helpers ----------
    def _uuid(self) -> str:
        return str(uuid.UUID(int=self.rng.getrandbits(128), version=4))

    def _event_ts(self, now: datetime) -> str:
        ts = now
        if self.rng.random() < self.late_rate:
            ts = now - timedelta(minutes=self.rng.uniform(1, self.max_late_minutes))
        return ts.isoformat(timespec="milliseconds")

    def _claim_event(self, now: datetime, claim: dict, event_type: str) -> Event:
        return Event(
            self.settings.claim_stream,
            claim["policy_id"],
            {
                "event_id": self._uuid(),
                "claim_id": claim["claim_id"],
                "policy_id": claim["policy_id"],
                "event_type": event_type,
                "amount": claim["amount"],
                "event_ts": self._event_ts(now),
            },
        )

    def _new_claim(self, now: datetime, policy: dict, amount_factor: float = 1.0) -> Event:
        self._claim_seq += 1
        ctype = self.rng.choices(ref.CLAIM_TYPES, ref.CLAIM_TYPE_WEIGHTS)[0]
        amount = round(
            self.rng.lognormvariate(0, 0.6) * ref.CLAIM_MEAN_AMOUNT[ctype] / 1.2 * amount_factor, 2
        )
        claim = {
            "claim_id": f"{self.claim_prefix}{self._claim_seq:08d}",
            "policy_id": policy["policy_id"],
            "amount": amount,
            "stage": 0,
            "next_at": now + timedelta(seconds=self.rng.randint(20, 120)),
        }
        self._open[claim["claim_id"]] = claim
        return self._claim_event(now, claim, "FNOL")

    # ---------- main entry ----------
    def tick(self, now: datetime, new_claims: int = 3, telematics: int = 10) -> list[Event]:
        """Return the events produced at simulated time `now`."""
        events: list[Event] = []

        for _ in range(new_claims):
            events.append(self._new_claim(now, self.rng.choice(self.policies)))

        # Fraud pattern: repeated FNOL on one policy, or an unusually large claim.
        if self.rng.random() < self.fraud_rate:
            policy = self.rng.choice(self.policies)
            if self.rng.random() < 0.5:
                events += [self._new_claim(now, policy) for _ in range(3)]
            else:
                events.append(self._new_claim(now, policy, amount_factor=6.0))

        # Advance claims that are due: FNOL -> UPDATED -> APPROVED or REJECTED -> PAID.
        for claim in list(self._open.values()):
            if claim["next_at"] > now:
                continue
            claim["stage"] += 1
            stage = CLAIM_STAGES[claim["stage"]] if claim["stage"] < len(CLAIM_STAGES) else None
            if stage == "DECISION":
                claim["approved"] = self.rng.random() < 0.8
                events.append(
                    self._claim_event(now, claim, "APPROVED" if claim["approved"] else "REJECTED")
                )
                if not claim["approved"]:
                    del self._open[claim["claim_id"]]
                    continue
            elif stage == "PAID":
                events.append(self._claim_event(now, claim, "PAID"))
                del self._open[claim["claim_id"]]
                continue
            else:
                events.append(self._claim_event(now, claim, stage))
            claim["next_at"] = now + timedelta(seconds=self.rng.randint(20, 120))

        for _ in range(telematics):
            policy = self.rng.choice(self.policies)
            anomaly = self.rng.random() < 0.01
            speed = self.rng.uniform(120, 160) if anomaly else max(0, self.rng.gauss(55, 15))
            vrng = random.Random(policy["vehicle_id"])  # stable home location per vehicle
            events.append(
                Event(
                    self.settings.telematics_stream,
                    policy["policy_id"],
                    {
                        "event_id": self._uuid(),
                        "policy_id": policy["policy_id"],
                        "vehicle_id": policy["vehicle_id"],
                        "speed": round(min(speed, 180), 1),
                        "hard_brake": anomaly or self.rng.random() < 0.03,
                        "latitude": round(vrng.uniform(26, 47) + self.rng.uniform(-0.05, 0.05), 5),
                        "longitude": round(
                            vrng.uniform(-122, -71) + self.rng.uniform(-0.05, 0.05), 5
                        ),
                        "event_ts": self._event_ts(now),
                    },
                )
            )

        # Duplicates: the same event delivered twice (same event_id).
        events += [e for e in events if self.rng.random() < self.duplicate_rate]
        return [self._corrupt(e) if self.rng.random() < self.malformed_rate else e for e in events]

    def _corrupt(self, event: Event) -> Event:
        """Return a broken version of the event to exercise the Silver quality rules."""
        p = dict(event.payload)
        kind = self.rng.choice(["missing_id", "bad_type", "bad_value", "not_json"])
        if kind == "not_json":
            p = {RAW_KEY: "{not valid json"}
        elif kind == "missing_id":
            p["event_id"] = ""
        elif event.stream == self.settings.claim_stream:
            if kind == "bad_type":
                p["event_type"] = "UNKNOWN"
            else:
                p["amount"] = -abs(p["amount"])
        elif kind == "bad_type":
            p["vehicle_id"] = ""
        else:
            p["speed"] = 999
        return Event(event.stream, event.key, p)
