from datetime import datetime, timedelta, timezone

from insurance_lakehouse.events import EventGenerator, FileSink, KinesisSink

POLICIES = [{"policy_id": f"POL{i:08d}", "vehicle_id": f"VEH{i:08d}"} for i in range(1, 51)]
T0 = datetime(2024, 6, 1, 12, 0, tzinfo=timezone.utc)


def run(gen, ticks=60, **kw):
    out = []
    for i in range(ticks):
        out += gen.tick(T0 + timedelta(seconds=30 * i), **kw)
    return out


def test_deterministic():
    a = run(EventGenerator(POLICIES, seed=1))
    b = run(EventGenerator(POLICIES, seed=1))
    assert [e.payload for e in a] == [e.payload for e in b]


def test_schemas():
    ev = run(EventGenerator(POLICIES), ticks=5)
    claim = next(e for e in ev if e.stream == "claim-events").payload
    tele = next(e for e in ev if e.stream == "telematics-events").payload
    assert set(claim) == {"event_id", "claim_id", "policy_id", "event_type", "amount", "event_ts"}
    assert set(tele) == {
        "event_id", "policy_id", "vehicle_id", "speed", "hard_brake",
        "latitude", "longitude", "event_ts",
    }


def test_claim_lifecycle_order():
    gen = EventGenerator(POLICIES, late_rate=0, duplicate_rate=0, fraud_rate=0)
    seen: dict[str, list[str]] = {}
    for e in run(gen, ticks=200, new_claims=2, telematics=0):
        seen.setdefault(e.payload["claim_id"], []).append(e.payload["event_type"])
    paid = [v for v in seen.values() if "PAID" in v]
    assert paid
    for events in seen.values():
        assert events[0] == "FNOL"
    for events in paid:
        assert events == ["FNOL", "UPDATED", "APPROVED", "PAID"]


def test_duplicates_share_event_id():
    ev = run(EventGenerator(POLICIES, duplicate_rate=0.5), ticks=10)
    ids = [e.payload["event_id"] for e in ev]
    assert len(ids) > len(set(ids))


def test_late_events_are_older():
    gen = EventGenerator(POLICIES, late_rate=1.0, duplicate_rate=0)
    ev = gen.tick(T0, new_claims=5, telematics=5)
    for e in ev:
        assert datetime.fromisoformat(e.payload["event_ts"]) < T0


def test_fraud_burst_repeats_policy():
    gen = EventGenerator(POLICIES, fraud_rate=1.0, late_rate=0, duplicate_rate=0)
    events = gen.tick(T0, new_claims=0, telematics=0)
    fnols = [e for e in events if e.payload["event_type"] == "FNOL"]
    assert fnols  # a fraud pattern was emitted
    policies = [e.payload["policy_id"] for e in fnols]
    assert len(fnols) == 1 or len(set(policies)) == 1  # burst: same policy, or one large claim


class FakeKinesis:
    def __init__(self, fail_first=False):
        self.calls, self.fail_first = [], fail_first

    def put_records(self, StreamName, Records):
        self.calls.append((StreamName, len(Records)))
        if self.fail_first and len(self.calls) == 1:
            records = [{"ErrorCode": "x"}] + [{}] * (len(Records) - 1)
            return {"FailedRecordCount": 1, "Records": records}
        return {"FailedRecordCount": 0, "Records": [{}] * len(Records)}


def test_kinesis_sink_batches_and_retries():
    ev = run(EventGenerator(POLICIES), ticks=3, new_claims=2, telematics=300)
    client = FakeKinesis(fail_first=True)
    failed = KinesisSink(client).send(ev)
    assert failed == 0
    assert all(n <= 500 for _, n in client.calls)
    assert any(n == 1 for _, n in client.calls)  # the retry of the one failed record


def test_file_sink_writes_json_lines(tmp_path):
    ev = run(EventGenerator(POLICIES), ticks=2)
    FileSink(tmp_path).send(ev)
    files = list((tmp_path / "claim-events").glob("*.json"))
    assert files and files[0].read_text().strip().startswith("{")


def test_malformed_events_are_injected():
    gen = EventGenerator(POLICIES, malformed_rate=1.0, late_rate=0, duplicate_rate=0, fraud_rate=0)
    ev = gen.tick(T0, new_claims=20, telematics=20)
    broken = 0
    for e in ev:
        p = e.payload
        if "__raw__" in p or p.get("event_id") == "" or p.get("event_type") == "UNKNOWN":
            broken += 1
        elif p.get("amount", 1) < 0 or p.get("speed", 0) == 999 or p.get("vehicle_id", "x") == "":
            broken += 1
    assert broken == len(ev)


def test_raw_payload_is_sent_unencoded(tmp_path):
    from insurance_lakehouse.events.generator import Event

    FileSink(tmp_path).send([Event("claim-events", "k", {"__raw__": "{not valid json"})])
    text = next((tmp_path / "claim-events").glob("*.json")).read_text()
    assert text.strip() == "{not valid json"
