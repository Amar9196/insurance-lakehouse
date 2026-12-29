from datetime import datetime, timedelta, timezone

import pytest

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


def _fraud_tick(branch_roll):
    """One tick with a fraud pattern forced; `branch_roll` < 0.5 picks the burst branch."""
    gen = EventGenerator(POLICIES, fraud_rate=1.0, late_rate=0, duplicate_rate=0)
    real = gen.rng.random
    forced = iter([0.0, branch_roll])  # first the fraud-rate check, then the branch choice

    def roll():
        value = next(forced, None)
        return real() if value is None else value

    gen.rng.random = roll
    events = gen.tick(T0, new_claims=0, telematics=0)
    return [e for e in events if e.payload["event_type"] == "FNOL"]


def test_fraud_burst_emits_three_fnols_on_one_policy():
    fnols = _fraud_tick(0.0)
    assert len(fnols) == 3
    assert len({e.payload["policy_id"] for e in fnols}) == 1
    assert len({e.payload["claim_id"] for e in fnols}) == 3


def test_fraud_large_claim_emits_one_fnol():
    fnols = _fraud_tick(0.9)
    assert len(fnols) == 1


def test_large_claim_amount_factor_scales_the_amount():
    def amount(factor):
        gen = EventGenerator(POLICIES, seed=3, fraud_rate=0, late_rate=0, duplicate_rate=0)
        return gen._new_claim(T0, {"policy_id": "P"}, amount_factor=factor).payload["amount"]

    assert amount(6.0) == pytest.approx(amount(1.0) * 6, rel=1e-3)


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


def test_no_policies_raises():
    import pytest

    with pytest.raises(ValueError):
        EventGenerator([])


def test_encode_json_and_raw():
    from insurance_lakehouse.events.sinks import encode

    assert encode({"a": 1}) == '{"a": 1}'
    assert encode({"__raw__": "{oops"}) == "{oops"


def test_kinesis_sink_gives_up_after_one_retry():
    class AlwaysFail:
        def __init__(self):
            self.calls = 0

        def put_records(self, StreamName, Records):
            self.calls += 1
            errors = [{"ErrorCode": "x"}] * len(Records)
            return {"FailedRecordCount": len(Records), "Records": errors}

    ev = run(EventGenerator(POLICIES, duplicate_rate=0), ticks=1, new_claims=3, telematics=0)
    client = AlwaysFail()
    failed = KinesisSink(client).send(ev)
    assert failed == len(ev)
    assert client.calls == 2  # first attempt plus exactly one retry


def test_kinesis_sink_chunks_at_limit():
    from insurance_lakehouse.events.sinks import KINESIS_BATCH_LIMIT

    client = FakeKinesis()
    ev = run(EventGenerator(POLICIES, duplicate_rate=0), ticks=1, new_claims=0, telematics=1200)
    KinesisSink(client).send(ev)
    sizes = [n for s, n in client.calls if s == "telematics-events"]
    assert sizes == [KINESIS_BATCH_LIMIT, KINESIS_BATCH_LIMIT, 200]


def test_kinesis_sink_partition_key_is_event_key():
    seen = []

    class Client:
        def put_records(self, StreamName, Records):
            seen.extend(r["PartitionKey"] for r in Records)
            return {"FailedRecordCount": 0, "Records": [{}] * len(Records)}

    ev = run(EventGenerator(POLICIES), ticks=1, new_claims=2, telematics=0)
    KinesisSink(Client()).send(ev)
    assert set(seen) <= {e.key for e in ev}


def test_file_sink_names_files_per_batch_and_stream(tmp_path):
    sink = FileSink(tmp_path)
    ev = run(EventGenerator(POLICIES), ticks=1, new_claims=1, telematics=1)
    sink.send(ev)
    sink.send(ev)
    names = sorted(p.name for p in (tmp_path / "claim-events").glob("*.json"))
    assert len(names) == 2
    assert names[0].endswith("-000001.json") and names[1].endswith("-000002.json")
    assert (tmp_path / "telematics-events").is_dir()


def test_load_policies_keeps_latest_active_version(tmp_path):
    from insurance_lakehouse.events import load_policies

    d = tmp_path / "policies" / "ingest_date=2024-01-01"
    d.mkdir(parents=True)
    (d / "p.csv").write_text(
        "policy_id,vehicle_id,status,updated_at\n"
        "P1,V1,ACTIVE,2024-01-01\n"
        "P1,V1,CANCELLED,2024-01-02\n"
        "P2,V2,ACTIVE,2024-01-01\n"
        ",V3,ACTIVE,2024-01-01\n"
        "P4,,ACTIVE,2024-01-01\n"
    )
    assert load_policies(tmp_path) == [{"policy_id": "P2", "vehicle_id": "V2"}]


class RaisesOnce:
    def __init__(self, times):
        self.times = times
        self.calls = 0

    def put_records(self, StreamName, Records):
        self.calls += 1
        if self.calls <= self.times:
            raise RuntimeError("throttled")
        return {"FailedRecordCount": 0, "Records": [{}] * len(Records)}


def test_kinesis_sink_retries_a_raised_put_records_once():
    ev = run(EventGenerator(POLICIES, duplicate_rate=0), ticks=1, new_claims=3, telematics=0)
    client = RaisesOnce(times=1)
    assert KinesisSink(client).send(ev) == 0
    assert client.calls == 2


def test_kinesis_sink_counts_chunk_failed_when_put_records_always_raises():
    ev = run(EventGenerator(POLICIES, duplicate_rate=0), ticks=1, new_claims=3, telematics=0)
    client = RaisesOnce(times=99)
    assert KinesisSink(client).send(ev) == len(ev)
    assert client.calls == 2
