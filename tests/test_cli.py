import importlib.util
import json
import sys
import types
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


def load(path, name):
    spec = importlib.util.spec_from_file_location(name, ROOT / path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(scope="module")
def generated(tmp_path_factory):
    out = tmp_path_factory.mktemp("gen")
    gen = load("data/generator/generate.py", "generate_cli")
    old = sys.argv
    sys.argv = ["generate.py", "--days", "2", "--customers", "20", "--out", str(out)]
    try:
        gen.main()
    finally:
        sys.argv = old
    return out


def test_generate_main_writes_files_and_prints_counts(generated, capsys):
    assert (generated / "customers").is_dir()
    assert (generated / "policies").is_dir()
    gen = load("data/generator/generate.py", "generate_cli2")
    old = sys.argv
    sys.argv = ["generate.py", "--days", "1", "--customers", "5", "--out", str(generated / "x")]
    try:
        gen.main()
    finally:
        sys.argv = old
    out = capsys.readouterr().out
    assert "customers" in out and "rows" in out


@pytest.fixture
def producer():
    return load("streaming/producer/producer.py", "producer_cli")


def run_producer(producer, monkeypatch, *args):
    monkeypatch.setattr(sys, "argv", ["producer.py", *args])
    producer.main()


def test_producer_file_sink(producer, generated, tmp_path, monkeypatch, capsys):
    run_producer(
        producer, monkeypatch, "--sink", "file", "--ticks", "2", "--tick-seconds", "0",
        "--policies-dir", str(generated), "--out-dir", str(tmp_path), "--seed", "1",
    )
    out = capsys.readouterr().out
    assert "sent=" in out and "failed=0" in out
    assert list((tmp_path / "claim-events").glob("*.json"))


def test_producer_stdout_sink(producer, generated, monkeypatch, capsys):
    run_producer(
        producer, monkeypatch, "--sink", "stdout", "--ticks", "1", "--tick-seconds", "0",
        "--policies-dir", str(generated), "--seed", "1", "--claim-prefix", "T1",
    )
    out = capsys.readouterr().out
    assert "claim-events {" in out and "sent=" in out


def test_producer_kinesis_sink_uses_boto3_client(producer, generated, monkeypatch, capsys):
    puts = []

    class Client:
        def put_records(self, StreamName, Records):
            puts.append(StreamName)
            return {"FailedRecordCount": 0, "Records": [{}] * len(Records)}

    fake = types.ModuleType("boto3")
    fake.client = lambda service, region_name: Client()
    monkeypatch.setitem(sys.modules, "boto3", fake)
    run_producer(
        producer, monkeypatch, "--sink", "kinesis", "--ticks", "1", "--tick-seconds", "0",
        "--policies-dir", str(generated), "--seed", "1",
    )
    assert "claim-events" in puts and "failed=0" in capsys.readouterr().out


def test_stdout_sink_send_returns_zero_and_prints_raw(producer, capsys):
    from insurance_lakehouse.events.generator import Event

    n = producer.StdoutSink().send(
        [Event("claim-events", "k", {"a": 1}), Event("claim-events", "k", {"__raw__": "{bad"})]
    )
    lines = capsys.readouterr().out.splitlines()
    assert n == 0
    assert lines == ["claim-events " + json.dumps({"a": 1}), "claim-events {bad"]


def test_producer_default_policies_dir_matches_generator_output(
    producer, generated, monkeypatch, capsys
):
    # generate.py writes <out>/policies; the default must be the folder holding it
    work = generated
    (work / "data").mkdir(exist_ok=True)
    link = work / "data" / "generated"
    if not link.exists():
        link.symlink_to(work, target_is_directory=True)
    monkeypatch.chdir(work)
    run_producer(
        producer, monkeypatch, "--sink", "stdout", "--ticks", "1", "--tick-seconds", "0",
        "--seed", "1", "--claim-prefix", "D1",
    )
    assert "claim-events {" in capsys.readouterr().out
