import csv
from datetime import date
from pathlib import Path

from insurance_lakehouse.generator import GeneratorConfig, generate_batches


def read_all(root: Path, entity: str) -> list[dict]:
    rows = []
    for f in sorted((root / entity).glob("ingest_date=*/*.csv")):
        with open(f) as fh:
            rows += list(csv.DictReader(fh))
    return rows


def cfg(tmp_path, **kw):
    base = dict(out_dir=tmp_path, start_date=date(2024, 1, 1), days=20,
                initial_customers=200, new_customers_per_day=5, dirty_rate=0.0)
    base.update(kw)
    return GeneratorConfig(**base)


def test_layout_and_counts(tmp_path):
    counts = generate_batches(cfg(tmp_path))
    assert (tmp_path / "customers" / "ingest_date=2024-01-01" / "customers.csv").exists()
    assert counts["customers"] >= 200 + 19 * 5
    assert counts["agents"] == 25


def test_deterministic(tmp_path):
    a, b = tmp_path / "a", tmp_path / "b"
    generate_batches(cfg(a))
    generate_batches(cfg(b))
    assert read_all(a, "claims") == read_all(b, "claims")


def test_referential_integrity_when_clean(tmp_path):
    generate_batches(cfg(tmp_path))
    customers = {r["customer_id"] for r in read_all(tmp_path, "customers")}
    policies = {r["policy_id"] for r in read_all(tmp_path, "policies")}
    claims = {r["claim_id"] for r in read_all(tmp_path, "claims")}
    assert {r["customer_id"] for r in read_all(tmp_path, "policies")} <= customers
    assert {r["policy_id"] for r in read_all(tmp_path, "claims")} <= policies
    assert {r["claim_id"] for r in read_all(tmp_path, "claim_payments")} <= claims


def test_changes_produce_multiple_versions(tmp_path):
    generate_batches(cfg(tmp_path, customer_change_rate=0.2))
    ids = [r["customer_id"] for r in read_all(tmp_path, "customers")]
    assert len(ids) > len(set(ids))


def test_dirty_rows_injected(tmp_path):
    generate_batches(cfg(tmp_path, dirty_rate=0.2))
    customers = read_all(tmp_path, "customers")
    assert any(r["email"] == "" or r["state"] == "ZZ" for r in customers)
