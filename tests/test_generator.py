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
    for entity in ("agents", "customers", "vehicles", "policies", "claims", "claim_payments"):
        assert read_all(a, entity) == read_all(b, entity), entity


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


def _world(**kw):
    from insurance_lakehouse.generator.batch import _World

    return _World(cfg(Path("unused"), **kw))


def _force_kind(world, kind):
    world.rng.random = lambda: 0.0  # always dirty
    world.rng.choice = lambda options: kind


def test_dirty_replaces_the_selected_row_not_the_first_equal_row():
    world = _world(dirty_rate=1.0)
    kinds = iter(["duplicate", "null"])
    world.rng.random = lambda: 0.0  # always dirty
    world.rng.choice = lambda options: next(kinds)
    row = {"customer_id": "C1", "email": "a@x.com"}
    out = world.dirty("customers", [dict(row), dict(row)])
    # [A, A] -> the first row is duplicated -> [A, A, A]; the second row is nulled in place.
    assert [r["email"] for r in out] == ["a@x.com", "", "a@x.com"]


def test_dirty_duplicate_appends_a_copy():
    world = _world(dirty_rate=1.0)
    _force_kind(world, "duplicate")
    rows = [{"claim_id": "C1", "claim_amount": 5.0}]
    out = world.dirty("claims", rows)
    assert out == rows + rows and out[0] is not out[1]


def test_dirty_invalid_values_per_entity():
    cases = {
        "customers": ({"state": "CA"}, "state", "ZZ"),
        "claims": ({"claim_amount": 10.0}, "claim_amount", -10.0),
        "policies": ({"annual_premium": 500.0}, "annual_premium", -1),
        "vehicles": ({"year": 2020}, "year", 1850),
        "claim_payments": ({"amount": 7.5}, "amount", -7.5),
    }
    for entity, (row, field, expected) in cases.items():
        world = _world(dirty_rate=1.0)
        _force_kind(world, "invalid")
        out = world.dirty(entity, [row])
        assert out == [{**row, field: expected}], entity
