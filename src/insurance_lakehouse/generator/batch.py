"""Generates daily batch files for the landing zone.

Layout: <out_dir>/<entity>/ingest_date=YYYY-MM-DD/<entity>.csv

Each ingest date holds new records and changed records (full row with a newer
``updated_at``), which is the input the Silver and SCD Type 2 logic needs.
A small share of rows is deliberately dirty (duplicates, nulls, bad codes)
to exercise the data quality rules.
"""

from __future__ import annotations

import csv
import random
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path

from faker import Faker

from insurance_lakehouse.generator import reference as ref

SCHEMAS: dict[str, list[str]] = {
    "agents": ["agent_id", "name", "region", "state"],
    "coverages": ["coverage_code", "coverage_name", "base_rate"],
    "customers": [
        "customer_id", "first_name", "last_name", "email", "dob", "gender",
        "marital_status", "address", "city", "state", "zip", "risk_tier", "updated_at",
    ],
    "vehicles": ["vehicle_id", "customer_id", "vin", "make", "model", "year", "vehicle_value"],
    "policies": [
        "policy_id", "customer_id", "vehicle_id", "agent_id", "coverage_code",
        "effective_date", "expiration_date", "annual_premium", "status", "updated_at",
    ],
    "claims": [
        "claim_id", "policy_id", "loss_date", "reported_date", "claim_type",
        "claim_amount", "status", "updated_at",
    ],
    "claim_payments": ["payment_id", "claim_id", "payment_date", "amount"],
}


@dataclass(frozen=True)
class GeneratorConfig:
    out_dir: Path
    start_date: date = date(2024, 1, 1)
    days: int = 30
    initial_customers: int = 1000
    new_customers_per_day: int = 10
    agents: int = 25
    seed: int = 42
    dirty_rate: float = 0.01
    customer_change_rate: float = 0.01  # share of customers changing address/risk daily
    policy_change_rate: float = 0.01  # share of policies changing premium/status daily
    claim_resolve_rate: float = 0.25  # daily chance an open claim is resolved
    annual_claim_rate: float = ref.ANNUAL_CLAIM_RATE  # claim probability per policy-year


class _World:
    """In-memory state so that later days can reference and update earlier records."""

    def __init__(self, cfg: GeneratorConfig):
        self.cfg = cfg
        self.rng = random.Random(cfg.seed)
        self.fake = Faker("en_US")
        self.fake.seed_instance(cfg.seed)
        self.customers: dict[str, dict] = {}
        self.vehicles: dict[str, dict] = {}
        self.policies: dict[str, dict] = {}
        self.claims: dict[str, dict] = {}
        self.agents: list[dict] = []
        self._seq = {"CUS": 0, "VEH": 0, "POL": 0, "CLM": 0, "PAY": 0}

    def next_id(self, prefix: str) -> str:
        self._seq[prefix] += 1
        return f"{prefix}{self._seq[prefix]:08d}"

    # ---------- reference ----------
    def make_agents(self) -> list[dict]:
        for i in range(1, self.cfg.agents + 1):
            state = self.rng.choice(ref.STATES)
            self.agents.append(
                {
                    "agent_id": f"AGT{i:04d}",
                    "name": self.fake.name(),
                    "region": ref.STATE_REGION[state],
                    "state": state,
                }
            )
        return self.agents

    # ---------- new records ----------
    def new_customer(self, day: date) -> list[dict]:
        """Create a customer with a vehicle and policy. Returns the new customer row."""
        state = self.rng.choice(ref.STATES)
        cid = self.next_id("CUS")
        customer = {
            "customer_id": cid,
            "first_name": self.fake.first_name(),
            "last_name": self.fake.last_name(),
            "email": f"{cid.lower()}@example.com",
            "dob": self.fake.date_of_birth(minimum_age=18, maximum_age=80).isoformat(),
            "gender": self.rng.choice(["F", "M", "X"]),
            "marital_status": self.rng.choice(ref.MARITAL_STATUS),
            "address": self.fake.street_address(),
            "city": self.fake.city(),
            "state": state,
            "zip": self.fake.postcode(),
            "risk_tier": self.rng.choices(ref.RISK_TIERS, ref.RISK_WEIGHTS)[0],
            "updated_at": f"{day.isoformat()}T00:00:00",
        }
        self.customers[cid] = customer
        return [customer]

    def new_vehicle_and_policy(self, customer: dict, day: date) -> tuple[dict, dict]:
        make = self.rng.choice(list(ref.VEHICLES))
        vehicle = {
            "vehicle_id": self.next_id("VEH"),
            "customer_id": customer["customer_id"],
            "vin": self.fake.unique.bothify("1???#?####?######").upper(),
            "make": make,
            "model": self.rng.choice(ref.VEHICLES[make]),
            "year": self.rng.randint(2008, 2025),
            "vehicle_value": round(self.rng.uniform(6000, 70000), 2),
        }
        self.vehicles[vehicle["vehicle_id"]] = vehicle

        code, _, base = self.rng.choice(ref.COVERAGES)
        premium = round(base * ref.RISK_MULTIPLIER[customer["risk_tier"]]
                        * self.rng.uniform(0.9, 1.2), 2)
        agent = self.rng.choice(self.agents)
        policy = {
            "policy_id": self.next_id("POL"),
            "customer_id": customer["customer_id"],
            "vehicle_id": vehicle["vehicle_id"],
            "agent_id": agent["agent_id"],
            "coverage_code": code,
            "effective_date": day.isoformat(),
            "expiration_date": (day + timedelta(days=365)).isoformat(),
            "annual_premium": premium,
            "status": "ACTIVE",
            "updated_at": f"{day.isoformat()}T00:00:00",
        }
        self.policies[policy["policy_id"]] = policy
        return vehicle, policy

    # ---------- changes ----------
    def change_customers(self, day: date) -> list[dict]:
        changed = []
        for c in self.customers.values():
            if self.rng.random() < self.cfg.customer_change_rate:
                if self.rng.random() < 0.7:
                    c["address"] = self.fake.street_address()
                    c["city"] = self.fake.city()
                    c["zip"] = self.fake.postcode()
                else:
                    c["risk_tier"] = self.rng.choices(ref.RISK_TIERS, ref.RISK_WEIGHTS)[0]
                c["updated_at"] = f"{day.isoformat()}T00:00:00"
                changed.append(dict(c))
        return changed

    def change_policies(self, day: date) -> list[dict]:
        changed = []
        for p in self.policies.values():
            if p["status"] != "ACTIVE" or self.rng.random() >= self.cfg.policy_change_rate:
                continue
            if self.rng.random() < 0.8:
                p["annual_premium"] = round(p["annual_premium"] * self.rng.uniform(0.92, 1.12), 2)
            else:
                p["status"] = "CANCELLED"
            p["updated_at"] = f"{day.isoformat()}T00:00:00"
            changed.append(dict(p))
        return changed

    # ---------- claims ----------
    def new_claims(self, day: date) -> list[dict]:
        daily_rate = self.cfg.annual_claim_rate / 365
        out = []
        for p in self.policies.values():
            if p["status"] != "ACTIVE" or day < date.fromisoformat(p["effective_date"]):
                continue
            if self.rng.random() >= daily_rate:
                continue
            ctype = self.rng.choices(ref.CLAIM_TYPES, ref.CLAIM_TYPE_WEIGHTS)[0]
            loss = day - timedelta(days=self.rng.randint(0, 3))
            loss = max(loss, date.fromisoformat(p["effective_date"]))
            amount = round(self.rng.lognormvariate(0, 0.6) * ref.CLAIM_MEAN_AMOUNT[ctype]
                           / 1.2, 2)
            claim = {
                "claim_id": self.next_id("CLM"),
                "policy_id": p["policy_id"],
                "loss_date": loss.isoformat(),
                "reported_date": day.isoformat(),
                "claim_type": ctype,
                "claim_amount": amount,
                "status": "OPEN",
                "updated_at": f"{day.isoformat()}T00:00:00",
            }
            self.claims[claim["claim_id"]] = claim
            out.append(dict(claim))
        return out

    def progress_claims(self, day: date) -> tuple[list[dict], list[dict]]:
        """Resolve some open claims. Approved claims get a payment and become PAID."""
        updated, payments = [], []
        for c in self.claims.values():
            if c["status"] != "OPEN" or c["reported_date"] == day.isoformat():
                continue
            if self.rng.random() >= self.cfg.claim_resolve_rate:
                continue
            approved = self.rng.random() < 0.8
            c["updated_at"] = f"{day.isoformat()}T00:00:00"
            if approved:
                c["status"] = "PAID"
                payments.append(
                    {
                        "payment_id": self.next_id("PAY"),
                        "claim_id": c["claim_id"],
                        "payment_date": day.isoformat(),
                        "amount": round(c["claim_amount"] * self.rng.uniform(0.85, 1.0), 2),
                    }
                )
            else:
                c["status"] = "REJECTED"
            updated.append(dict(c))
        return updated, payments

    # ---------- dirty data ----------
    def dirty(self, entity: str, rows: list[dict]) -> list[dict]:
        """Inject duplicates, nulls and invalid values at the configured rate."""
        out = list(rows)
        for i, row in enumerate(rows):
            if self.rng.random() >= self.cfg.dirty_rate:
                continue
            kind = self.rng.choice(["duplicate", "null", "invalid"])
            if kind == "duplicate":
                out.append(dict(row))
                continue
            bad = dict(row)
            if kind == "null":
                key = {"customers": "email", "claims": "policy_id", "policies": "customer_id",
                       "vehicles": "vin", "claim_payments": "claim_id"}[entity]
                bad[key] = ""
            else:
                if entity == "customers":
                    bad["state"] = "ZZ"
                elif entity == "claims":
                    bad["claim_amount"] = -abs(float(bad["claim_amount"]))
                elif entity == "policies":
                    bad["annual_premium"] = -1
                elif entity == "vehicles":
                    bad["year"] = 1850
                else:
                    bad["amount"] = -abs(float(bad["amount"]))
            out[i] = bad  # out[:len(rows)] stays aligned with rows; duplicates are appended
        return out


def _write(out_dir: Path, entity: str, day: date, rows: list[dict]) -> int:
    if not rows:
        return 0
    part = out_dir / entity / f"ingest_date={day.isoformat()}"
    part.mkdir(parents=True, exist_ok=True)
    with open(part / f"{entity}.csv", "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=SCHEMAS[entity])
        writer.writeheader()
        writer.writerows(rows)
    return len(rows)


def generate_batches(cfg: GeneratorConfig) -> dict[str, int]:
    """Write all entity files. Returns the number of rows written per entity."""
    world = _World(cfg)
    counts = {e: 0 for e in SCHEMAS}
    cfg.out_dir.mkdir(parents=True, exist_ok=True)

    # Reference data lands once, on the first ingest date.
    day0 = cfg.start_date
    counts["agents"] += _write(cfg.out_dir, "agents", day0, world.make_agents())
    cov_rows = [
        {"coverage_code": c, "coverage_name": n, "base_rate": r} for c, n, r in ref.COVERAGES
    ]
    counts["coverages"] += _write(cfg.out_dir, "coverages", day0, cov_rows)

    for offset in range(cfg.days):
        day = cfg.start_date + timedelta(days=offset)
        n_new = cfg.initial_customers if offset == 0 else cfg.new_customers_per_day

        customers, vehicles, policies = [], [], []
        for _ in range(n_new):
            cust = world.new_customer(day)[0]
            veh, pol = world.new_vehicle_and_policy(cust, day)
            customers.append(dict(cust))
            vehicles.append(veh)
            policies.append(dict(pol))

        if offset > 0:
            customers += world.change_customers(day)
            policies += world.change_policies(day)

        claims = world.new_claims(day) if offset > 0 else []
        updated_claims, payments = world.progress_claims(day) if offset > 0 else ([], [])
        claims += updated_claims

        for entity, rows in [
            ("customers", customers), ("vehicles", vehicles), ("policies", policies),
            ("claims", claims), ("claim_payments", payments),
        ]:
            counts[entity] += _write(cfg.out_dir, entity, day, world.dirty(entity, rows))
    return counts
