"""CLI: generate synthetic batch files for the landing zone.

Example:
    python data/generator/generate.py --out data/generated --days 30 --customers 5000
"""

import argparse
from datetime import date
from pathlib import Path

from insurance_lakehouse.generator import GeneratorConfig, generate_batches


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--out", type=Path, default=Path("data/generated"))
    p.add_argument("--start-date", type=date.fromisoformat, default=date(2024, 1, 1))
    p.add_argument("--days", type=int, default=30)
    p.add_argument("--customers", type=int, default=1000, help="initial customers on day 1")
    p.add_argument("--new-per-day", type=int, default=10)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--dirty-rate", type=float, default=0.01)
    p.add_argument("--claim-rate", type=float, default=0.12, help="annual claims per policy")
    a = p.parse_args()

    cfg = GeneratorConfig(
        out_dir=a.out, start_date=a.start_date, days=a.days, initial_customers=a.customers,
        new_customers_per_day=a.new_per_day, seed=a.seed, dirty_rate=a.dirty_rate,
        annual_claim_rate=a.claim_rate,
    )
    for entity, n in generate_batches(cfg).items():
        print(f"{entity:15s} {n:>9,d} rows")


if __name__ == "__main__":
    main()
