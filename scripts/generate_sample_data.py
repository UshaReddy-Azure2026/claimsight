"""Generate a day's worth of realistic claim files for dev testing.

    python scripts/generate_sample_data.py --date 2026-12-11 --rows 500 --out ./out

Upload the CSV to vendor-drop/claims/ in the dev storage account, then run pl_master_daily.
About 3% of rows are deliberately bad so the data-quality rules have something to catch.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import random
from pathlib import Path

MEMBERS = ["M001", "M002", "M003", "M004", "M005"]
PROVIDERS = ["1234567890", "1987654321", "1122334455"]
DIAGNOSES = ["E11.9", "I10", "J45.909", "M54.5", "Z00.00", "K21.9", "F41.1"]
STATUSES = ["PAID"] * 7 + ["DENIED"] * 2 + ["PENDING"]


def make_row(i: int, day: dt.date, rng: random.Random) -> dict:
    billed = round(rng.uniform(50, 3000), 2)
    status = rng.choice(STATUSES)
    paid = 0.0 if status != "PAID" else round(billed * rng.uniform(0.5, 1.0), 2)
    row = {
        "claim_id": f"C{day:%Y%m%d}{i:05d}",
        "member_id": rng.choice(MEMBERS),
        "provider_npi": rng.choice(PROVIDERS),
        "service_date": (day - dt.timedelta(days=rng.randint(1, 20))).isoformat(),
        "diagnosis_code": rng.choice(DIAGNOSES),
        "billed_amount": f"{billed:.2f}",
        "paid_amount": f"{paid:.2f}",
        "claim_status": status,
        "submitted_at": f"{day - dt.timedelta(days=1)}T{rng.randint(0, 23):02d}:{rng.randint(0, 59):02d}:00",
    }
    if rng.random() < 0.03:  # break something
        broken = rng.choice(["member_id", "provider_npi", "paid_amount"])
        row[broken] = {"member_id": "", "provider_npi": "999", "paid_amount": f"{billed + 10:.2f}"}[broken]
    return row


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--date", default=dt.date.today().isoformat())
    p.add_argument("--rows", type=int, default=200)
    p.add_argument("--out", default="out")
    p.add_argument("--seed", type=int, default=None)
    a = p.parse_args()
    day = dt.date.fromisoformat(a.date)
    rng = random.Random(a.seed)
    rows = [make_row(i, day, rng) for i in range(1, a.rows + 1)]
    rows += rng.sample(rows, k=max(1, a.rows // 100))  # a few duplicates, as real feeds have
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    path = out / f"claims_{day:%Y%m%d}.csv"
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    print(f"wrote {len(rows)} rows to {path}")


if __name__ == "__main__":
    main()
