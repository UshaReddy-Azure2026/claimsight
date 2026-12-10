# Integration-test fixture (run date 2026-01-15)

Ten claim rows designed to hit every rule. Expected results, checked by `run_integration_check`:

| Row | What it tests | Expected |
|---|---|---|
| C001, C002, C004, C005, C007 | Normal claims | In `silver.claims` |
| C006 | Lower-case status `pending` | Standardised to `PENDING`, kept |
| C003 twice | Duplicate; second copy is ` c003`/` M003 ` with paid 420.00 at 15:00 | One row, paid **420.00** (latest wins, whitespace/case cleaned) |
| C008 | Blank member ID | Rejected: `member_id_present` |
| C009 | NPI `12345` and paid 95 > billed 90 | Rejected: `valid_npi`, `paid_not_above_billed` |

So: 10 bronze rows -> 7 silver claims + 2 rejected (reject ratio 20%).

Gold for provider 1234567890 (Jan 2026): C001, C002, C007 -> 3 claims, billed 2250.00,
paid 1200.00, denial rate 0.3333. Total billed across the fact table: 5150.50.

The job runs bronze/silver/gold **twice**; counts must not change (idempotent reruns).
