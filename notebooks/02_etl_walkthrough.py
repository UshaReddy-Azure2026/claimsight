# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · ETL walkthrough, step by step
# MAGIC
# MAGIC This notebook runs the **same functions the daily job uses** (`src/claimsight/`), one step at a time,
# MAGIC so you can see what each step does to the data.
# MAGIC
# MAGIC * It is **read-only**: it reads the landing files and shows results, but **never writes a table**.
# MAGIC * Run it on **Serverless** compute with **Run all**, then read it cell by cell.
# MAGIC
# MAGIC | Step | Job task | Code |
# MAGIC |---|---|---|
# MAGIC | 1 | (ADF) | files land in `landing/<source>/<run_date>/` |
# MAGIC | 2 | `bronze` | `jobs.run_bronze` |
# MAGIC | 3 to 5 | `silver` | `jobs.run_silver`, `transforms.py`, `quality.py`, `tables.py` |
# MAGIC | 6 | `gold` | `jobs.run_gold` |
# MAGIC | 7 | `data_quality` | `jobs.run_data_quality` |

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. Setup
# MAGIC Install the project's Python package (the same wheel the job runs), then restart Python so it can be imported.

# COMMAND ----------

# MAGIC %pip install /Workspace/Shared/.bundle/claimsight/dev/artifacts/.internal/claimsight-0.1.0-py3-none-any.whl --quiet

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

dbutils.widgets.text("catalog", "claimsight_dev", "Catalog")
dbutils.widgets.text("storage_account", "stclaimsightdev2026", "Storage account")
dbutils.widgets.text("run_date", "2026-12-10", "Run date (yyyy-MM-dd)")

CATALOG = dbutils.widgets.get("catalog")
RUN_DATE = dbutils.widgets.get("run_date")
LANDING = f"abfss://landing@{dbutils.widgets.get('storage_account')}.dfs.core.windows.net"

import inspect
from pyspark.sql import functions as F

from claimsight import jobs, quality, tables
from claimsight import transforms as X


def show_code(fn):
    """Print the source code of a project function, so you can read it next to its result."""
    print(inspect.getsource(fn))


print(f"catalog={CATALOG}  run_date={RUN_DATE}\nlanding={LANDING}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Landing: what ADF delivered
# MAGIC ADF copies each source into a folder per **source** and **run date**. Databricks reads only that date's folders.

# COMMAND ----------

for source in ["claims", "members", "providers"]:
    print(f"--- {source}")
    try:
        for f in dbutils.fs.ls(f"{LANDING}/{source}/{RUN_DATE}/"):
            print(f"   {f.name}  ({f.size:,} bytes)")
    except Exception:
        print("   (no folder for this date)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. 🥉 Bronze: read raw, keep everything
# MAGIC What `run_bronze` does for claims:
# MAGIC 1. Read **every** CSV in the day's folder (two vendor files are read together).
# MAGIC 2. Record which file each row came from (`_metadata.file_path`).
# MAGIC 3. Turn every column into **text**, so a bad value never breaks the load.
# MAGIC 4. Add audit columns.

# COMMAND ----------

raw_claims = spark.read.option("header", True).csv(f"{LANDING}/claims/{RUN_DATE}/")
print("As read by Spark (all CSV columns are strings already):")
raw_claims.printSchema()

bronze_claims = X.add_audit_columns(
    X.all_columns_as_string(jobs._with_file(raw_claims)), RUN_DATE, "_source_file"
).drop("_source_file")
display(bronze_claims.limit(10))

# COMMAND ----------

show_code(X.add_audit_columns)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. 🥈 Silver claims, part 1: standardize
# MAGIC `standardize_claims`:
# MAGIC * trims spaces; blank text becomes NULL (`_text`)
# MAGIC * converts text to real types **safely** (`_try_cast`): `"abc"` becomes NULL instead of crashing
# MAGIC * upper-cases codes such as the claim status

# COMMAND ----------

show_code(X.standardize_claims)

# COMMAND ----------

std_claims = X.standardize_claims(bronze_claims)
std_claims.printSchema()
display(std_claims.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3b. De-duplicate: one row per claim, newest wins
# MAGIC If the vendor resends a claim, or sends a correction, `latest_per_key` keeps the row with the latest `submitted_at`.
# MAGIC It uses a **window function**: number the rows per `claim_id`, newest first, and keep row number 1.

# COMMAND ----------

show_code(X.latest_per_key)

# COMMAND ----------

deduped = X.latest_per_key(std_claims, "claim_id", "submitted_at")
print(f"rows before: {std_claims.count()}   after de-dup: {deduped.count()}")

dupes = std_claims.groupBy("claim_id").count().filter("count > 1")
print(f"claim_ids that appeared more than once: {dupes.count()}")
display(dupes.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. 🥈 Silver claims, part 2: data-quality rules and quarantine
# MAGIC Each rule is a SQL condition that is TRUE for a **good** row. `apply_rules` adds a `dq_failures` array
# MAGIC with the names of every rule a row broke, then splits the rows into **valid** and **rejected**.

# COMMAND ----------

for r in X.CLAIM_RULES:
    print(f"{r.name:<24} {r.condition}")
print()
show_code(quality.apply_rules)

# COMMAND ----------

valid, rejected = quality.apply_rules(deduped, X.CLAIM_RULES)
print(f"valid: {valid.count()}   rejected: {rejected.count()}")
display(rejected.select("claim_id", "member_id", "provider_npi", "service_date",
                        "billed_amount", "paid_amount", "claim_status", "dq_failures"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Try it yourself: make some bad rows
# MAGIC Edit the values below and re-run the cell to see which rules catch them.

# COMMAND ----------

from decimal import Decimal
import datetime as dt

test_rows = spark.createDataFrame(
    [
        ("C900", "M001", "1234567890", dt.date(2026, 1, 5), Decimal("100.00"), Decimal("80.00"), "PAID"),     # good
        ("C901", None,   "123",        dt.date(2026, 1, 5), Decimal("100.00"), Decimal("80.00"), "PAID"),     # no member, bad NPI
        ("C902", "M002", "1234567890", dt.date(2099, 1, 1), Decimal("-5.00"),  Decimal("10.00"), "UNKNOWN"),  # future date, negative, paid > billed, bad status
    ],
    "claim_id string, member_id string, provider_npi string, service_date date, "
    "billed_amount decimal(12,2), paid_amount decimal(12,2), claim_status string",
)
ok, bad = quality.apply_rules(test_rows, X.CLAIM_RULES)
display(bad.select("claim_id", "dq_failures"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4b. How silver is saved: MERGE (upsert)
# MAGIC The job does **not** simply append. It runs a Delta `MERGE`:
# MAGIC * a new `claim_id` is **inserted**
# MAGIC * an existing `claim_id` with a **newer** `submitted_at` is **updated** (a correction)
# MAGIC * otherwise nothing happens, so re-running a day never creates duplicates (**idempotent**)

# COMMAND ----------

show_code(tables.upsert)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. 🥈 Silver members: SCD Type 2
# MAGIC Members come from Azure SQL (incrementally, via the watermark in `etl.watermark`).
# MAGIC Silver keeps **history**: when a tracked column changes, the old version is closed and a new one is added.

# COMMAND ----------

raw_members = spark.read.parquet(f"{LANDING}/members/{RUN_DATE}/")
std_members = X.standardize_members(X.all_columns_as_string(raw_members))
display(std_members)
print("Tracked columns (a change in these creates a new version):", X.MEMBER_TRACKED)

# COMMAND ----------

# MAGIC %md
# MAGIC ### SCD2 demo with small made-up data
# MAGIC * **Current** silver table: M001 lives in CA, M002 in NY.
# MAGIC * **Incoming** today: M001 moved to TX (changed), M002 the same (unchanged), M003 is new.

# COMMAND ----------

cols = "member_id string, address_line string, city string, state string, zip string, plan_code string"
current = X.as_scd2_rows(
    X.with_row_hash(spark.createDataFrame([
        ("M001", "1 Main St", "LOS ANGELES", "CA", "90001", "GOLD"),
        ("M002", "5 Oak Ave", "NEW YORK", "NY", "10001", "SILVER"),
    ], cols), X.MEMBER_TRACKED),
    "2026-01-01",
)
incoming = spark.createDataFrame([
    ("M001", "9 Elm Rd", "AUSTIN", "TX", "73301", "GOLD"),     # moved: changed
    ("M002", "5 Oak Ave", "NEW YORK", "NY", "10001", "SILVER"),  # same: no change
    ("M003", "7 Pine Ln", "MIAMI", "FL", "33101", "BRONZE"),     # new member
], cols)

keys_to_close, rows_to_insert = X.scd2_changes(current, incoming, "member_id", X.MEMBER_TRACKED, "2026-12-10")
print("Versions to CLOSE (set is_current=false, effective_to=run date):")
display(keys_to_close)

# COMMAND ----------

print("Versions to INSERT (new current rows):")
display(rows_to_insert.select("member_id", "state", "plan_code", "effective_from", "effective_to", "is_current"))
print("M002 is in neither list: its hash did not change, so re-running the same data changes nothing.")

# COMMAND ----------

show_code(X.scd2_changes)
show_code(tables.apply_scd2)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5b. 🥈 Silver providers: flatten nested JSON
# MAGIC The NPI API returns deeply nested JSON. Bronze keeps one row per provider with the raw JSON in `payload`;
# MAGIC silver parses it with a fixed schema and picks the useful fields (primary specialty, practice location).

# COMMAND ----------

raw_providers = spark.read.option("multiLine", True).json(f"{LANDING}/providers/{RUN_DATE}/")
print("Top-level fields of one API response:", raw_providers.columns)

bronze_providers = X.add_audit_columns(
    X.explode_npi_response(jobs._with_file(raw_providers)), RUN_DATE, "_source_file"
).drop("_source_file")
display(bronze_providers.limit(3))

# COMMAND ----------

silver_providers = X.flatten_providers(bronze_providers)
print(f"providers: {silver_providers.count()}")
display(silver_providers.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. 🥇 Gold: join everything for the business
# MAGIC `build_fact_claims` = valid claims **LEFT JOIN** current members **LEFT JOIN** providers, plus calculated columns.
# MAGIC LEFT JOIN means a claim is never dropped just because its member or provider is unknown.

# COMMAND ----------

show_code(X.build_fact_claims)

# COMMAND ----------

members_dim = X.as_scd2_rows(std_members, RUN_DATE)  # pretend every member is a current version
fact = X.build_fact_claims(valid.select(X.CLAIM_COLUMNS), members_dim, silver_providers)
print(f"fact rows: {fact.count()}")
display(fact.limit(10))

# COMMAND ----------

display(X.provider_monthly(fact).orderBy(F.desc("total_paid")).limit(10))

# COMMAND ----------

display(X.member_cost_summary(fact).orderBy(F.desc("total_paid")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. ✅ Data-quality gate
# MAGIC The last job task checks the finished tables. `FAIL` stops the pipeline; `WARN` is only reported.

# COMMAND ----------

n_fact, n_valid = fact.count(), valid.count()
reject_ratio = rejected.count() / max(deduped.count(), 1)
unmatched = fact.filter("provider_name IS NULL").count()

print(f"fact_matches_silver : {'PASS' if n_fact == n_valid else 'FAIL'}  ({n_fact} vs {n_valid})")
print(f"reject_ratio        : {'PASS' if reject_ratio <= 0.05 else 'FAIL'}  ({reject_ratio:.2%}, limit 5%)")
print(f"provider_coverage   : {'PASS' if unmatched == 0 else 'WARN'}  ({unmatched} claims without provider details)")

# COMMAND ----------

show_code(jobs.run_data_quality)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Compare with what the job actually saved
# MAGIC The numbers you computed here should match the real tables (if the job ran for the same date).

# COMMAND ----------

spark.sql(f"USE CATALOG {CATALOG}")
display(spark.sql("""
  SELECT 'silver.claims' AS table_name, COUNT(*) AS saved_by_job FROM silver.claims
  UNION ALL SELECT 'silver.claims_rejected', COUNT(*) FROM silver.claims_rejected
  UNION ALL SELECT 'gold.fact_claims', COUNT(*) FROM gold.fact_claims
"""))
print(f"computed here -> valid: {n_valid}, rejected: {rejected.count()}, fact: {n_fact}")
