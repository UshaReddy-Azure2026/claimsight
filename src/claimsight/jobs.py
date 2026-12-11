"""Entry points for the Databricks job tasks (see [project.scripts] in pyproject.toml).

Every task takes --catalog and --run-date; the bronze/seed/smoke tasks also take --landing.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import io
import sys
from importlib import resources

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from claimsight import tables as T
from claimsight import transforms as X


# --------------------------------------------------------------------------- helpers
def _args(argv: list[str] | None) -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--catalog", required=True)
    p.add_argument("--landing", default="")
    p.add_argument("--run-date", default="")
    p.add_argument("--max-reject-ratio", type=float, default=0.05)
    a, _ = p.parse_known_args(sys.argv[1:] if argv is None else argv)
    a.run_date = a.run_date or dt.datetime.now(dt.timezone.utc).date().isoformat()
    dt.date.fromisoformat(a.run_date)  # fail fast on a bad date
    a.landing = a.landing.rstrip("/")
    return a


def _spark() -> SparkSession:
    return SparkSession.builder.getOrCreate()


def _log(msg: str) -> None:
    print(f"[claimsight] {msg}", flush=True)


def _with_file(df: DataFrame) -> DataFrame:
    return df.select(*[F.col(c) for c in df.columns], F.col("_metadata.file_path").alias("_source_file"))


def _day(table: str, col: str, run_date: str, spark: SparkSession) -> DataFrame | None:
    if not T.exists(spark, table):
        return None
    df = spark.table(table).filter(F.col(col) == F.lit(run_date).cast("date"))
    return None if df.isEmpty() else df


def _table_or_empty(spark: SparkSession, table: str, ddl: str) -> DataFrame:
    return spark.table(table) if T.exists(spark, table) else spark.createDataFrame([], ddl)


# --------------------------------------------------------------------------- bronze
def run_bronze(argv: list[str] | None = None) -> None:
    a = _args(argv)
    spark = _spark()
    T.ensure_schemas(spark, a.catalog)
    d, base = a.run_date, a.landing

    claims = T.read_if_present(
        lambda: _with_file(spark.read.option("header", True).csv(f"{base}/claims/{d}/"))
    )
    if claims is not None:
        df = X.add_audit_columns(X.all_columns_as_string(claims), d, "_source_file").drop("_source_file")
        T.overwrite_partition(df, T.fq(a.catalog, "bronze", "claims_raw"), "ingest_date", d)
        _log(f"bronze.claims_raw <- {df.count()} rows")
    else:
        _log(f"no claim files for {d}")

    members = T.read_if_present(lambda: _with_file(spark.read.parquet(f"{base}/members/{d}/")))
    if members is not None:
        df = X.add_audit_columns(X.all_columns_as_string(members), d, "_source_file").drop("_source_file")
        T.overwrite_partition(df, T.fq(a.catalog, "bronze", "members_raw"), "ingest_date", d)
        _log(f"bronze.members_raw <- {df.count()} rows")
    else:
        _log(f"no member extract for {d}")

    providers = T.read_if_present(
        lambda: _with_file(spark.read.option("multiLine", True).json(f"{base}/providers/{d}/"))
    )
    if providers is not None and "results" in providers.columns:
        df = X.add_audit_columns(X.explode_npi_response(providers), d, "_source_file").drop("_source_file")
        T.overwrite_partition(df, T.fq(a.catalog, "bronze", "providers_raw"), "ingest_date", d)
        _log(f"bronze.providers_raw <- {df.count()} rows")
    else:
        _log(f"no provider responses for {d}")


# --------------------------------------------------------------------------- silver
def run_silver(argv: list[str] | None = None) -> None:
    a = _args(argv)
    spark = _spark()
    T.ensure_schemas(spark, a.catalog)
    d, c = a.run_date, a.catalog

    claims = _day(T.fq(c, "bronze", "claims_raw"), "ingest_date", d, spark)
    if claims is not None:
        valid, rejected = X.clean_claims(claims)
        T.upsert(valid.select(X.CLAIM_COLUMNS), T.fq(c, "silver", "claims"), "claim_id", "submitted_at")
        rejected = rejected.withColumn("run_date", F.lit(d).cast("date"))
        T.overwrite_partition(rejected, T.fq(c, "silver", "claims_rejected"), "run_date", d)
        _log(f"silver.claims upserted; {rejected.count()} rejected")

    members = _day(T.fq(c, "bronze", "members_raw"), "ingest_date", d, spark)
    if members is not None:
        latest = X.latest_per_key(X.standardize_members(members), "member_id", "modified_at")
        T.apply_scd2(
            latest.filter("member_id IS NOT NULL"), T.fq(c, "silver", "members"),
            "member_id", X.MEMBER_TRACKED, d,
        )
        _log("silver.members SCD2 applied")

    providers = _day(T.fq(c, "bronze", "providers_raw"), "ingest_date", d, spark)
    if providers is not None:
        T.upsert(X.flatten_providers(providers), T.fq(c, "silver", "providers"), "provider_npi", "ingested_at")
        _log("silver.providers upserted")


# --------------------------------------------------------------------------- gold
def run_gold(argv: list[str] | None = None) -> None:
    a = _args(argv)
    spark = _spark()
    c = a.catalog
    if not T.exists(spark, T.fq(c, "silver", "claims")):
        _log("no silver claims yet; skipping gold")
        return
    claims = spark.table(T.fq(c, "silver", "claims"))
    members = _table_or_empty(
        spark, T.fq(c, "silver", "members"), "member_id string, plan_code string, state string, is_current boolean"
    )
    providers = _table_or_empty(
        spark, T.fq(c, "silver", "providers"),
        "provider_npi string, provider_name string, provider_type string, primary_specialty string, state string",
    )
    T.replace_table(X.build_fact_claims(claims, members, providers), T.fq(c, "gold", "fact_claims"))
    # Build the aggregates from the saved table (serverless does not allow .cache()).
    fact = spark.table(T.fq(c, "gold", "fact_claims"))
    T.replace_table(X.provider_monthly(fact), T.fq(c, "gold", "provider_monthly"))
    T.replace_table(X.member_cost_summary(fact), T.fq(c, "gold", "member_cost_summary"))
    T.replace_table(members.filter("is_current"), T.fq(c, "gold", "dim_member"))
    T.replace_table(providers.drop("ingested_at"), T.fq(c, "gold", "dim_provider"))
    _log(f"gold rebuilt from {fact.count()} claims")


# --------------------------------------------------------------------------- data quality gate
def run_data_quality(argv: list[str] | None = None) -> None:
    a = _args(argv)
    spark = _spark()
    T.ensure_schemas(spark, a.catalog)
    c, d = a.catalog, a.run_date
    results: list[tuple[str, str, str]] = []

    fact, silver = T.fq(c, "gold", "fact_claims"), T.fq(c, "silver", "claims")
    if not T.exists(spark, silver):
        results.append(("pipeline_has_data", "SKIP", "no claims processed yet"))
    else:
        n_fact, n_silver = T.count_where(spark, fact), T.count_where(spark, silver)
        results.append(("fact_matches_silver", "PASS" if n_fact == n_silver else "FAIL",
                        f"gold={n_fact} silver={n_silver}"))
        bad_keys = T.count_where(spark, fact, "claim_id IS NULL OR member_id IS NULL")
        results.append(("fact_keys_not_null", "PASS" if bad_keys == 0 else "FAIL", f"{bad_keys} rows"))

        total = T.count_where(spark, T.fq(c, "bronze", "claims_raw"), f"ingest_date = DATE'{d}'")
        rejected = T.count_where(spark, T.fq(c, "silver", "claims_rejected"), f"run_date = DATE'{d}'")
        if total == 0:
            results.append(("reject_ratio", "SKIP", f"no claims delivered on {d}"))
        else:
            ratio = rejected / total
            status = "PASS" if ratio <= a.max_reject_ratio else "FAIL"
            results.append(("reject_ratio", status, f"{rejected}/{total} = {ratio:.2%} (limit {a.max_reject_ratio:.0%})"))

        unmatched = T.count_where(spark, fact, "provider_name IS NULL")
        results.append(("provider_coverage", "PASS" if unmatched == 0 else "WARN",
                        f"{unmatched} claims without provider details"))

    for name, status, detail in results:
        _log(f"DQ {status:4} {name}: {detail}")
    df = spark.createDataFrame(results, "check string, status string, detail string").withColumns({
        "run_date": F.lit(d).cast("date"),
        "checked_at": F.current_timestamp(),
    })
    T.overwrite_partition(df, T.fq(c, "ops", "dq_results"), "run_date", d)

    failed = [r for r in results if r[1] == "FAIL"]
    if failed:
        raise RuntimeError("Data quality gate failed: " + "; ".join(f"{n} ({det})" for n, _, det in failed))


# --------------------------------------------------------------------------- test-only tasks
def _fixture_rows(name: str) -> list[dict]:
    text = resources.files("claimsight.fixtures").joinpath(name).read_text(encoding="utf-8")
    return [{k: (v if v != "" else None) for k, v in row.items()} for row in csv.DictReader(io.StringIO(text))]


def run_seed_test_data(argv: list[str] | None = None) -> None:
    """Reset the test catalog and land a known fixture set for the run date."""
    a = _args(argv)
    if not a.catalog.endswith(("_test", "_dev")):
        raise RuntimeError(f"Refusing to reset {a.catalog}: only *_test or *_dev catalogs can be seeded")
    spark = _spark()
    for s in T.SCHEMAS:
        spark.sql(f"DROP SCHEMA IF EXISTS {a.catalog}.{s} CASCADE")
    T.ensure_schemas(spark, a.catalog)

    d, base = a.run_date, a.landing
    claims = _fixture_rows("claims.csv")
    spark.createDataFrame(claims, ", ".join(f"{k} string" for k in claims[0])).coalesce(1) \
        .write.mode("overwrite").option("header", True).csv(f"{base}/claims/{d}")
    members = _fixture_rows("members.csv")
    spark.createDataFrame(members, ", ".join(f"{k} string" for k in members[0])).coalesce(1) \
        .write.mode("overwrite").parquet(f"{base}/members/{d}")
    providers_json = resources.files("claimsight.fixtures").joinpath("providers.json").read_text(encoding="utf-8")
    spark.createDataFrame([(providers_json,)], "value string").coalesce(1) \
        .write.mode("overwrite").text(f"{base}/providers/{d}")
    _log(f"seeded {len(claims)} claims, {len(members)} members, 3 providers for {d}")


def run_integration_check(argv: list[str] | None = None) -> None:
    """Exact expected results for the fixture set (see src/claimsight/fixtures/README.md)."""
    a = _args(argv)
    spark = _spark()
    c, d = a.catalog, a.run_date
    problems: list[str] = []

    def expect(label, actual, expected):
        ok = actual == expected
        _log(f"{'OK  ' if ok else 'FAIL'} {label}: expected {expected!r}, got {actual!r}")
        if not ok:
            problems.append(label)

    silver = spark.table(T.fq(c, "silver", "claims"))
    expect("silver claim ids", sorted(r.claim_id for r in silver.select("claim_id").collect()),
           [f"C00{i}" for i in range(1, 8)])
    expect("duplicate C003 keeps latest version",
           str(silver.filter("claim_id = 'C003'").first().paid_amount), "420.00")

    rejected = spark.table(T.fq(c, "silver", "claims_rejected")).filter(f"run_date = DATE'{d}'")
    reasons = {r.claim_id: sorted(r.dq_failures) for r in rejected.collect()}
    expect("rejected claims", reasons, {
        "C008": ["member_id_present"],
        "C009": ["paid_not_above_billed", "valid_npi"],
    })

    members = spark.table(T.fq(c, "silver", "members"))
    expect("current members", members.filter("is_current").count(), 5)
    expect("member versions after rerun (no duplicates)", members.count(), 5)
    expect("providers", spark.table(T.fq(c, "silver", "providers")).count(), 3)

    fact = spark.table(T.fq(c, "gold", "fact_claims"))
    expect("fact rows", fact.count(), 7)
    expect("total billed", str(fact.agg(F.sum("billed_amount")).first()[0]), "5150.50")
    expect("claims without provider", fact.filter("provider_name IS NULL").count(), 0)

    pm = {r.provider_npi: r for r in spark.table(T.fq(c, "gold", "provider_monthly")).collect()}
    p1 = pm.get("1234567890")
    expect("provider 1234567890 monthly", None if p1 is None else
           (p1.service_month, p1.claim_count, str(p1.total_billed), str(p1.total_paid), p1.denial_rate),
           ("2026-01", 3, "2250.00", "1200.00", 0.3333))

    dq = {r.check: r.status for r in spark.table(T.fq(c, "ops", "dq_results")).filter(f"run_date = DATE'{d}'").collect()}
    expect("data quality results", dq, {
        "fact_matches_silver": "PASS", "fact_keys_not_null": "PASS",
        "reject_ratio": "PASS", "provider_coverage": "PASS",
    })

    bronze_rows = T.count_where(spark, T.fq(c, "bronze", "claims_raw"), f"ingest_date = DATE'{d}'")
    expect("bronze rows after rerun (partition replaced, not appended)", bronze_rows, 10)

    if problems:
        raise AssertionError(f"{len(problems)} integration check(s) failed: {', '.join(problems)}")
    _log("all integration checks passed")


def run_smoke_check(argv: list[str] | None = None) -> None:
    """Read-only: proves the job identity can reach the catalog and the landing zone."""
    a = _args(argv)
    spark = _spark()
    schemas = [r[0] for r in spark.sql(f"SHOW SCHEMAS IN {a.catalog}").collect()]
    _log(f"catalog {a.catalog} schemas: {schemas}")
    spark.sql(f"LIST '{a.landing}/'").collect()
    _log(f"landing zone reachable: {a.landing}")
    for t in ("silver.claims", "gold.fact_claims", "ops.dq_results"):
        name = f"{a.catalog}.{t}"
        if T.exists(spark, name):
            _log(f"{name}: {spark.table(name).count()} rows")
        else:
            _log(f"{name}: not created yet (no daily run so far)")
    _log("smoke check passed")
