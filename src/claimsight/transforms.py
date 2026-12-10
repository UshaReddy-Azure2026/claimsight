"""Pure DataFrame transformations for every layer.

Nothing in here reads or writes tables, so all of it is unit-tested locally (tests/unit).
"""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, BooleanType, StringType, StructField, StructType

from claimsight.quality import Rule, apply_rules

# --------------------------------------------------------------------------- bronze


def add_audit_columns(df: DataFrame, run_date: str, source_file_col: str | None = None) -> DataFrame:
    """Bronze keeps the raw values and adds where/when each row came from."""
    src = F.col(source_file_col) if source_file_col else F.lit(None).cast("string")
    return (
        df.withColumn("source_file", src)
        .withColumn("ingest_date", F.lit(run_date).cast("date"))
        .withColumn("ingested_at", F.current_timestamp())
    )


def all_columns_as_string(df: DataFrame) -> DataFrame:
    """Raw layer stores text so schema changes upstream never break a load."""
    return df.select([F.col(c).cast("string").alias(c) for c in df.columns])


def explode_npi_response(df: DataFrame) -> DataFrame:
    """One row per provider from NPI API responses; the provider record is kept as a JSON string."""
    return df.select(F.explode("results").alias("r"), F.col("_source_file")).select(
        F.col("r.number").cast("string").alias("npi"),
        F.to_json("r").alias("payload"),
        F.col("_source_file"),
    )


# --------------------------------------------------------------------------- silver: claims

CLAIM_RULES = [
    Rule("claim_id_present", "claim_id IS NOT NULL"),
    Rule("member_id_present", "member_id IS NOT NULL"),
    Rule("valid_npi", "provider_npi RLIKE '^[0-9]{10}$'"),
    Rule("service_date_valid", "service_date IS NOT NULL AND service_date <= current_date()"),
    Rule("billed_non_negative", "billed_amount >= 0"),
    Rule("paid_not_above_billed", "paid_amount <= billed_amount"),
    Rule("known_status", "claim_status IN ('PAID', 'DENIED', 'PENDING')"),
]

CLAIM_COLUMNS = [
    "claim_id", "member_id", "provider_npi", "service_date", "diagnosis_code",
    "billed_amount", "paid_amount", "claim_status", "submitted_at", "source_file", "ingest_date",
]


def _text(col: str, upper: bool = False):
    """Trimmed text where blank strings count as missing (NULL)."""
    expr = f"nullif(trim({col}), '')"
    return F.expr(f"upper({expr})" if upper else expr)


def _try_cast(col: str, type_: str):
    """Bad values become NULL (and then fail a rule) instead of crashing the job, even with ANSI mode on."""
    return F.expr(f"try_cast(nullif(trim({col}), '') AS {type_})")


def standardize_claims(df: DataFrame) -> DataFrame:
    """Trim, upper-case and type the raw claim columns."""
    return df.select(
        _text("claim_id", upper=True).alias("claim_id"),
        _text("member_id", upper=True).alias("member_id"),
        _text("provider_npi").alias("provider_npi"),
        _try_cast("service_date", "DATE").alias("service_date"),
        _text("diagnosis_code", upper=True).alias("diagnosis_code"),
        _try_cast("billed_amount", "DECIMAL(12,2)").alias("billed_amount"),
        _try_cast("paid_amount", "DECIMAL(12,2)").alias("paid_amount"),
        _text("claim_status", upper=True).alias("claim_status"),
        _try_cast("submitted_at", "TIMESTAMP").alias("submitted_at"),
        "source_file",
        "ingest_date",
    )


def latest_per_key(df: DataFrame, key: str, order_col: str) -> DataFrame:
    """Keep the newest row per key. Rows with a NULL key are all kept (they get rejected later)."""
    w = Window.partitionBy(key).orderBy(F.col(order_col).desc_nulls_last())
    keyed = (
        df.filter(F.col(key).isNotNull())
        .withColumn("_rn", F.row_number().over(w))
        .filter("_rn = 1")
        .drop("_rn")
    )
    return keyed.unionByName(df.filter(F.col(key).isNull()))


def clean_claims(raw: DataFrame) -> tuple[DataFrame, DataFrame]:
    """bronze claims -> (valid silver claims, rejected claims with reasons)."""
    deduped = latest_per_key(standardize_claims(raw), "claim_id", "submitted_at")
    return apply_rules(deduped, CLAIM_RULES)


# --------------------------------------------------------------------------- silver: members (SCD2)

MEMBER_TRACKED = ["address_line", "city", "state", "zip", "plan_code"]


def standardize_members(df: DataFrame) -> DataFrame:
    return df.select(
        _text("member_id", upper=True).alias("member_id"),
        F.initcap(_text("first_name")).alias("first_name"),
        F.initcap(_text("last_name")).alias("last_name"),
        _try_cast("date_of_birth", "DATE").alias("date_of_birth"),
        _text("gender", upper=True).alias("gender"),
        _text("address_line").alias("address_line"),
        _text("city", upper=True).alias("city"),
        _text("state", upper=True).alias("state"),
        _text("zip").alias("zip"),
        _text("plan_code", upper=True).alias("plan_code"),
        _try_cast("modified_at", "TIMESTAMP").alias("modified_at"),
    )


def with_row_hash(df: DataFrame, cols: list[str]) -> DataFrame:
    parts = [F.coalesce(F.col(c).cast("string"), F.lit("<null>")) for c in cols]
    return df.withColumn("row_hash", F.sha2(F.concat_ws("||", *parts), 256))


def scd2_changes(
    current: DataFrame, incoming: DataFrame, key: str, tracked: list[str], effective_date: str
) -> tuple[DataFrame, DataFrame]:
    """Compare incoming rows with the current dimension.

    Returns (keys_to_close, rows_to_insert):
      - new key            -> insert
      - tracked cols changed -> close the current version and insert a new one
      - unchanged          -> nothing (so reruns are idempotent)
    """
    inc = with_row_hash(incoming, tracked)
    cur = current.filter("is_current").select(key, F.col("row_hash").alias("_current_hash"))
    joined = inc.join(cur, key, "left")
    changed = joined.filter(F.col("_current_hash").isNull() | (F.col("_current_hash") != F.col("row_hash")))
    keys_to_close = changed.filter(F.col("_current_hash").isNotNull()).select(key)
    rows_to_insert = as_scd2_rows(changed.drop("_current_hash"), effective_date)
    return keys_to_close, rows_to_insert


def as_scd2_rows(df: DataFrame, effective_date: str) -> DataFrame:
    return (
        df.withColumn("effective_from", F.lit(effective_date).cast("date"))
        .withColumn("effective_to", F.lit(None).cast("date"))
        .withColumn("is_current", F.lit(True))
    )


# --------------------------------------------------------------------------- silver: providers

PROVIDER_SCHEMA = StructType([
    StructField("number", StringType()),
    StructField("enumeration_type", StringType()),
    StructField("basic", StructType([
        StructField("first_name", StringType()),
        StructField("last_name", StringType()),
        StructField("organization_name", StringType()),
        StructField("status", StringType()),
    ])),
    StructField("taxonomies", ArrayType(StructType([
        StructField("code", StringType()),
        StructField("desc", StringType()),
        StructField("primary", BooleanType()),
        StructField("state", StringType()),
    ]))),
    StructField("addresses", ArrayType(StructType([
        StructField("address_purpose", StringType()),
        StructField("city", StringType()),
        StructField("state", StringType()),
        StructField("postal_code", StringType()),
    ]))),
])


def flatten_providers(raw: DataFrame) -> DataFrame:
    """bronze providers (JSON payload) -> one clean row per NPI, newest version wins."""
    p = raw.select(F.from_json("payload", PROVIDER_SCHEMA).alias("p"), "ingested_at")
    flat = p.select(
        F.col("p.number").alias("provider_npi"),
        F.when(F.col("p.enumeration_type") == "NPI-2", "ORGANIZATION").otherwise("INDIVIDUAL").alias("provider_type"),
        F.coalesce(
            F.col("p.basic.organization_name"),
            F.concat_ws(" ", F.col("p.basic.first_name"), F.col("p.basic.last_name")),
        ).alias("provider_name"),
        F.expr("try_element_at(filter(p.taxonomies, t -> t.primary), 1).desc").alias("primary_specialty"),
        F.expr("try_element_at(filter(p.addresses, a -> a.address_purpose = 'LOCATION'), 1)").alias("loc"),
        "ingested_at",
    ).select(
        "provider_npi", "provider_type", "provider_name", "primary_specialty",
        F.upper(F.col("loc.city")).alias("city"),
        F.upper(F.col("loc.state")).alias("state"),
        F.substring(F.col("loc.postal_code"), 1, 5).alias("zip"),
        "ingested_at",
    )
    return latest_per_key(flat.filter(F.col("provider_npi").isNotNull()), "provider_npi", "ingested_at")


# --------------------------------------------------------------------------- gold


def build_fact_claims(claims: DataFrame, members: DataFrame, providers: DataFrame) -> DataFrame:
    m = members.filter("is_current").select(
        "member_id", "plan_code", F.col("state").alias("member_state")
    )
    p = providers.select(
        "provider_npi", "provider_name", "provider_type", "primary_specialty",
        F.col("state").alias("provider_state"),
    )
    return (
        claims.join(m, "member_id", "left")
        .join(p, "provider_npi", "left")
        .select(
            "claim_id", "member_id", "provider_npi", "service_date",
            F.date_format("service_date", "yyyy-MM").alias("service_month"),
            "diagnosis_code", "claim_status", "billed_amount", "paid_amount",
            (F.col("billed_amount") - F.col("paid_amount")).alias("member_responsibility"),
            "plan_code", "member_state", "provider_name", "provider_type",
            "primary_specialty", "provider_state", "submitted_at",
        )
    )


def provider_monthly(fact: DataFrame) -> DataFrame:
    return (
        fact.groupBy("provider_npi", "provider_name", "primary_specialty", "service_month")
        .agg(
            F.count("*").alias("claim_count"),
            F.sum("billed_amount").alias("total_billed"),
            F.sum("paid_amount").alias("total_paid"),
            F.round(F.avg(F.when(F.col("claim_status") == "DENIED", 1).otherwise(0)), 4).alias("denial_rate"),
        )
    )


def member_cost_summary(fact: DataFrame) -> DataFrame:
    return (
        fact.groupBy("member_id", "plan_code", "member_state")
        .agg(
            F.count("*").alias("claim_count"),
            F.sum("paid_amount").alias("total_paid"),
            F.max("service_date").alias("last_service_date"),
        )
    )
