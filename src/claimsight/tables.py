"""Reading and writing Unity Catalog Delta tables. Every write here is idempotent for a run date."""

from __future__ import annotations

import re

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.utils import AnalysisException

from claimsight.transforms import as_scd2_rows, scd2_changes, with_row_hash

SCHEMAS = ("bronze", "silver", "gold", "ops")
_IDENT = re.compile(r"^[a-z][a-z0-9_]*$")


def _check(*parts: str) -> None:
    for part in parts:
        if not _IDENT.match(part):
            raise ValueError(f"Invalid identifier: {part!r}")


def fq(catalog: str, schema: str, table: str) -> str:
    _check(catalog, schema, table)
    return f"{catalog}.{schema}.{table}"


def ensure_schemas(spark: SparkSession, catalog: str) -> None:
    for s in SCHEMAS:
        _check(catalog, s)
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{s}")


def exists(spark: SparkSession, table: str) -> bool:
    return spark.catalog.tableExists(table)


def read_if_present(reader) -> DataFrame | None:
    """Run a file read; return None when the folder for that day doesn't exist (no delivery)."""
    try:
        return reader()
    except AnalysisException as e:
        msg = str(e)
        if "PATH_NOT_FOUND" in msg or "Path does not exist" in msg or "UNABLE_TO_INFER_SCHEMA" in msg:
            return None
        raise


def overwrite_partition(df: DataFrame, table: str, col: str, value: str) -> None:
    """Replace one day's partition. Rerunning the same day gives the same result."""
    spark = df.sparkSession
    if not exists(spark, table):
        df.write.format("delta").partitionBy(col).saveAsTable(table)
        return
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"{col} = '{value}'")
        .option("mergeSchema", "true")
        .saveAsTable(table)
    )


def upsert(df: DataFrame, table: str, key: str, newer_col: str | None = None) -> None:
    """MERGE on key. With newer_col, an existing row is only replaced by a newer version."""
    spark = df.sparkSession
    if not exists(spark, table):
        df.write.format("delta").saveAsTable(table)
        return
    view = f"_upsert_{table.replace('.', '_')}"
    df.createOrReplaceTempView(view)
    condition = f"AND s.{newer_col} >= t.{newer_col}" if newer_col else ""
    spark.sql(f"""
        MERGE INTO {table} t
        USING {view} s
        ON t.{key} = s.{key}
        WHEN MATCHED {condition} THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)


def apply_scd2(incoming: DataFrame, table: str, key: str, tracked: list[str], run_date: str) -> None:
    spark = incoming.sparkSession
    if not exists(spark, table):
        as_scd2_rows(with_row_hash(incoming, tracked), run_date).write.format("delta").saveAsTable(table)
        return
    # Compare against a pinned Delta version: Spark is lazy, so rows_to_insert is computed only
    # at the final append, after the MERGE has changed the table. Time travel keeps the comparison
    # on the pre-MERGE snapshot (works on serverless, where .cache() is not allowed).
    version = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()["version"]
    current = spark.read.option("versionAsOf", version).table(table)
    keys_to_close, rows_to_insert = scd2_changes(current, incoming, key, tracked, run_date)
    keys_to_close.createOrReplaceTempView("_scd2_close")
    spark.sql(f"""
        MERGE INTO {table} t
        USING _scd2_close s
        ON t.{key} = s.{key} AND t.is_current
        WHEN MATCHED THEN UPDATE SET is_current = false, effective_to = DATE'{run_date}'
    """)
    rows_to_insert.write.format("delta").mode("append").saveAsTable(table)


def replace_table(df: DataFrame, table: str) -> None:
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)


def count_where(spark: SparkSession, table: str, where: str = "true") -> int:
    if not exists(spark, table):
        return 0
    return spark.table(table).filter(F.expr(where)).count()
