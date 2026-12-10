import csv
import io
import json
from importlib import resources

import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    s = (
        SparkSession.builder.master("local[1]")
        .appName("claimsight-unit-tests")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield s
    s.stop()


def _fixture_text(name: str) -> str:
    return resources.files("claimsight.fixtures").joinpath(name).read_text(encoding="utf-8")


def _strings_df(spark, name):
    rows = list(csv.DictReader(io.StringIO(_fixture_text(name))))
    rows = [{k: (v if v != "" else None) for k, v in r.items()} for r in rows]
    return spark.createDataFrame(rows, ", ".join(f"{k} string" for k in rows[0]))


@pytest.fixture
def raw_claims(spark):
    """Fixture claims as bronze would hold them (all text + audit columns)."""
    from pyspark.sql import functions as F

    return (
        _strings_df(spark, "claims.csv")
        .withColumn("source_file", F.lit("claims.csv"))
        .withColumn("ingest_date", F.lit("2026-01-15").cast("date"))
    )


@pytest.fixture
def raw_members(spark):
    return _strings_df(spark, "members.csv")


@pytest.fixture
def raw_providers(spark):
    """Fixture NPI response as bronze holds it: one JSON payload per provider."""
    from pyspark.sql import functions as F

    results = json.loads(_fixture_text("providers.json"))["results"]
    return spark.createDataFrame(
        [(str(r["number"]), json.dumps(r)) for r in results], "npi string, payload string"
    ).withColumn("ingested_at", F.current_timestamp())
