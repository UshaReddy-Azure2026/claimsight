"""Row-level data-quality rules: split a DataFrame into valid and rejected rows."""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


@dataclass(frozen=True)
class Rule:
    name: str
    condition: str  # Spark SQL expression that is TRUE for a good row


def apply_rules(df: DataFrame, rules: list[Rule]) -> tuple[DataFrame, DataFrame]:
    """Return (valid, rejected). Rejected rows carry `dq_failures`: the names of every rule they broke.

    A rule whose condition evaluates to NULL counts as broken, so missing values never slip through.
    """
    checks = [F.when(~F.coalesce(F.expr(r.condition), F.lit(False)), F.lit(r.name)) for r in rules]
    flagged = df.withColumn("dq_failures", F.filter(F.array(*checks), lambda x: x.isNotNull()))
    valid = flagged.filter(F.size("dq_failures") == 0).drop("dq_failures")
    rejected = flagged.filter(F.size("dq_failures") > 0)
    return valid, rejected
