from claimsight.quality import Rule, apply_rules

RULES = [Rule("id_present", "id IS NOT NULL"), Rule("amount_positive", "amount > 0")]


def test_splits_valid_and_rejected(spark):
    df = spark.createDataFrame([("a", 5), ("b", -1), (None, 3)], "id string, amount int")
    valid, rejected = apply_rules(df, RULES)
    assert [r.id for r in valid.collect()] == ["a"]
    reasons = {r.amount: r.dq_failures for r in rejected.collect()}
    assert reasons == {-1: ["amount_positive"], 3: ["id_present"]}


def test_null_counts_as_failure(spark):
    df = spark.createDataFrame([("a", None)], "id string, amount int")
    valid, rejected = apply_rules(df, RULES)
    assert valid.count() == 0
    assert rejected.first().dq_failures == ["amount_positive"]


def test_row_breaking_several_rules_lists_all(spark):
    df = spark.createDataFrame([(None, 0)], "id string, amount int")
    _, rejected = apply_rules(df, RULES)
    assert rejected.first().dq_failures == ["id_present", "amount_positive"]


def test_valid_output_has_no_dq_column(spark):
    df = spark.createDataFrame([("a", 1)], "id string, amount int")
    valid, _ = apply_rules(df, RULES)
    assert "dq_failures" not in valid.columns
