from decimal import Decimal

from pyspark.sql import functions as F

from claimsight import transforms as X


def _gold(raw_claims, raw_members, raw_providers):
    claims, _ = X.clean_claims(raw_claims)
    members = X.as_scd2_rows(X.with_row_hash(X.standardize_members(raw_members), X.MEMBER_TRACKED), "2026-01-15")
    providers = X.flatten_providers(raw_providers)
    return X.build_fact_claims(claims, members, providers)


def test_fact_has_one_row_per_claim(raw_claims, raw_members, raw_providers):
    fact = _gold(raw_claims, raw_members, raw_providers)
    assert fact.count() == 7
    assert fact.select("claim_id").distinct().count() == 7
    assert fact.agg(F.sum("billed_amount")).first()[0] == Decimal("5150.50")
    assert fact.filter("provider_name IS NULL OR plan_code IS NULL").count() == 0


def test_member_responsibility(raw_claims, raw_members, raw_providers):
    fact = _gold(raw_claims, raw_members, raw_providers)
    assert fact.filter("claim_id = 'C001'").first().member_responsibility == Decimal("200.00")


def test_provider_monthly(raw_claims, raw_members, raw_providers):
    pm = {r.provider_npi: r for r in X.provider_monthly(_gold(raw_claims, raw_members, raw_providers)).collect()}
    p = pm["1234567890"]
    assert (p.service_month, p.claim_count, p.total_billed, p.total_paid, p.denial_rate) == (
        "2026-01", 3, Decimal("2250.00"), Decimal("1200.00"), 0.3333)
    assert pm["1122334455"].denial_rate == 0.0


def test_only_current_member_version_is_joined(spark, raw_claims, raw_members, raw_providers):
    claims, _ = X.clean_claims(raw_claims)
    members = X.as_scd2_rows(X.with_row_hash(X.standardize_members(raw_members), X.MEMBER_TRACKED), "2026-01-01")
    old_version = members.filter("member_id = 'M001'").withColumn("is_current", F.lit(False)) \
        .withColumn("plan_code", F.lit("OLD"))
    fact = X.build_fact_claims(claims, members.unionByName(old_version), X.flatten_providers(raw_providers))
    assert fact.count() == 7
    assert fact.filter("member_id = 'M001'").select("plan_code").distinct().collect()[0][0] == "GOLD"
