from decimal import Decimal

from claimsight import transforms as X


def test_clean_claims_on_fixture(raw_claims):
    valid, rejected = X.clean_claims(raw_claims)
    assert sorted(r.claim_id for r in valid.collect()) == [f"C00{i}" for i in range(1, 8)]
    reasons = {r.claim_id: sorted(r.dq_failures) for r in rejected.collect()}
    assert reasons == {"C008": ["member_id_present"], "C009": ["paid_not_above_billed", "valid_npi"]}


def test_duplicate_keeps_latest_and_is_cleaned(raw_claims):
    valid, _ = X.clean_claims(raw_claims)
    c003 = valid.filter("claim_id = 'C003'").collect()
    assert len(c003) == 1
    assert c003[0].paid_amount == Decimal("420.00")
    assert c003[0].member_id == "M003"


def test_status_is_upper_cased(raw_claims):
    valid, _ = X.clean_claims(raw_claims)
    assert valid.filter("claim_id = 'C006'").first().claim_status == "PENDING"


def test_unparseable_values_are_rejected_not_crashing(spark):
    df = spark.createDataFrame(
        [("C1", "M1", "1234567890", "not-a-date", "I10", "abc", "1", "PAID", "2026-01-01T00:00:00", "f", None)],
        ", ".join(f"{c} string" for c in [
            "claim_id", "member_id", "provider_npi", "service_date", "diagnosis_code",
            "billed_amount", "paid_amount", "claim_status", "submitted_at", "source_file", "ingest_date",
        ]),
    )
    valid, rejected = X.clean_claims(df)
    assert valid.count() == 0
    assert set(rejected.first().dq_failures) >= {"service_date_valid", "billed_non_negative"}


def test_null_keys_are_not_collapsed_by_dedupe(spark):
    df = spark.createDataFrame([(None, 1), (None, 2), ("A", 1), ("A", 2)], "k string, v int")
    out = X.latest_per_key(df, "k", "v")
    assert sorted((r.k, r.v) for r in out.collect() if r.k) == [("A", 2)]
    assert out.filter("k IS NULL").count() == 2


def test_flatten_providers(raw_providers):
    rows = {r.provider_npi: r for r in X.flatten_providers(raw_providers).collect()}
    assert set(rows) == {"1234567890", "1987654321", "1122334455"}
    anita = rows["1234567890"]
    assert (anita.provider_name, anita.provider_type, anita.city, anita.zip) == (
        "ANITA SHARMA", "INDIVIDUAL", "NEW YORK", "10016")
    assert rows["1987654321"].primary_specialty == "Pulmonary Disease"
    clinic = rows["1122334455"]
    assert (clinic.provider_name, clinic.provider_type) == ("SUNRISE ORTHO CLINIC", "ORGANIZATION")


def test_scd2_new_changed_and_unchanged(spark, raw_members):
    members = X.standardize_members(raw_members)
    current = X.as_scd2_rows(X.with_row_hash(members, X.MEMBER_TRACKED), "2026-01-01")

    # M001 moves house, M002 only gets a new first name (not tracked), M006 is new
    incoming = (
        members.filter("member_id IN ('M001', 'M002')")
        .selectExpr("*")
        .withColumnRenamed("address_line", "old_address")
    )
    from pyspark.sql import functions as F

    incoming = incoming.withColumn(
        "address_line", F.when(F.col("member_id") == "M001", F.lit("99 New Rd")).otherwise(F.col("old_address"))
    ).withColumn(
        "first_name", F.when(F.col("member_id") == "M002", F.lit("Arjun K")).otherwise(F.col("first_name"))
    ).drop("old_address").select(members.columns)
    new_member = spark.createDataFrame(
        [("M006", "Lina", "Das", None, "F", "1 Main St", "BOSTON", "MA", "02108", "GOLD", None)], members.schema
    )
    incoming = incoming.unionByName(new_member)

    close, insert = X.scd2_changes(current, incoming, "member_id", X.MEMBER_TRACKED, "2026-02-01")
    assert sorted(r.member_id for r in close.collect()) == ["M001"]
    inserted = {r.member_id: r for r in insert.collect()}
    assert sorted(inserted) == ["M001", "M006"]
    assert inserted["M001"].address_line == "99 New Rd"
    assert str(inserted["M001"].effective_from) == "2026-02-01"
    assert inserted["M001"].is_current is True


def test_scd2_rerun_with_same_data_changes_nothing(raw_members):
    members = X.standardize_members(raw_members)
    current = X.as_scd2_rows(X.with_row_hash(members, X.MEMBER_TRACKED), "2026-01-01")
    close, insert = X.scd2_changes(current, members, "member_id", X.MEMBER_TRACKED, "2026-01-02")
    assert close.count() == 0
    assert insert.count() == 0
