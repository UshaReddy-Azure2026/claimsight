-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 01 · Explore the ClaimSight tables
-- MAGIC
-- MAGIC This notebook only **reads**. Run it top to bottom (Run all) on **Serverless** compute.
-- MAGIC
-- MAGIC You will walk through every layer the daily job builds:
-- MAGIC
-- MAGIC | Layer | Schema | Purpose |
-- MAGIC |---|---|---|
-- MAGIC | 🥉 Bronze | `bronze` | Raw copy of what arrived. Every column is text, plus audit columns. |
-- MAGIC | 🥈 Silver | `silver` | Cleaned, typed, de-duplicated, validated. Bad rows are quarantined. |
-- MAGIC | 🥇 Gold | `gold` | Business-ready facts and summaries. |
-- MAGIC | ✅ Ops | `ops` | Data-quality results of each run. |
-- MAGIC
-- MAGIC The code that builds these tables lives in `src/claimsight/` (the job runs it as a Python wheel).
-- MAGIC Notebook **02_etl_walkthrough** runs that same code step by step.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. What is in the catalog?
-- MAGIC Unity Catalog names are **catalog.schema.table**. Each environment has its own catalog:
-- MAGIC `claimsight_dev`, `claimsight_test`, `claimsight_prod`.

-- COMMAND ----------

USE CATALOG claimsight_dev;

SELECT table_schema, table_name, table_type, created
FROM information_schema.tables
WHERE table_schema IN ('bronze', 'silver', 'gold', 'ops')
ORDER BY table_schema, table_name;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Row counts per layer
-- MAGIC Notice how rows **flow**: 303 raw claims → 297 valid + some rejected → 297 in gold.

-- COMMAND ----------

SELECT 'bronze.claims_raw' AS table_name, COUNT(*) AS row_count FROM bronze.claims_raw
UNION ALL SELECT 'silver.claims',            COUNT(*) FROM silver.claims
UNION ALL SELECT 'silver.claims_rejected',   COUNT(*) FROM silver.claims_rejected
UNION ALL SELECT 'gold.fact_claims',         COUNT(*) FROM gold.fact_claims
UNION ALL SELECT 'bronze.members_raw',       COUNT(*) FROM bronze.members_raw
UNION ALL SELECT 'silver.members',           COUNT(*) FROM silver.members
UNION ALL SELECT 'bronze.providers_raw',     COUNT(*) FROM bronze.providers_raw
UNION ALL SELECT 'silver.providers',         COUNT(*) FROM silver.providers;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. 🥉 Bronze: raw, as it arrived
-- MAGIC * Every value is a **string**, even amounts and dates. Bronze must never fail on bad data.
-- MAGIC * Audit columns added by the job: `source_file` (which file), `ingest_date` (which run date, also the partition), `ingested_at` (when).

-- COMMAND ----------

DESCRIBE TABLE bronze.claims_raw;

-- COMMAND ----------

SELECT * FROM bronze.claims_raw LIMIT 10;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Which files fed today's load? (Two files from the same vendor would both show up here.)

-- COMMAND ----------

SELECT ingest_date, source_file, COUNT(*) AS rows_loaded
FROM bronze.claims_raw
GROUP BY ingest_date, source_file
ORDER BY ingest_date DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Providers arrive from the NPI API as nested JSON. Bronze keeps **one row per provider** with the full record in `payload`.

-- COMMAND ----------

SELECT npi, LEFT(payload, 300) AS payload_start, source_file FROM bronze.providers_raw LIMIT 5;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. 🥈 Silver: clean and trustworthy
-- MAGIC Compare the column **types** with bronze: dates are `DATE`, amounts are `DECIMAL`.

-- COMMAND ----------

DESCRIBE TABLE silver.claims;

-- COMMAND ----------

SELECT * FROM silver.claims ORDER BY claim_id LIMIT 10;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Quarantine: the rejected rows and *why* they failed
-- MAGIC `dq_failures` lists every rule a row broke. The 7 rules are in `src/claimsight/transforms.py` (`CLAIM_RULES`).

-- COMMAND ----------

SELECT claim_id, member_id, provider_npi, service_date, billed_amount, paid_amount, claim_status, dq_failures
FROM silver.claims_rejected;

-- COMMAND ----------

SELECT failed_rule, COUNT(*) AS rows_failed
FROM silver.claims_rejected
LATERAL VIEW explode(dq_failures) AS failed_rule
GROUP BY failed_rule
ORDER BY rows_failed DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Members: SCD Type 2 (history is kept)
-- MAGIC * `effective_from` / `effective_to`: when this version was valid.
-- MAGIC * `is_current = true`: the latest version.
-- MAGIC * `row_hash`: a fingerprint of the tracked columns (address, city, state, zip, plan). A changed hash means a new version.
-- MAGIC
-- MAGIC Today every member has one version. Try the exercise at the end to create a second one.

-- COMMAND ----------

SELECT member_id, first_name, state, plan_code, effective_from, effective_to, is_current, LEFT(row_hash, 12) AS hash_start
FROM silver.members
ORDER BY member_id, effective_from;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Providers: nested JSON flattened into columns (SCD Type 1, latest version only)

-- COMMAND ----------

SELECT * FROM silver.providers LIMIT 10;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5. 🥇 Gold: what business users query
-- MAGIC `fact_claims` = each valid claim + member details + provider details + calculated columns
-- MAGIC (`service_month`, `member_responsibility = billed - paid`).

-- COMMAND ----------

SELECT * FROM gold.fact_claims LIMIT 10;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Example business questions:

-- COMMAND ----------

-- How much was billed and paid per claim status?
SELECT claim_status, COUNT(*) AS claims, SUM(billed_amount) AS billed, SUM(paid_amount) AS paid
FROM gold.fact_claims
GROUP BY claim_status;

-- COMMAND ----------

-- Monthly totals per provider (pre-aggregated by the job)
SELECT * FROM gold.provider_monthly ORDER BY total_paid DESC;

-- COMMAND ----------

-- What did each member cost?
SELECT * FROM gold.member_cost_summary ORDER BY total_paid DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 6. ✅ Data-quality gate results
-- MAGIC Written by the last task of the job. A `FAIL` makes the job (and the ADF pipeline) fail. A `WARN` is only reported.

-- COMMAND ----------

SELECT * FROM ops.dq_results ORDER BY checked_at DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 7. Delta Lake: every write is versioned
-- MAGIC Every MERGE or overwrite creates a new **version**. That gives an audit trail and **time travel**
-- MAGIC (the SCD2 code uses time travel to compare against the table *before* its own MERGE).

-- COMMAND ----------

DESCRIBE HISTORY silver.claims;

-- COMMAND ----------

-- Read the table as it was at its first version
SELECT COUNT(*) AS rows_in_version_0 FROM silver.claims VERSION AS OF 0;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 8. Prove the pipeline lost nothing
-- MAGIC Every raw claim ends up **either** in silver **or** in quarantine. Duplicates collapse to one row per `claim_id`.

-- COMMAND ----------

SELECT
  (SELECT COUNT(DISTINCT claim_id) FROM bronze.claims_raw WHERE claim_id IS NOT NULL) AS distinct_raw_claim_ids,
  (SELECT COUNT(*) FROM silver.claims)                                                 AS valid_in_silver,
  (SELECT COUNT(*) FROM silver.claims_rejected)                                        AS rejected;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 🧪 Exercise: watch SCD2 happen
-- MAGIC 1. In the Azure portal, open the SQL database `sqldb-claimsight-source` → **Query editor** and run:
-- MAGIC    ```sql
-- MAGIC    UPDATE dbo.members SET state = 'TX', modified_at = SYSUTCDATETIME() WHERE member_id = 'M001';
-- MAGIC    ```
-- MAGIC 2. In ADF Studio, run `pl_master_daily` (**Add trigger → Trigger now**) with today's date.
-- MAGIC 3. Re-run section 4 of this notebook. M001 now has **two rows**: the old one closed (`is_current = false`) and a new current one.
