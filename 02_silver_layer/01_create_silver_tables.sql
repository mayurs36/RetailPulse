-- Databricks notebook source
-- DBTITLE 1,Silver layer concept
-- MAGIC %md
-- MAGIC # Silver Layer — Cleaned & Standardized Data
-- MAGIC
-- MAGIC **Concept — what the Silver layer is.** Silver is the "clean" layer of the medallion architecture.
-- MAGIC Bronze keeps data exactly as received (so you can always reprocess); Silver applies business rules
-- MAGIC so downstream users can trust every row: deduplication, trimming, type-casting, and validation.
-- MAGIC
-- MAGIC ## The cleaning pattern used in this notebook
-- MAGIC
-- MAGIC 1. **Inspect** the bronze table (`DESCRIBE TABLE`, sample rows) to understand its shape and quirks.
-- MAGIC 2. **Build the silver table** with `CREATE OR REPLACE TABLE ... AS SELECT` (CTAS):
-- MAGIC    - `TRIM()` identifiers — so `' C0087'` and `'C0087'` join correctly later
-- MAGIC    - `SELECT DISTINCT` — remove duplicate rows
-- MAGIC    - `CAST(... AS DECIMAL(p,s))` — enforce exact numeric precision
-- MAGIC    - `WHERE` filters — drop rows failing business rules (null/empty IDs, quantity ≤ 0)
-- MAGIC 3. **Verify** — row counts and a sample of the new silver table.
-- MAGIC
-- MAGIC ## Why it matters
-- MAGIC
-- MAGIC Joins break silently on untrimmed keys; duplicates double-count revenue; null keys orphan facts.
-- MAGIC Silver is where you guarantee those never reach the business layer.
-- MAGIC
-- MAGIC > 💡 **What you'll learn:** how to turn a raw bronze table into a trustworthy silver table with CTAS,
-- MAGIC > and how to prove the transformation worked.

-- COMMAND ----------

DESCRIBE TABLE fmcg_catalog.bronze.sales;

-- COMMAND ----------

SELECT *
FROM fmcg_catalog.bronze.sales
LIMIT 10;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Create the cleaned silver.sales table**
-- MAGIC
-- MAGIC One `CREATE OR REPLACE TABLE ... AS SELECT` (CTAS) applies every cleaning rule at once:
-- MAGIC - `TRIM()` on all ID/text columns — removes stray whitespace that would break joins
-- MAGIC - `SELECT DISTINCT` — drops exact duplicate rows
-- MAGIC - `CAST` to DECIMAL — locks in exact money types
-- MAGIC - The `WHERE` clause enforces the business rules: no null/empty keys, `quantity > 0`,
-- MAGIC   positive prices, non-negative amounts
-- MAGIC
-- MAGIC Bronze keeps every row untouched; silver keeps only rows that pass. `CREATE OR REPLACE`
-- MAGIC makes the notebook safely re-runnable from scratch.

-- COMMAND ----------

CREATE OR REPLACE TABLE
fmcg_catalog.silver.sales
USING DELTA
AS

SELECT DISTINCT

    TRIM(transaction_id) AS transaction_id,

    transaction_date,

    TRIM(customer_id) AS customer_id,

    TRIM(product_id) AS product_id,

    TRIM(store_id) AS store_id,

    quantity,

    CAST(unit_price AS DECIMAL(10,2)) AS unit_price,

    discount_pct,

    CAST(sales_amount AS DECIMAL(12,2)) AS sales_amount,

    TRIM(payment_method) AS payment_method,

    source_file

FROM fmcg_catalog.bronze.sales

WHERE
    transaction_id IS NOT NULL
    AND TRIM(transaction_id) <> ''

    AND transaction_date IS NOT NULL

    AND customer_id IS NOT NULL
    AND TRIM(customer_id) <> ''

    AND product_id IS NOT NULL
    AND TRIM(product_id) <> ''

    AND store_id IS NOT NULL
    AND TRIM(store_id) <> ''

    AND quantity > 0

    AND unit_price > 0

    AND sales_amount >= 0;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Verify the silver table**
-- MAGIC
-- MAGIC Row count first: silver should hold every bronze row that passed the cleaning rules.
-- MAGIC Here 2,500 = 2,500 — the bronze sales data was already clean, so silver is a *guarantee*
-- MAGIC this time, not a repair.

-- COMMAND ----------

SELECT COUNT(*) AS silver_records
FROM fmcg_catalog.silver.sales;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Compare bronze vs silver**
-- MAGIC
-- MAGIC The same comparison written two ways — scalar subqueries in one row, and a UNION ALL
-- MAGIC "one row per layer" layout. The number that matters is the *difference*: bronze − silver
-- MAGIC = rows excluded by the business rules. Zero means nothing was dropped; any gap should be
-- MAGIC explainable by the cleaning rules, not a surprise.

-- COMMAND ----------

SELECT
    (SELECT COUNT(*)
     FROM fmcg_catalog.bronze.sales) AS bronze_records,

    (SELECT COUNT(*)
     FROM fmcg_catalog.silver.sales) AS silver_records;

-- COMMAND ----------

SELECT
    'BRONZE' AS layer,
    COUNT(*) AS total_records
FROM fmcg_catalog.bronze.sales

UNION ALL

SELECT
    'SILVER',
    COUNT(*)
FROM fmcg_catalog.silver.sales;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Validate silver.sales**
-- MAGIC
-- MAGIC The acceptance checks return — now run against the cleaned table. All counters should be
-- MAGIC zero **by construction** (the WHERE clause guarantees them), which is the point: re-running
-- MAGIC the bronze checks on silver proves the cleaning did its job. The duplicate check matters
-- MAGIC most: DISTINCT removed *exact* duplicates, but a `transaction_id` appearing twice with
-- MAGIC different values would need row-number deduplication, not DISTINCT.

-- COMMAND ----------

SELECT
    COUNT(*) AS total_records,

    COUNT_IF(transaction_id IS NULL) AS null_transaction_ids,

    COUNT_IF(customer_id IS NULL) AS null_customer_ids,

    COUNT_IF(product_id IS NULL) AS null_product_ids,

    COUNT_IF(quantity <= 0) AS invalid_quantity,

    COUNT_IF(unit_price <= 0) AS invalid_unit_price,

    COUNT_IF(sales_amount < 0) AS invalid_sales_amount

FROM fmcg_catalog.silver.sales;

-- COMMAND ----------

SELECT
    transaction_id,
    COUNT(*) AS duplicate_count
FROM fmcg_catalog.silver.sales
GROUP BY transaction_id
HAVING COUNT(*) > 1;