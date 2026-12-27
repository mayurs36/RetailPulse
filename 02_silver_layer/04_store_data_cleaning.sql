-- Databricks notebook source
-- DBTITLE 1,Store cleaning concept
-- MAGIC %md
-- MAGIC # Silver Cleaning — Stores
-- MAGIC
-- MAGIC **Concept.** Stores are another **dimension/master table** — one row per physical store,
-- MAGIC used to slice every metric by region, city or store. Dirty store data shows up as
-- MAGIC "phantom regions" in dashboards.
-- MAGIC
-- MAGIC ## What to check in store data
-- MAGIC
-- MAGIC - **One row per store** — `store_id` must be unique; duplicates double-count store performance.
-- MAGIC - **Standardized geography** — consistent city/region/state spelling (TRIM + INITCAP).
-- MAGIC - **Valid attributes** — opening date not in the future, no null store IDs.
-- MAGIC
-- MAGIC ## Pattern
-- MAGIC
-- MAGIC Inspect bronze → deduplicate on `store_id` → standardize text columns → create `silver.stores` →
-- MAGIC verify row count matches the number of distinct stores in bronze.
-- MAGIC
-- MAGIC > 💡 **What you'll learn:** how dimension-table cleaning differs from fact-table cleaning:
-- MAGIC > uniqueness of the key matters more than anything else.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 1 — Inspect the bronze stores table**
-- MAGIC
-- MAGIC Only 15 rows — read them all. Look for: inconsistent city/channel casing, whitespace in
-- MAGIC IDs, and whether every channel value is a known category. `DESCRIBE TABLE` confirms the four
-- MAGIC columns silver will inherit.

-- COMMAND ----------

SELECT *
FROM fmcg_catalog.bronze.stores;

-- COMMAND ----------

DESCRIBE TABLE fmcg_catalog.bronze.stores;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 2 — Identify data-quality issues**
-- MAGIC
-- MAGIC For a dimension, two checks matter most: **uniqueness of the key** and **completeness of
-- MAGIC the attributes** — both run below, followed by a NULL scan across every column.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Duplicate check** — `GROUP BY store_id HAVING COUNT(*) > 1`. A repeated store key would
-- MAGIC double every store's sales in gold. Zero rows = keys are unique.

-- COMMAND ----------

SELECT
    store_id,
    COUNT(*) AS duplicate_count
FROM fmcg_catalog.bronze.stores
GROUP BY store_id
HAVING COUNT(*) > 1;

-- COMMAND ----------

SELECT
    COUNT(*) AS total_records,
    COUNT_IF(store_id IS NULL) AS null_store_id,
    COUNT_IF(store_name IS NULL) AS null_store_name,
    COUNT_IF(city IS NULL) AS null_city,
    COUNT_IF(channel IS NULL) AS null_channel
FROM fmcg_catalog.bronze.stores;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 3 — Check the channel distribution**
-- MAGIC
-- MAGIC A `GROUP BY` over channel values is a cheap *domain* check: it exposes unknown or
-- MAGIC misspelled categories (e.g. "E-commerce" vs "Ecommerce") before they become broken report
-- MAGIC slices. Here: Modern Trade 7 / General Trade 4 / E-commerce 4 — all expected values.

-- COMMAND ----------

SELECT
    channel,
    COUNT(*) AS store_count
FROM fmcg_catalog.bronze.stores
GROUP BY channel
ORDER BY store_count DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 4 — Create silver.stores**
-- MAGIC
-- MAGIC The familiar recipe: TRIM the key, `INITCAP` store name and city, `UPPER` the channel,
-- MAGIC and `ROW_NUMBER()` dedup keeping `rn = 1` per store_id. Geography and channel casing
-- MAGIC become consistent so gold's city- and channel-level reports group correctly.

-- COMMAND ----------

CREATE OR REPLACE TABLE fmcg_catalog.silver.stores
USING DELTA
AS

WITH ranked_stores AS
(
    SELECT
        TRIM(store_id) AS store_id,

        INITCAP(TRIM(store_name)) AS store_name,

        INITCAP(TRIM(city)) AS city,

        UPPER(TRIM(channel)) AS channel,

        ROW_NUMBER() OVER (
            PARTITION BY TRIM(store_id)
            ORDER BY store_id
        ) AS rn

    FROM fmcg_catalog.bronze.stores

    WHERE store_id IS NOT NULL
      AND TRIM(store_id) <> ''

      AND store_name IS NOT NULL
      AND TRIM(store_name) <> ''

      AND city IS NOT NULL
      AND TRIM(city) <> ''

      AND channel IS NOT NULL
      AND TRIM(channel) <> ''
)

SELECT
    store_id,
    store_name,
    city,
    channel

FROM ranked_stores
WHERE rn = 1;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 5 — Validate silver.stores**
-- MAGIC
-- MAGIC Uniqueness + completeness + duplicate re-check on the cleaned table.
-- MAGIC 15 / 15 / 0 / 0 / 0 / 0 = a dimension you can join against without surprises.

-- COMMAND ----------

SELECT
    COUNT(*) AS total_stores,

    COUNT(DISTINCT store_id) AS unique_stores,

    COUNT_IF(store_id IS NULL) AS null_store_ids,

    COUNT_IF(store_name IS NULL) AS null_store_names,

    COUNT_IF(city IS NULL) AS null_cities,

    COUNT_IF(channel IS NULL) AS null_channels

FROM fmcg_catalog.silver.stores;

-- COMMAND ----------

SELECT
    store_id,
    COUNT(*) AS duplicate_count
FROM fmcg_catalog.silver.stores
GROUP BY store_id
HAVING COUNT(*) > 1;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 6 — Compare bronze vs silver**
-- MAGIC
-- MAGIC 15 in, 15 out — no store lost, all values standardized. Every silver notebook ends with
-- MAGIC this reconciliation for the same reason: an unexplained row-count change is a bug until
-- MAGIC proven otherwise.

-- COMMAND ----------

SELECT
    'Bronze' AS layer,
    COUNT(*) AS records
FROM fmcg_catalog.bronze.stores

UNION ALL

SELECT
    'Silver',
    COUNT(*)
FROM fmcg_catalog.silver.stores;