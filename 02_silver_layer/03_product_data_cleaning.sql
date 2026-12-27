-- Databricks notebook source
-- DBTITLE 1,Product cleaning concept
-- MAGIC %md
-- MAGIC # Silver Cleaning — Products
-- MAGIC
-- MAGIC **Concept.** The products table is a **reference/master table** — small, slowly changing,
-- MAGIC and joined by almost every fact table (`product_id`). Errors here multiply across every report,
-- MAGIC so it must be cleaned most carefully.
-- MAGIC
-- MAGIC ## What to check in product data
-- MAGIC
-- MAGIC - **Trimmed, consistent keys** — `product_id` must match exactly what sales/returns use.
-- MAGIC - **Standardized categories & brands** — `'Beverages'` vs `'beverages '` must collapse to one value,
-- MAGIC   or your category-level revenue reports split silently.
-- MAGIC - **Valid prices** — `unit_price > 0` and stored as `DECIMAL` (never FLOAT for money).
-- MAGIC
-- MAGIC ## Pattern
-- MAGIC
-- MAGIC Inspect bronze → clean & standardize with TRIM/CTAS → create `silver.products` → verify counts
-- MAGIC and confirm every sales `product_id` resolves against it (referential integrity).
-- MAGIC
-- MAGIC > 💡 **What you'll learn:** why master-data quality is the highest-leverage cleaning work in a warehouse.

-- COMMAND ----------

SELECT *
FROM fmcg_catalog.bronze.products;

-- COMMAND ----------

DESCRIBE TABLE fmcg_catalog.bronze.products;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 1 — Identify data quality issues: duplicates**
-- MAGIC
-- MAGIC Duplicate check on `product_id`: a repeated key in a reference table multiplies rows in
-- MAGIC every downstream join. Zero rows = keys are unique.

-- COMMAND ----------

SELECT
    product_id,
    COUNT(*) AS duplicate_count
FROM fmcg_catalog.bronze.products
GROUP BY product_id
HAVING COUNT(*) > 1;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 2 — Check missing values**
-- MAGIC
-- MAGIC `COUNT_IF` per column — a NULL `category`, `brand` or `unit_price` would become a blank
-- MAGIC slice in every gold report. All zeros = complete.

-- COMMAND ----------

SELECT
    COUNT(*) AS total_records,
    COUNT_IF(product_id IS NULL) AS null_product_id,
    COUNT_IF(product_name IS NULL) AS null_product_name,
    COUNT_IF(category IS NULL) AS null_category,
    COUNT_IF(brand IS NULL) AS null_brand,
    COUNT_IF(unit_price IS NULL) AS null_unit_price
FROM fmcg_catalog.bronze.products;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 3 — Check invalid prices**
-- MAGIC
-- MAGIC A product with `unit_price <= 0` is un-sellable — every sales row for it would compute
-- MAGIC nonsense revenue. Zero rows = all prices valid.

-- COMMAND ----------

SELECT *
FROM fmcg_catalog.bronze.products
WHERE unit_price <= 0;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 4 — Create silver.products**
-- MAGIC
-- MAGIC Same recipe as customers: TRIM keys, `INITCAP` category and brand (consistent casing =
-- MAGIC consistent grouping in reports), CAST price to DECIMAL, and `ROW_NUMBER()` dedup keeping
-- MAGIC one row per `product_id`. The CTE pattern keeps the three stages explicit —
-- MAGIC clean → rank → select the survivors.

-- COMMAND ----------

CREATE OR REPLACE TABLE fmcg_catalog.silver.products
USING DELTA
AS

WITH ranked_products AS
(
    SELECT
        TRIM(product_id) AS product_id,

        TRIM(product_name) AS product_name,

        INITCAP(TRIM(category)) AS category,

        INITCAP(TRIM(brand)) AS brand,

        CAST(unit_price AS DECIMAL(10,2)) AS unit_price,

        ROW_NUMBER() OVER (
            PARTITION BY TRIM(product_id)
            ORDER BY product_id
        ) AS rn

    FROM fmcg_catalog.bronze.products

    WHERE product_id IS NOT NULL
      AND TRIM(product_id) <> ''
      AND product_name IS NOT NULL
      AND TRIM(product_name) <> ''
      AND unit_price > 0
)

SELECT
    product_id,
    product_name,
    category,
    brand,
    unit_price

FROM ranked_products
WHERE rn = 1;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 5 — Validate silver.products**
-- MAGIC
-- MAGIC Health check: total = distinct, no nulls, no invalid prices, no duplicate keys.
-- MAGIC 60 / 60 / 0 / 0 / 0 = a trustworthy product dimension, ready for gold's `dim_product`.

-- COMMAND ----------

SELECT
    COUNT(*) AS total_products,

    COUNT(DISTINCT product_id) AS unique_products,

    COUNT_IF(product_id IS NULL) AS null_product_ids,

    COUNT_IF(product_name IS NULL) AS null_product_names,

    COUNT_IF(unit_price <= 0) AS invalid_prices

FROM fmcg_catalog.silver.products;

-- COMMAND ----------

SELECT
    product_id,
    COUNT(*) AS records
FROM fmcg_catalog.silver.products
GROUP BY product_id
HAVING COUNT(*) > 1;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 6 — Compare bronze vs silver**
-- MAGIC
-- MAGIC 60 in, 60 out — cleaning standardized without losing products. The same principle as
-- MAGIC every silver notebook: any row-count difference must be explainable by an explicit rule.

-- COMMAND ----------

SELECT
    'Bronze' AS layer,
    COUNT(*) AS records
FROM fmcg_catalog.bronze.products

UNION ALL

SELECT
    'Silver',
    COUNT(*)
FROM fmcg_catalog.silver.products;