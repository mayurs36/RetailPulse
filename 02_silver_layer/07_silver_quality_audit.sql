-- Databricks notebook source
-- DBTITLE 1,Data quality audit concept
-- MAGIC %md
-- MAGIC # Silver Layer — Data Quality Audit
-- MAGIC
-- MAGIC **Concept.** Cleaning code runs once; an **audit** proves the layer stays correct.
-- MAGIC A quality audit re-checks every silver table against a fixed set of rules and reports
-- MAGIC row counts, violations and drift — the safety net before data reaches Gold and BI.
-- MAGIC
-- MAGIC ## The audit checklist (used throughout this notebook)
-- MAGIC
-- MAGIC | Check | Question it answers |
-- MAGIC |---|---|
-- MAGIC | Row-count reconciliation | Did bronze → silver drop more rows than the business rules explain? |
-- MAGIC | Uniqueness | Is the business key (e.g. `transaction_id`, `store_id`) truly unique? |
-- MAGIC | NULL / blank scan | Do required columns contain nulls or empty strings? |
-- MAGIC | Referential integrity | Does every foreign key (product_id, store_id, …) resolve? |
-- MAGIC | Range / business rules | Are quantities, prices, dates within valid ranges? |
-- MAGIC
-- MAGIC ## Why it matters
-- MAGIC
-- MAGIC A wrong number in a dashboard is a **trust** problem — after one, users question every report.
-- MAGIC Audits turn cleaning from a one-time fix into a repeatable guarantee.
-- MAGIC
-- MAGIC > 💡 **What you'll learn:** how to write reusable SQL audit queries you can re-run after every load.

-- COMMAND ----------

SHOW TABLES IN fmcg_catalog.silver;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Consolidated record count**
-- MAGIC
-- MAGIC The six silver tables at a glance. Compare against bronze: sales 2,500 / customers 120 /
-- MAGIC products 60 / stores 15 / **inventory 298** (bronze had 300 — the two impossible-stock rows
-- MAGIC found in the inventory notebook were dropped) / returns 100. This is the audit's first
-- MAGIC payoff: you can *explain* every difference between the layers.

-- COMMAND ----------

SELECT 'sales' AS table_name, COUNT(*) AS records
FROM fmcg_catalog.silver.sales

UNION ALL

SELECT 'customers', COUNT(*)
FROM fmcg_catalog.silver.customers

UNION ALL

SELECT 'products', COUNT(*)
FROM fmcg_catalog.silver.products

UNION ALL

SELECT 'stores', COUNT(*)
FROM fmcg_catalog.silver.stores

UNION ALL

SELECT 'inventory', COUNT(*)
FROM fmcg_catalog.silver.inventory

UNION ALL

SELECT 'returns', COUNT(*)
FROM fmcg_catalog.silver.returns;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Validate referential integrity (silver-wide)**
-- MAGIC
-- MAGIC One query, three anti-joins: every sales row LEFT JOINs all three dimensions, and any row
-- MAGIC with a NULL dimension key is an orphan. 0 orphans = silver.sales is fully attributable —
-- MAGIC gold's INNER JOINs will keep every sale.

-- COMMAND ----------

SELECT
    COUNT(*) AS orphan_sales_records
FROM fmcg_catalog.silver.sales s

LEFT JOIN fmcg_catalog.silver.customers c
    ON s.customer_id = c.customer_id

LEFT JOIN fmcg_catalog.silver.products p
    ON s.product_id = p.product_id

LEFT JOIN fmcg_catalog.silver.stores st
    ON s.store_id = st.store_id

WHERE
    c.customer_id IS NULL
    OR p.product_id IS NULL
    OR st.store_id IS NULL;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Create a Silver business-quality report**
-- MAGIC
-- MAGIC The uniqueness report: total vs distinct business key per table. Equal values across the
-- MAGIC board means every table has a unique key — the precondition for gold's star schema.

-- COMMAND ----------

SELECT
    'Sales' AS table_name,
    COUNT(*) AS total_records,
    COUNT(DISTINCT transaction_id) AS unique_records
FROM fmcg_catalog.silver.sales

UNION ALL

SELECT
    'Customers',
    COUNT(*),
    COUNT(DISTINCT customer_id)
FROM fmcg_catalog.silver.customers

UNION ALL

SELECT
    'Products',
    COUNT(*),
    COUNT(DISTINCT product_id)
FROM fmcg_catalog.silver.products

UNION ALL

SELECT
    'Stores',
    COUNT(*),
    COUNT(DISTINCT store_id)
FROM fmcg_catalog.silver.stores

UNION ALL

SELECT
    'Inventory',
    COUNT(*),
    COUNT(DISTINCT snapshot_id)
FROM fmcg_catalog.silver.inventory

UNION ALL

SELECT
    'Returns',
    COUNT(*),
    COUNT(DISTINCT return_id)
FROM fmcg_catalog.silver.returns;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Understand advanced SQL ranking functions**
-- MAGIC
-- MAGIC A bonus skill cell: the three ranking window functions side by side on product prices —
-- MAGIC - `ROW_NUMBER()` — always unique; arbitrary tie-break (this is what dedup used)
-- MAGIC - `RANK()` — ties share a rank, then the next rank is skipped
-- MAGIC - `DENSE_RANK()` — ties share a rank, no gaps
-- MAGIC
-- MAGIC Knowing which to use — dedup (ROW_NUMBER), leaderboards with gaps (RANK), top-N without
-- MAGIC skips (DENSE_RANK) — is a core SQL skill.

-- COMMAND ----------

SELECT
    product_id,
    unit_price,

    ROW_NUMBER() OVER (
        ORDER BY unit_price DESC
    ) AS row_num,

    RANK() OVER (
        ORDER BY unit_price DESC
    ) AS price_rank,

    DENSE_RANK() OVER (
        ORDER BY unit_price DESC
    ) AS dense_price_rank

FROM fmcg_catalog.silver.products;