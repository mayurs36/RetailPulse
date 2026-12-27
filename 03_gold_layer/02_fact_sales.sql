-- Databricks notebook source
-- DBTITLE 1,Fact table and grain concept
-- MAGIC %md
-- MAGIC # Gold Layer — Fact Sales
-- MAGIC
-- MAGIC **Concept — the fact table.** `fact_sales` is the analytical heart of the warehouse:
-- MAGIC **one row per sales transaction** (the *grain*), carrying numeric measures and foreign keys
-- MAGIC to every dimension. Reports never join sales to customers directly — they join
-- MAGIC fact → dim and aggregate.
-- MAGIC
-- MAGIC ## Two questions every fact table must answer
-- MAGIC
-- MAGIC 1. **What is the grain?** — "one row per transaction" here. Every measure must be valid at that grain
-- MAGIC    (`quantity`, `sales_amount` ✔; `customer_lifetime_value` ✘ — that belongs in a dim).
-- MAGIC 2. **What are the keys?** — `customer_id`, `product_id`, `store_id`, (+ date) resolve to the dims
-- MAGIC    built in notebook 01. Keys use INNER JOIN to dims, so rows referencing unknown entities are
-- MAGIC    **excluded by design** — clean facts beat complete-but-dirty facts.
-- MAGIC
-- MAGIC ## What this notebook does
-- MAGIC
-- MAGIC Builds `fmcg_catalog.gold.fact_sales` from `silver.sales`, validating that every key joins
-- MAGIC against the gold dimensions, then verifies row counts.
-- MAGIC
-- MAGIC > 💡 **What you'll learn:** how grain and key-resolution decisions shape every number a
-- MAGIC > dashboard will later show — and why they must be made deliberately.

-- COMMAND ----------

SELECT *
FROM fmcg_catalog.silver.sales
LIMIT 10;

-- COMMAND ----------

SELECT * FROM fmcg_catalog.gold.dim_customer LIMIT 5;

-- COMMAND ----------

SELECT * FROM fmcg_catalog.gold.dim_product LIMIT 5;

-- COMMAND ----------

SELECT * FROM fmcg_catalog.gold.dim_store LIMIT 5;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 1 — Create fact_sales (the star's centre)**
-- MAGIC
-- MAGIC The first real star-schema build: silver.sales (the fact) INNER JOINs all three gold
-- MAGIC dimensions on their business keys. Two deliberate design choices:
-- MAGIC
-- MAGIC - **INNER JOIN** — only sales that resolve against every dimension survive; any orphan
-- MAGIC   would silently vanish (we proved there are none — that's why the silver audit ran first)
-- MAGIC - **No attribute copies** — the fact keeps only keys + measures; category, city, channel
-- MAGIC   live in the dimensions and are pulled in at query time. That's what makes the schema a
-- MAGIC   *star*, not a wide flat table.

-- COMMAND ----------

CREATE OR REPLACE TABLE fmcg_catalog.gold.fact_sales
USING DELTA
AS

SELECT

    s.transaction_id,

    s.transaction_date,

    c.customer_id,

    p.product_id,

    st.store_id,

    s.quantity,

    s.unit_price,

    s.discount_pct,

    s.sales_amount,

    s.payment_method

FROM fmcg_catalog.silver.sales s

INNER JOIN fmcg_catalog.gold.dim_customer c
    ON s.customer_id = c.customer_id

INNER JOIN fmcg_catalog.gold.dim_product p
    ON s.product_id = p.product_id

INNER JOIN fmcg_catalog.gold.dim_store st
    ON s.store_id = st.store_id;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 2 — Validate fact_sales**
-- MAGIC
-- MAGIC Row count (expect 2,500 — all sales survived the joins), duplicate `transaction_id` check,
-- MAGIC and NULL key scan. All clean = the star joins are one-to-one, so aggregations won't
-- MAGIC silently multiply.

-- COMMAND ----------

SELECT COUNT(*) AS total_fact_sales
FROM fmcg_catalog.gold.fact_sales;

-- COMMAND ----------

SELECT
    transaction_id,
    COUNT(*) AS duplicate_count
FROM fmcg_catalog.gold.fact_sales
GROUP BY transaction_id
HAVING COUNT(*) > 1;

-- COMMAND ----------

SELECT
    COUNT_IF(customer_id IS NULL) AS null_customers,
    COUNT_IF(product_id IS NULL) AS null_products,
    COUNT_IF(store_id IS NULL) AS null_stores
FROM fmcg_catalog.gold.fact_sales;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 3 — Compare silver vs gold**
-- MAGIC
-- MAGIC 2,500 = 2,500: every silver sale found its three dimension matches, confirming the
-- MAGIC referential-integrity audit. Had gold been smaller, the difference would equal exactly the
-- MAGIC orphan count — the numbers always reconcile.

-- COMMAND ----------

SELECT
    (SELECT COUNT(*)
     FROM fmcg_catalog.silver.sales) AS silver_records,

    (SELECT COUNT(*)
     FROM fmcg_catalog.gold.fact_sales) AS gold_records;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 4 — Build the first business reports**
-- MAGIC
-- MAGIC This is what the whole medallion journey was for: questions a business user asks,
-- MAGIC answered with simple star-schema joins — fact measures (SUM of quantity, revenue)
-- MAGIC grouped by a dimension attribute.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC _Which product categories generate the highest revenue?_
-- MAGIC
-- MAGIC One fact-to-dimension join, GROUP BY category. Note the subtlety: the join key is
-- MAGIC `product_id`, but the report is by *category* — the dimension translates keys into
-- MAGIC business vocabulary.

-- COMMAND ----------

SELECT
    p.category,
    SUM(f.quantity) AS total_quantity_sold,
    ROUND(SUM(f.sales_amount), 2) AS total_revenue
FROM fmcg_catalog.gold.fact_sales f
INNER JOIN fmcg_catalog.gold.dim_product p
    ON f.product_id = p.product_id
GROUP BY p.category
ORDER BY total_revenue DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC _Which stores generate the highest revenue?_
-- MAGIC
-- MAGIC Same pattern on the store axis: join dim_store, group by store name and city, sum
-- MAGIC revenue. This is the query gold's `vw_store_sales` view later turns into a reusable
-- MAGIC object.

-- COMMAND ----------

SELECT
    st.store_name,
    st.city,
    SUM(f.sales_amount) AS total_revenue

FROM fmcg_catalog.gold.fact_sales f
INNER JOIN fmcg_catalog.gold.dim_store st
    ON f.store_id = st.store_id
GROUP BY
    st.store_name,
    st.city
ORDER BY total_revenue DESC;