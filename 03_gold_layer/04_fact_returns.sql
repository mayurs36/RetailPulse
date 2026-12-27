-- Databricks notebook source
-- DBTITLE 1,Fact returns concept
-- MAGIC %md
-- MAGIC # Gold Layer — Fact Returns
-- MAGIC
-- MAGIC **Concept — a second transaction fact.** Returns share the same star schema as sales:
-- MAGIC same dimensions, different event. Keeping them as a **separate fact table** (rather than
-- MAGIC negative sales rows) keeps each fact's grain honest and makes return-rate analytics simple:
-- MAGIC
-- MAGIC ```
-- MAGIC return_rate = fact_returns rows / fact_sales rows   (per product, store, or month)
-- MAGIC ```
-- MAGIC
-- MAGIC ## What to notice in this notebook
-- MAGIC
-- MAGIC - Returns have **no customer/product/store IDs of their own** — they inherit them by joining
-- MAGIC   `transaction_id → silver.sales`, then out to the gold dimensions. Facts get context *through* facts.
-- MAGIC - INNER JOINs to dims are the final integrity filter: a return that can't be attributed to a
-- MAGIC   real customer, product and store cannot be analyzed and is deliberately dropped.
-- MAGIC
-- MAGIC > 💡 **What you'll learn:** how related fact tables connect through a shared transaction key —
-- MAGIC > the classic sales/returns, orders/shipments, orders/cancellations pattern.

-- COMMAND ----------

-- DBTITLE 1,Step 1 — Create fact_returns
-- MAGIC %md
-- MAGIC **Step 1 — Create fact_returns (a four-way join)**
-- MAGIC
-- MAGIC The join chain is the lesson: returns know only their `transaction_id`. To place a return
-- MAGIC in the star, it first joins `silver.sales` (to learn who/what/where), then each gold
-- MAGIC dimension to validate and attach the IDs:
-- MAGIC
-- MAGIC ```
-- MAGIC silver.returns → silver.sales (transaction_id) → dim_customer / dim_product / dim_store
-- MAGIC ```
-- MAGIC
-- MAGIC All INNER: a return that can't be fully attributed is unanalysable and is dropped.
-- MAGIC Expected: 100 rows — every return references a real sale.

-- COMMAND ----------

CREATE OR REPLACE TABLE fmcg_catalog.gold.fact_returns
USING DELTA
AS
SELECT
    r.return_id,
    r.return_date,
    r.transaction_id,
    c.customer_id,
    p.product_id,
    st.store_id,
    r.return_qty,
    r.return_reason
FROM fmcg_catalog.silver.returns r
INNER JOIN fmcg_catalog.silver.sales s
    ON r.transaction_id = s.transaction_id
INNER JOIN fmcg_catalog.gold.dim_customer c
    ON s.customer_id = c.customer_id
INNER JOIN fmcg_catalog.gold.dim_product p
    ON s.product_id = p.product_id
INNER JOIN fmcg_catalog.gold.dim_store st
    ON s.store_id = st.store_id;

-- COMMAND ----------

SELECT COUNT(*) AS total_records
FROM fmcg_catalog.gold.fact_returns;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 2 — Check duplicate return IDs** — after the joins, keys must still be unique.
-- MAGIC Zero = the four joins were all one-to-one.

-- COMMAND ----------

SELECT
    return_id,
    COUNT(*) AS record_count
FROM fmcg_catalog.gold.fact_returns
GROUP BY return_id
HAVING COUNT(*) > 1;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 3 — Calculate total returned quantity**
-- MAGIC
-- MAGIC 198 units returned across 100 records — the headline number for the returns story. Fact
-- MAGIC tables answer these "single-row headline" questions with one SUM, no joins needed.

-- COMMAND ----------

SELECT
    SUM(return_qty) AS total_returned_quantity,
    COUNT(*) AS total_return_records
FROM fmcg_catalog.gold.fact_returns;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 4 — Analyze returns by reason**
-- MAGIC
-- MAGIC The quality-team view: EXPIRED 29 / DAMAGED 27 / WRONG ITEM 25 / CUSTOMER CHANGED MIND 19.
-- MAGIC Expired and Damaged dominate — that's an operational finding (supply chain, not customer
-- MAGIC behaviour), which is exactly what a fact_returns dimension-enriched table is for.

-- COMMAND ----------

SELECT
    return_reason,
    COUNT(*) AS return_count,
    SUM(return_qty) AS total_returned_quantity
FROM fmcg_catalog.gold.fact_returns
GROUP BY return_reason
ORDER BY return_count DESC;