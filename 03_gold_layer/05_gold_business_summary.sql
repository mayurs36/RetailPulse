-- Databricks notebook source
-- DBTITLE 1,Business summary concept
-- MAGIC %md
-- MAGIC # Gold Layer — Business Summary Queries
-- MAGIC
-- MAGIC **Concept.** This notebook is where the star schema **pays off**: every business question
-- MAGIC becomes `fact table + JOIN to a dimension + GROUP BY an attribute + aggregate a measure`.
-- MAGIC No cleaning logic, no case handling — pure analysis.
-- MAGIC
-- MAGIC ## The universal analytical query shape
-- MAGIC
-- MAGIC ```
-- MAGIC SELECT   dim.attribute,        -- how you slice (category, region, month)
-- MAGIC          SUM(fact.measure)    -- what you measure (revenue, quantity)
-- MAGIC FROM     fact_sales f
-- MAGIC JOIN     dim_product p USING (product_id)
-- MAGIC GROUP BY dim.attribute
-- MAGIC ORDER BY 2 DESC;
-- MAGIC ```
-- MAGIC
-- MAGIC Every report in this notebook (by category, by store, by month, by payment method …)
-- MAGIC is that same skeleton with different names plugged in.
-- MAGIC
-- MAGIC > 💡 **What you'll learn:** to read any business question and immediately see which dimension
-- MAGIC > to slice on and which measure to aggregate — the everyday skill of analytics engineering.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Report 1 — Sales performance by product category**
-- MAGIC
-- MAGIC The business summary begins: transactions, units and revenue per category. Home Care
-- MAGIC (≈1.53M) narrowly leads Packaged Food (≈1.51M), while Personal Care and Snacks are about
-- MAGIC half that. Every report in this notebook is one fact × one dimension join — the star
-- MAGIC schema makes each new question cheap to ask.

-- COMMAND ----------

SELECT
    p.category,
    COUNT(*) AS total_transactions,
    SUM(f.quantity) AS total_units_sold,
    ROUND(SUM(f.sales_amount), 2) AS total_revenue
FROM fmcg_catalog.gold.fact_sales f
JOIN fmcg_catalog.gold.dim_product p
    ON f.product_id = p.product_id
GROUP BY p.category
ORDER BY total_revenue DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Report 2 — Sales performance by store**
-- MAGIC
-- MAGIC The same measures on the store axis: Store 13 leads (~459K), Store 11 trails (~319K) —
-- MAGIC a fairly tight band, no single point of failure. Note the GROUP BY includes store_id
-- MAGIC *and* store_name, so two stores sharing a name would stay separate rows.

-- COMMAND ----------

SELECT
    st.store_id,
    st.store_name,
    COUNT(*) AS total_transactions,
    SUM(f.quantity) AS total_units_sold,
    ROUND(SUM(f.sales_amount), 2) AS total_revenue
FROM fmcg_catalog.gold.fact_sales f
JOIN fmcg_catalog.gold.dim_store st
    ON f.store_id = st.store_id
GROUP BY st.store_id, st.store_name
ORDER BY total_revenue DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Report 3 — Returns summary**
-- MAGIC
-- MAGIC Units lost to returns by reason: EXPIRED (60 units) is the biggest hole — worth an
-- MAGIC expiry-management investigation. This is the "so what" layer of gold: numbers plus the
-- MAGIC action they suggest.

-- COMMAND ----------

SELECT
    return_reason,
    COUNT(*) AS return_records,
    SUM(return_qty) AS returned_units
FROM fmcg_catalog.gold.fact_returns
GROUP BY return_reason
ORDER BY returned_units DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Report 4 — Sales by store (again, deliberately)**
-- MAGIC
-- MAGIC This repeats Report 2 almost verbatim — and that's the lesson: copy-pasted SQL *drifts*.
-- MAGIC The same business question now lives in two places, so a future fix must be applied twice.
-- MAGIC The next notebook's answer — **views** like `vw_store_sales` — is exactly how repeated
-- MAGIC queries get factored into one reusable, governed object.

-- COMMAND ----------

SELECT
    st.store_id,
    st.store_name,
    COUNT(*) AS total_transactions,
    SUM(f.quantity) AS total_units_sold,
    ROUND(SUM(f.sales_amount), 2) AS total_revenue
FROM fmcg_catalog.gold.fact_sales f
JOIN fmcg_catalog.gold.dim_store st
    ON f.store_id = st.store_id
GROUP BY
    st.store_id,
    st.store_name
ORDER BY total_revenue DESC;