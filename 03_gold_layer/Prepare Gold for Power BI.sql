-- Databricks notebook source
-- DBTITLE 1,Serving layer for Power BI concept
-- MAGIC %md
-- MAGIC # Preparing Gold for Power BI
-- MAGIC
-- MAGIC **Concept — the serving layer.** BI tools should not join across six tables themselves:
-- MAGIC they work best against a few **wide, pre-joined, pre-aggregated objects**. In Databricks that
-- MAGIC serving layer is usually built with **views** (`CREATE VIEW`) that join facts to dimensions
-- MAGIC once, centrally — so every consumer sees identical business logic.
-- MAGIC
-- MAGIC ## Views vs tables for BI
-- MAGIC
-- MAGIC | | View | Table |
-- MAGIC |---|---|---|
-- MAGIC | Storage | None — query runs at access time | Materialized |
-- MAGIC | Freshness | Always current | As of last load |
-- MAGIC | Best for | Small/medium BI datasets | Heavy pre-aggregations |
-- MAGIC
-- MAGIC ## What this notebook does
-- MAGIC
-- MAGIC Creates gold views like `vw_category_sales` — category, transactions, units, revenue, AOV —
-- MAGIC exactly the shapes a dashboard or Power BI import expects to consume as a single table.
-- MAGIC
-- MAGIC > 💡 **What you'll learn:** how to be the interface between the warehouse and the BI tool —
-- MAGIC > the last engineering step before visualization.

-- COMMAND ----------

-- DBTITLE 1,Step 1 — category sales view
-- MAGIC %md
-- MAGIC **Step 1 — Create the category sales reporting view (`vw_category_sales`)**
-- MAGIC
-- MAGIC A view stores only the *query*, not the data. This one joins fact_sales to dim_product
-- MAGIC and aggregates per category — the same query from the business summary, now given a
-- MAGIC permanent, reusable home. `CREATE OR REPLACE` makes it safely re-runnable as the logic
-- MAGIC evolves. The SELECT right after is the contract test: whatever the view returns is what
-- MAGIC Power BI will import.

-- COMMAND ----------

CREATE OR REPLACE VIEW fmcg_catalog.gold.vw_category_sales
AS
SELECT
    p.category,
    COUNT(*) AS total_transactions,
    SUM(f.quantity) AS total_units_sold,
    ROUND(SUM(f.sales_amount), 2) AS total_revenue,
    ROUND(AVG(f.sales_amount), 2) AS average_transaction_value
FROM fmcg_catalog.gold.fact_sales f
JOIN fmcg_catalog.gold.dim_product p
    ON f.product_id = p.product_id
GROUP BY p.category;

-- COMMAND ----------

SELECT *
FROM fmcg_catalog.gold.vw_category_sales
ORDER BY total_revenue DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 2 — Create the store sales reporting view (`vw_store_sales`)**
-- MAGIC
-- MAGIC Same recipe, store axis: one join + GROUP BY, saved as a view so the "sales by store"
-- MAGIC question — which you've now written twice — lives in exactly one place. Power BI reads
-- MAGIC the view, never the raw join.

-- COMMAND ----------

CREATE OR REPLACE VIEW fmcg_catalog.gold.vw_store_sales
AS
SELECT
    st.store_id,
    st.store_name,
    COUNT(*) AS total_transactions,
    SUM(f.quantity) AS total_units_sold,
    ROUND(SUM(f.sales_amount), 2) AS total_revenue,
    ROUND(AVG(f.sales_amount), 2) AS average_transaction_value
FROM fmcg_catalog.gold.fact_sales f
JOIN fmcg_catalog.gold.dim_store st
    ON f.store_id = st.store_id
GROUP BY
    st.store_id,
    st.store_name;

-- COMMAND ----------

SELECT *
FROM fmcg_catalog.gold.vw_store_sales
ORDER BY total_revenue DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 3 — Create the inventory reporting view (`vw_inventory_summary`)**
-- MAGIC
-- MAGIC Stock rolled up per product × store: snapshot counts, summed stock measures, plus
-- MAGIC first/last snapshot dates. The `MIN/MAX(snapshot_date)` columns are a lightweight way
-- MAGIC to tell a dashboard how current each row is.

-- COMMAND ----------

CREATE OR REPLACE VIEW fmcg_catalog.gold.vw_inventory_summary
AS
SELECT
    product_id,
    store_id,
    COUNT(*) AS snapshot_records,
    SUM(opening_stock) AS total_opening_stock,
    SUM(received_qty) AS total_received_qty,
    SUM(sold_qty) AS total_sold_qty,
    SUM(closing_stock) AS total_closing_stock,
    MIN(snapshot_date) AS first_snapshot_date,
    MAX(snapshot_date) AS last_snapshot_date
FROM fmcg_catalog.gold.fact_inventory
GROUP BY
    product_id,
    store_id;

-- COMMAND ----------

SELECT *
FROM fmcg_catalog.gold.vw_inventory_summary
ORDER BY total_closing_stock DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 4 — Create the returns reporting view (`vw_returns_summary`)**
-- MAGIC
-- MAGIC Returns by reason — plus a window-function trick: `SUM(SUM(return_qty)) OVER ()` —
-- MAGIC a window over an *aggregate* — computes each reason's share of all returned units
-- MAGIC (EXPIRED ≈ 30%). One query returns counts and percentages together.

-- COMMAND ----------

CREATE OR REPLACE VIEW fmcg_catalog.gold.vw_returns_summary
AS
SELECT
    return_reason,
    COUNT(*) AS total_return_records,
    SUM(return_qty) AS total_returned_units,
    ROUND(
        SUM(return_qty) * 100.0 /
        SUM(SUM(return_qty)) OVER (),
        2
    ) AS percentage_of_returned_units
FROM fmcg_catalog.gold.fact_returns
GROUP BY return_reason;

-- COMMAND ----------

SELECT *
FROM fmcg_catalog.gold.vw_returns_summary
ORDER BY total_returned_units DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 5 — Validate all reporting views**
-- MAGIC
-- MAGIC `SHOW VIEWS` confirms all four views exist in gold; the row-count UNION ALL shows each
-- MAGIC returns a sensible shape — 5 categories / 15 stores / 247 stock positions / 4 reasons.
-- MAGIC Views are lazily evaluated: every SELECT re-runs the SQL fresh, so a view's data is
-- MAGIC never stale — only its *definition* can go out of date.

-- COMMAND ----------

USE CATALOG fmcg_catalog;
SHOW VIEWS IN gold;

-- COMMAND ----------

SELECT
    'Category Sales' AS report_name,
    COUNT(*) AS report_rows
FROM fmcg_catalog.gold.vw_category_sales

UNION ALL

SELECT
    'Store Sales',
    COUNT(*)
FROM fmcg_catalog.gold.vw_store_sales

UNION ALL

SELECT
    'Inventory Summary',
    COUNT(*)
FROM fmcg_catalog.gold.vw_inventory_summary

UNION ALL

SELECT
    'Returns Summary',
    COUNT(*)
FROM fmcg_catalog.gold.vw_returns_summary;