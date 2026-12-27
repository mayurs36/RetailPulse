-- Databricks notebook source
-- DBTITLE 1,Power BI integration concept
-- MAGIC %md
-- MAGIC # Power BI Integration with Databricks
-- MAGIC
-- MAGIC **Concept.** This lesson covers connecting Power BI to the gold layer. The standard flow:
-- MAGIC
-- MAGIC 1. **Model in gold** — facts + dimensions (already built in 03_gold_layer).
-- MAGIC 2. **Serve views** — pre-joined, BI-friendly objects (see "Prepare Gold for Power BI").
-- MAGIC 3. **Connect** — in Power BI, *Get Data → Databricks*, using the workspace's **Server Hostname**
-- MAGIC    and **HTTP Path** (find them in the warehouse/cluster connection details).
-- MAGIC 4. **Import or DirectQuery**:
-- MAGIC
-- MAGIC | Mode | How it works | Choose when |
-- MAGIC |---|---|---|
-- MAGIC | **Import** | Data copied into Power BI's memory; fastest visuals | Data is small/medium, refresh on schedule is OK |
-- MAGIC | **DirectQuery** | Every visual queries Databricks live | Data is huge, or near-real-time freshness is required |
-- MAGIC
-- MAGIC ## Best practices
-- MAGIC
-- MAGIC - Connect to **SQL warehouses** (not all-purpose clusters) — built for concurrent BI queries.
-- MAGIC - Point Power BI at the gold views/tables, never bronze or silver.
-- MAGIC - Keep heavy joins in Databricks (in the views), not in Power BI's model.
-- MAGIC
-- MAGIC > 💡 **What you'll learn:** how the lakehouse becomes the single source of truth behind BI —
-- MAGIC > and the trade-offs between import and live connection.

-- COMMAND ----------

-- DBTITLE 1,Step 1 — verify serving layer
-- MAGIC %md
-- MAGIC ## Step 1 — Verify what Power BI will connect to
-- MAGIC
-- MAGIC Before wiring up a BI tool, confirm the serving layer is complete. Power BI should only ever
-- MAGIC touch objects in `fmcg_catalog.gold` — never bronze or silver. The cell below lists everything
-- MAGIC BI could connect to: the star-schema tables plus the reporting views built in
-- MAGIC "Prepare Gold for Power BI".

-- COMMAND ----------

-- DBTITLE 1,List gold serving objects
SHOW VIEWS IN fmcg_catalog.gold;

SELECT table_name, table_type
FROM fmcg_catalog.information_schema.tables
WHERE table_schema = 'gold'
ORDER BY table_type, table_name;

-- COMMAND ----------

-- DBTITLE 1,Step 2 — wide view concept
-- MAGIC %md
-- MAGIC ## Step 2 — Build a wide, denormalized view for Import mode
-- MAGIC
-- MAGIC **Concept — "one wide table".** Power BI models two ways:
-- MAGIC
-- MAGIC - **Star-schema mode** — import facts and dimensions separately and re-create relationships in
-- MAGIC   Power BI's model view. More flexible, but the BI author does the join work.
-- MAGIC - **Wide-table mode** — import a *single pre-joined view* with all descriptive attributes
-- MAGIC   flattened onto each fact row. Simplest to consume; ideal for this project's data size.
-- MAGIC
-- MAGIC We build the wide view **in Databricks** (where the joins are tested, versioned and shared by
-- MAGIC all consumers) instead of in Power BI. Note the aliases for the two `city` columns —
-- MAGIC customer's vs store's — a view cannot have duplicate column names.

-- COMMAND ----------

-- DBTITLE 1,Create wide sales detail view
CREATE OR REPLACE VIEW fmcg_catalog.gold.vw_sales_detail
AS
SELECT
    -- keys & date
    f.transaction_id,
    f.transaction_date,
    DATE_TRUNC('month', f.transaction_date) AS sales_month,
    -- customer context
    f.customer_id,
    c.customer_name,
    c.city             AS customer_city,
    c.state,
    c.segment,
    -- product context
    f.product_id,
    p.product_name,
    p.category,
    p.brand,
    -- store context
    f.store_id,
    s.store_name,
    s.city             AS store_city,
    s.channel,
    -- measures
    f.quantity,
    f.unit_price,
    f.discount_pct,
    f.sales_amount,
    f.payment_method
FROM fmcg_catalog.gold.fact_sales f
JOIN fmcg_catalog.gold.dim_customer c
    ON f.customer_id = c.customer_id
JOIN fmcg_catalog.gold.dim_product p
    ON f.product_id = p.product_id
JOIN fmcg_catalog.gold.dim_store s
    ON f.store_id = s.store_id;

-- COMMAND ----------

-- DBTITLE 1,Preview wide view
SELECT *
FROM fmcg_catalog.gold.vw_sales_detail
ORDER BY transaction_date, transaction_id
LIMIT 10;

-- COMMAND ----------

-- DBTITLE 1,Step 3 — trend view concept
-- MAGIC %md
-- MAGIC ## Step 3 — Build a pre-aggregated monthly trend view
-- MAGIC
-- MAGIC **Concept — pre-aggregation.** Time-series visuals query the same monthly rollup every time
-- MAGIC they render. Serving that rollup as a view means each render reads a few dozen rows instead
-- MAGIC of scanning every fact row — and every dashboard sees the *identical* definition of
-- MAGIC "monthly revenue".

-- COMMAND ----------

-- DBTITLE 1,Create monthly trend view
CREATE OR REPLACE VIEW fmcg_catalog.gold.vw_monthly_sales
AS
SELECT
    DATE_TRUNC('month', transaction_date) AS sales_month,
    category,
    COUNT(*)                              AS total_transactions,
    SUM(quantity)                         AS total_units_sold,
    ROUND(SUM(sales_amount), 2)           AS total_revenue,
    ROUND(AVG(sales_amount), 2)           AS average_transaction_value
FROM fmcg_catalog.gold.vw_sales_detail
GROUP BY DATE_TRUNC('month', transaction_date), category;

-- COMMAND ----------

-- DBTITLE 1,Preview monthly trend
SELECT *
FROM fmcg_catalog.gold.vw_monthly_sales
ORDER BY sales_month, category;

-- COMMAND ----------

-- DBTITLE 1,Step 4 — validation concept
-- MAGIC %md
-- MAGIC ## Step 4 — Validate before connecting BI
-- MAGIC
-- MAGIC **Concept.** A BI tool amplifies whatever it is fed — including mistakes. Two checks before
-- MAGIC anyone opens Power BI:
-- MAGIC
-- MAGIC 1. **Row-count reconciliation** — `vw_sales_detail` uses INNER JOINs to the dims, so it should
-- MAGIC    return *exactly* the same row count as `fact_sales`. If it is lower, some facts reference
-- MAGIC    missing dimensions — fix that here, not in the dashboard.
-- MAGIC 2. **Empty-check** — every view must return rows; an empty view imports "successfully" into
-- MAGIC    Power BI and produces a blank report that fails much later.

-- COMMAND ----------

-- DBTITLE 1,Row-count reconciliation
SELECT
    (SELECT COUNT(*) FROM fmcg_catalog.gold.fact_sales)       AS fact_sales_rows,
    (SELECT COUNT(*) FROM fmcg_catalog.gold.vw_sales_detail)  AS wide_view_rows,
    (SELECT COUNT(*) FROM fmcg_catalog.gold.vw_monthly_sales) AS monthly_rows;

-- COMMAND ----------

-- DBTITLE 1,Step 5 — connect Power BI
-- MAGIC %md
-- MAGIC ## Step 5 — Connect Power BI to Databricks
-- MAGIC
-- MAGIC Now the views are ready; here is the actual connection recipe.
-- MAGIC
-- MAGIC ### 5.1 Get your connection details
-- MAGIC
-- MAGIC 1. In the Databricks workspace, go to **SQL Warehouses** and pick (or start) a warehouse —
-- MAGIC    warehouses are built for many concurrent BI queries, unlike all-purpose clusters.
-- MAGIC 2. Open the warehouse's **Connection Details** tab and copy:
-- MAGIC    - **Server hostname** (e.g. `adb-1234567890.1.azuredatabricks.net`)
-- MAGIC    - **HTTP path** (e.g. `/sql/1.0/warehouses/abc123def456`)
-- MAGIC
-- MAGIC ### 5.2 Connect from Power BI Desktop
-- MAGIC
-- MAGIC 1. **Get Data → Databricks** (search "databricks").
-- MAGIC 2. Paste the **Server hostname** and **HTTP path**.
-- MAGIC 3. Sign in — use your organization SSO or a Databricks **personal access token** created under
-- MAGIC    User Settings → Developer → Access tokens.
-- MAGIC 4. In the navigator, expand `fmcg_catalog` → `gold` and select:
-- MAGIC    - `vw_sales_detail` (Import — the wide table for slicing)
-- MAGIC    - `vw_monthly_sales` (Import — the trend rollup)
-- MAGIC    - optionally `vw_category_sales`, `vw_store_sales`, `vw_returns_summary` from the earlier lesson
-- MAGIC 5. Choose **Import** (right for this data size) — load.
-- MAGIC
-- MAGIC ### 5.3 Suggested first report (3 visuals)
-- MAGIC
-- MAGIC | Visual | Source | Fields |
-- MAGIC |---|---|---|
-- MAGIC | Card: Total Revenue | `vw_sales_detail` | `SUM(sales_amount)` |
-- MAGIC | Bar: Revenue by Category | `vw_category_sales` | Axis: `category`, Value: `total_revenue` |
-- MAGIC | Line: Monthly Trend | `vw_monthly_sales` | X: `sales_month`, Y: `total_revenue` |
-- MAGIC
-- MAGIC ### 5.4 Refresh strategy
-- MAGIC
-- MAGIC - Import mode = snapshot: set a **scheduled refresh** in the Power BI Service
-- MAGIC   (dataset → Settings → Refresh), or republish after each pipeline run.
-- MAGIC - If freshness ever matters more than speed, switch the connection to **DirectQuery** —
-- MAGIC   every visual then queries the live warehouse.
-- MAGIC
-- MAGIC > 💡 **Recap:** you moved joins and business logic into versioned SQL views in the lakehouse,
-- MAGIC > so every BI consumer — Power BI, Tableau, SQL users — sees identical numbers. That is the
-- MAGIC > point of a gold serving layer.