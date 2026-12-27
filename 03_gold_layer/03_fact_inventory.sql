-- Databricks notebook source
-- DBTITLE 1,Snapshot fact concept
-- MAGIC %md
-- MAGIC # Gold Layer — Fact Inventory
-- MAGIC
-- MAGIC **Concept — fact table types.** Not all facts record events. This notebook builds a
-- MAGIC **periodic snapshot fact**: the stock position of every (store, product) at a point in time,
-- MAGIC re-observed each period.
-- MAGIC
-- MAGIC | Fact type | Example | Row means |
-- MAGIC |---|---|---|
-- MAGIC | **Transaction fact** | `fact_sales`, `fact_returns` | One event happened (append-only) |
-- MAGIC | **Periodic snapshot fact** | `fact_inventory` | State at a moment (overwritten each period) |
-- MAGIC | **Accumulating snapshot** | Order lifecycle | One process, updated as it progresses |
-- MAGIC
-- MAGIC ## Why snapshot facts are different
-- MAGIC
-- MAGIC - They answer **"what is the position now?"** questions: stock levels, reorder needs.
-- MAGIC - Comparing consecutive snapshots gives *changes* (units sold ≈ this period − last period).
-- MAGIC - You never append duplicates for the same (store, product) + snapshot date.
-- MAGIC
-- MAGIC > 💡 **What you'll learn:** choosing the right fact type per business question — the most
-- MAGIC > important modeling skill after picking the grain.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # Build the Fact Inventory Table
-- MAGIC We have covered the Gold dimension tables and the Sales fact table. Next: the Inventory
-- MAGIC fact table — the second star in the schema, built from silver's stock snapshots.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 1 — Create fact_inventory**
-- MAGIC
-- MAGIC Same star pattern as fact_sales: silver.inventory INNER JOINs dim_store and dim_product
-- MAGIC (no customer — a stock snapshot has none). The fact keeps the snapshot key, date, both
-- MAGIC dimension keys, and the four stock measures including the derived `closing_stock`.

-- COMMAND ----------

CREATE OR REPLACE TABLE fmcg_catalog.gold.fact_inventory
USING DELTA
AS
SELECT
    i.snapshot_id,
    i.snapshot_date,
    st.store_id,
    p.product_id,
    i.opening_stock,
    i.received_qty,
    i.sold_qty,
    i.closing_stock
FROM fmcg_catalog.silver.inventory i
INNER JOIN fmcg_catalog.gold.dim_store st
    ON i.store_id = st.store_id
INNER JOIN fmcg_catalog.gold.dim_product p
    ON i.product_id = p.product_id;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 2 — Validate the fact table**
-- MAGIC
-- MAGIC 298 rows — matching silver.inventory exactly, which already dropped the 2 impossible-stock
-- MAGIC rows at cleaning time. Gold only enforces the dimension joins; it should never lose rows
-- MAGIC on its own.

-- COMMAND ----------

SELECT COUNT(*) AS total_records
FROM fmcg_catalog.gold.fact_inventory;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Investigate the missing 2 records**
-- MAGIC
-- MAGIC Good instinct: whenever a count differs from expectation, *diagnose* instead of assume.
-- MAGIC This LEFT-JOIN diagnostic labels each orphan with a CASE — 'Missing Store' or
-- MAGIC 'Missing Product'. Zero rows proves the 2 missing rows were removed in silver (impossible
-- MAGIC stock arithmetic), not silently dropped by gold's joins. Knowing exactly where rows vanish
-- MAGIC is the whole skill.

-- COMMAND ----------

SELECT
    i.snapshot_id,
    i.store_id,
    i.product_id,
    CASE
        WHEN st.store_id IS NULL THEN 'Missing Store'
        WHEN p.product_id IS NULL THEN 'Missing Product'
    END AS issue
FROM fmcg_catalog.silver.inventory i
LEFT JOIN fmcg_catalog.gold.dim_store st
    ON i.store_id = st.store_id
LEFT JOIN fmcg_catalog.gold.dim_product p
    ON i.product_id = p.product_id
WHERE st.store_id IS NULL
   OR p.product_id IS NULL;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Compare silver vs gold counts**
-- MAGIC
-- MAGIC 298 = 298 — with orphans ruled out by the diagnostic, the layers reconcile exactly.

-- COMMAND ----------

SELECT 'Silver Inventory' AS layer, COUNT(*) AS total_records
FROM fmcg_catalog.silver.inventory

UNION ALL

SELECT 'Gold Fact Inventory', COUNT(*)
FROM fmcg_catalog.gold.fact_inventory;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Duplicate snapshot IDs in silver** — re-verify the dedup did its job. Zero = unique keys.

-- COMMAND ----------

SELECT
    snapshot_id,
    COUNT(*) AS record_count
FROM fmcg_catalog.silver.inventory
GROUP BY snapshot_id
HAVING COUNT(*) > 1;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Duplicate snapshot IDs in gold** — and again after the joins. INNER JOINs against
-- MAGIC unique-keyed dimensions cannot create duplicates, so zero is expected — this proves it.

-- COMMAND ----------

SELECT
    snapshot_id,
    COUNT(*) AS record_count
FROM fmcg_catalog.gold.fact_inventory
GROUP BY snapshot_id
HAVING COUNT(*) > 1;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **NULL check** — no NULL keys or dates in the fact. The INNER JOIN guarantees the
-- MAGIC dimension keys exist *by construction*; the check documents that guarantee.

-- COMMAND ----------

SELECT *
FROM fmcg_catalog.gold.fact_inventory
WHERE snapshot_id IS NULL
   OR snapshot_date IS NULL
   OR store_id IS NULL
   OR product_id IS NULL;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Inventory calculation check** — the closing-stock identity, re-verified one layer up:
-- MAGIC `closing_stock = opening + received - sold`. Zero rows = the derived column stayed
-- MAGIC consistent everywhere it travelled.

-- COMMAND ----------

SELECT *
FROM fmcg_catalog.gold.fact_inventory
WHERE closing_stock <> opening_stock
                       + received_qty
                       - sold_qty;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Business analysis — inventory position by store**
-- MAGIC
-- MAGIC SUM of the stock measures grouped by store, ordered by closing stock: which stores hold
-- MAGIC the most inventory right now. The operational counterpart to the revenue reports —
-- MAGIC revenue tells you what sold, stock tells you what's left to sell.

-- COMMAND ----------

SELECT
    store_id,
    SUM(closing_stock) AS total_closing_stock,
    SUM(opening_stock) AS total_opening_stock,
    SUM(received_qty) AS total_received,
    SUM(sold_qty) AS total_sold
FROM fmcg_catalog.gold.fact_inventory
GROUP BY store_id
ORDER BY total_closing_stock DESC;