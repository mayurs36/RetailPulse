-- Databricks notebook source
-- DBTITLE 1,Inventory cleaning concept
-- MAGIC %md
-- MAGIC # Silver Cleaning — Inventory
-- MAGIC
-- MAGIC **Concept.** Inventory is a **periodic snapshot** table: one row per (store, product) with stock
-- MAGIC positions. Unlike sales (which accumulate), inventory rows get *overwritten* as stock moves —
-- MAGIC so cleaning focuses on **validating arithmetic consistency**, not just formatting.
-- MAGIC
-- MAGIC ## The core business rule
-- MAGIC
-- MAGIC ClosingStock = OpeningStock + ReceivedQty − SoldQty
-- MAGIC
-- MAGIC If a row violates this identity, the data (or the business process that produced it) is wrong —
-- MAGIC that's a data-quality finding, not just a formatting fix.
-- MAGIC
-- MAGIC ## What to check
-- MAGIC
-- MAGIC - `store_id` / `product_id` resolve against silver stores & products
-- MAGIC - Quantities ≥ 0 (negative stock is invalid)
-- MAGIC - Re-derive closing stock and compare to what was loaded
-- MAGIC
-- MAGIC > 💡 **What you'll learn:** how to validate a snapshot table with a **derived-column check** —
-- MAGIC > a pattern that generalizes to margins, tax, and totals in any domain.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **The core business rule** — every inventory row must satisfy this identity:
-- MAGIC \[
-- MAGIC ClosingStock = OpeningStock + ReceivedQty - SoldQty
-- MAGIC \]

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 1 — Inspect the bronze inventory table**
-- MAGIC
-- MAGIC Each row is a stock *snapshot*: one store, one product, one date, with opening stock,
-- MAGIC receipts and sales. The derived quantity — closing stock — is what the business actually
-- MAGIC consumes; every check below exists to make it trustworthy.

-- COMMAND ----------

SELECT *
FROM fmcg_catalog.bronze.inventory
LIMIT 20;

-- COMMAND ----------

DESCRIBE TABLE fmcg_catalog.bronze.inventory;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 2 — Identify data-quality issues**
-- MAGIC
-- MAGIC Snapshot data gets four checks: duplicate snapshot IDs, NULLs, negative quantities, and —
-- MAGIC the interesting one — rows where the stock arithmetic itself is impossible.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Duplicates** — a repeated `snapshot_id` would double-count stock positions.
-- MAGIC Zero rows = unique keys.

-- COMMAND ----------

SELECT
    snapshot_id,
    COUNT(*) AS duplicate_count
FROM fmcg_catalog.bronze.inventory
GROUP BY snapshot_id
HAVING COUNT(*) > 1;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Null values** — any NULL key, date or quantity makes the row unusable.
-- MAGIC All zeros = complete.

-- COMMAND ----------

SELECT
    COUNT(*) AS total_records,
    COUNT_IF(snapshot_id IS NULL) AS null_snapshot_id,
    COUNT_IF(snapshot_date IS NULL) AS null_snapshot_date,
    COUNT_IF(store_id IS NULL) AS null_store_id,
    COUNT_IF(product_id IS NULL) AS null_product_id,
    COUNT_IF(opening_stock IS NULL) AS null_opening_stock,
    COUNT_IF(received_qty IS NULL) AS null_received_qty,
    COUNT_IF(sold_qty IS NULL) AS null_sold_qty
FROM fmcg_catalog.bronze.inventory;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Negative quantities** — stock, receipts and sales can never be negative.
-- MAGIC Zero rows = physically possible values.

-- COMMAND ----------

SELECT *
FROM fmcg_catalog.bronze.inventory
WHERE
    opening_stock < 0
    OR received_qty < 0
    OR sold_qty < 0;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Invalid stock calculation**
-- MAGIC
-- MAGIC The derived check: rows where `opening_stock + received_qty - sold_qty < 0` — you cannot
-- MAGIC sell more than you had. This finds 2 such rows (I00032 and I00050) — real dirty data that
-- MAGIC silver's WHERE clause will exclude. Finding them *here* is the point: you know exactly
-- MAGIC what silver drops and why.

-- COMMAND ----------

SELECT
    *,
    opening_stock + received_qty - sold_qty AS calculated_closing_stock
FROM fmcg_catalog.bronze.inventory
WHERE opening_stock + received_qty - sold_qty < 0;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Check referential integrity**
-- MAGIC Every inventory record should reference an existing store and product.
-- MAGIC
-- MAGIC The **anti-join** pattern again — note that these checks join the *silver* dimensions
-- MAGIC (the cleaned ones), because that's what gold will join against.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Orphan stores** — inventory rows whose `store_id` doesn't resolve in silver.stores.
-- MAGIC Zero rows = every snapshot belongs to a real store.

-- COMMAND ----------

SELECT i.*
FROM fmcg_catalog.bronze.inventory i
LEFT JOIN fmcg_catalog.silver.stores s
    ON i.store_id = s.store_id
WHERE s.store_id IS NULL;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Orphan products** — the same anti-join against silver.products.
-- MAGIC Zero rows = every snapshot belongs to a real product.

-- COMMAND ----------

SELECT i.*
FROM fmcg_catalog.bronze.inventory i
LEFT JOIN fmcg_catalog.silver.products p
    ON i.product_id = p.product_id
WHERE p.product_id IS NULL;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 3 — Create silver.inventory**
-- MAGIC
-- MAGIC The most complete cleaning statement yet — the WHERE clause encodes every rule discovered
-- MAGIC above:
-- MAGIC - No null/empty keys or dates
-- MAGIC - No negative quantities
-- MAGIC - The stock identity must hold: `opening_stock + received_qty >= sold_qty`
-- MAGIC - A **derived column** `closing_stock` is computed once here, so every consumer uses the
-- MAGIC   same definition
-- MAGIC - `ROW_NUMBER()` dedup keeps the *latest* snapshot per `snapshot_id`
-- MAGIC   (`ORDER BY snapshot_date DESC`)
-- MAGIC
-- MAGIC The verification query right after re-checks the closing-stock identity on the silver
-- MAGIC table — zero rows means the derived column is consistent.

-- COMMAND ----------

CREATE OR REPLACE TABLE fmcg_catalog.silver.inventory
USING DELTA
AS

WITH ranked_inventory AS
(
    SELECT
        TRIM(snapshot_id) AS snapshot_id,
        snapshot_date,
        TRIM(store_id) AS store_id,
        TRIM(product_id) AS product_id,

        opening_stock,
        received_qty,
        sold_qty,

        opening_stock + received_qty - sold_qty
            AS closing_stock,

        ROW_NUMBER() OVER (
            PARTITION BY TRIM(snapshot_id)
            ORDER BY snapshot_date DESC
        ) AS rn

    FROM fmcg_catalog.bronze.inventory

    WHERE snapshot_id IS NOT NULL
      AND TRIM(snapshot_id) <> ''
      AND snapshot_date IS NOT NULL
      AND store_id IS NOT NULL
      AND product_id IS NOT NULL
      AND opening_stock >= 0
      AND received_qty >= 0
      AND sold_qty >= 0
      AND opening_stock + received_qty >= sold_qty
)

SELECT
    snapshot_id,
    snapshot_date,
    store_id,
    product_id,
    opening_stock,
    received_qty,
    sold_qty,
    closing_stock

FROM ranked_inventory
WHERE rn = 1;

-- COMMAND ----------

SELECT *
FROM fmcg_catalog.silver.inventory
WHERE closing_stock <>
      opening_stock + received_qty - sold_qty;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Inventory business analysis**
-- MAGIC
-- MAGIC First analytics on the cleaned table: stock movement per store × product — totals of
-- MAGIC opening, received, sold and closing stock, ordered by sales. This is the query a
-- MAGIC merchandising team would run: which store-product combinations move the most stock.

-- COMMAND ----------

SELECT
    store_id,
    product_id,

    SUM(opening_stock) AS total_opening_stock,

    SUM(received_qty) AS total_received,

    SUM(sold_qty) AS total_sold,

    SUM(closing_stock) AS total_closing_stock

FROM fmcg_catalog.silver.inventory

GROUP BY
    store_id,
    product_id

ORDER BY total_sold DESC;