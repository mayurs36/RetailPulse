-- Databricks notebook source
-- DBTITLE 1,KPI report concept
-- MAGIC %md
-- MAGIC # Gold Layer — KPI Report
-- MAGIC
-- MAGIC **Concept — KPIs (Key Performance Indicators).** KPIs are the handful of numbers leadership
-- MAGIC tracks every day. Each is a small formula over the star schema:
-- MAGIC
-- MAGIC | KPI | Formula | Business meaning |
-- MAGIC |---|---|---|
-- MAGIC | Total revenue | `SUM(sales_amount)` | How much we sold |
-- MAGIC | Average order value | `SUM(amount) / COUNT(DISTINCT transaction_id)` | Basket size |
-- MAGIC | Units sold | `SUM(quantity)` | Volume |
-- MAGIC | Return rate | returns / sales | Customer dissatisfaction / quality |
-- MAGIC | Revenue per store | `SUM(amount) / COUNT(DISTINCT store_id)` | Footprint productivity |
-- MAGIC
-- MAGIC ## Two habits for writing KPI queries
-- MAGIC
-- MAGIC 1. **Name the metric, then the formula, then the SQL** — so reviewers can check the logic.
-- MAGIC 2. **Watch the denominator**: `AVG(sales_amount)` (per row) ≠ `SUM/COUNT(DISTINCT transaction_id)`
-- MAGIC    (per transaction) whenever grain and transaction don't line up. Most KPI bugs live here.
-- MAGIC
-- MAGIC > 💡 **What you'll learn:** turning a leadership ask ("how are we doing?") into precise,
-- MAGIC > auditable SQL — and presenting results so a non-technical reader understands them.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **KPI 1 — Overall sales KPIs**
-- MAGIC
-- MAGIC The executive-dashboard numbers in one row: 2,500 transactions, 18,973 units, 5.7M
-- MAGIC revenue, average transaction value ≈ 2,281. One aggregation over the fact, no joins —
-- MAGIC measures only. This one-row pattern is what dashboard cards repeat.

-- COMMAND ----------

SELECT
    COUNT(*) AS total_transactions,
    SUM(quantity) AS total_units_sold,
    ROUND(SUM(sales_amount), 2) AS total_revenue,
    ROUND(AVG(sales_amount), 2) AS average_transaction_value
FROM fmcg_catalog.gold.fact_sales;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **KPI 2 — Overall inventory KPIs**
-- MAGIC
-- MAGIC Stock at a glance: 75,021 opening, 23,111 received, 13,801 sold, 84,331 closing. Note the
-- MAGIC identity holds at the total level too: 75,021 + 23,111 − 13,801 = 84,331.

-- COMMAND ----------

SELECT
    SUM(opening_stock) AS total_opening_stock,
    SUM(received_qty) AS total_received,
    SUM(sold_qty) AS total_inventory_sold,
    SUM(closing_stock) AS total_closing_stock
FROM fmcg_catalog.gold.fact_inventory;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **KPI 3 — Overall returns KPIs**
-- MAGIC
-- MAGIC 100 return records, 198 units, 4 reason categories. Keep these numbers in mind — returns
-- MAGIC versus sales becomes the return-rate KPI later.

-- COMMAND ----------

SELECT
    COUNT(*) AS total_return_records,
    SUM(return_qty) AS total_returned_units,
    COUNT(DISTINCT return_reason) AS return_reason_categories
FROM fmcg_catalog.gold.fact_returns;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Combined KPI report**
-- MAGIC
-- MAGIC All three facts in one result set via UNION ALL — one row per domain, aligned columns.
-- MAGIC The NULLs exist because "total value" only means something for sales (inventory and
-- MAGIC returns carry no money column). A classic dashboard-source query shape.

-- COMMAND ----------

SELECT
    'Sales' AS metric,
    COUNT(*) AS total_records,
    SUM(quantity) AS total_units,
    ROUND(SUM(sales_amount), 2) AS total_value
FROM fmcg_catalog.gold.fact_sales

UNION ALL

SELECT
    'Inventory',
    COUNT(*),
    SUM(closing_stock),
    NULL
FROM fmcg_catalog.gold.fact_inventory

UNION ALL

SELECT
    'Returns',
    COUNT(*),
    SUM(return_qty),
    NULL
FROM fmcg_catalog.gold.fact_returns;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Inventory vs Sales reconciliation — the best lesson in this project**
-- MAGIC
-- MAGIC Sales says 18,973 units sold; inventory says 13,801. A 5,172-unit gap between two tables
-- MAGIC that *should* agree. In a real job this is where analysts earn their keep: not writing the
-- MAGIC query, but explaining why the numbers differ. The rest of this notebook is a structured
-- MAGIC investigation — hypothesis, test, finding, repeat.

-- COMMAND ----------

SELECT
    (SELECT SUM(quantity)
     FROM fmcg_catalog.gold.fact_sales) AS sales_units,

    (SELECT SUM(sold_qty)
     FROM fmcg_catalog.gold.fact_inventory) AS inventory_sold_units,

    (SELECT SUM(quantity)
     FROM fmcg_catalog.gold.fact_sales)
    -
    (SELECT SUM(sold_qty)
     FROM fmcg_catalog.gold.fact_inventory) AS difference;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Investigate the quantity mismatch — method**
-- MAGIC
-- MAGIC Form hypotheses for the gap, then test each:
-- MAGIC 1. Different date coverage?
-- MAGIC 2. Different product/store coverage?
-- MAGIC 3. Different business definitions of "sold"?

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Hypothesis 1 — date coverage.** Compare MIN/MAX dates per table: sales spans
-- MAGIC Jan 1 – Jun 29, inventory Jan 1 – Jun 28. One extra day of sales.

-- COMMAND ----------

SELECT
    'Sales' AS source,
    MIN(transaction_date) AS start_date,
    MAX(transaction_date) AS end_date,
    COUNT(*) AS records
FROM fmcg_catalog.gold.fact_sales

UNION ALL

SELECT
    'Inventory',
    MIN(snapshot_date),
    MAX(snapshot_date),
    COUNT(*)
FROM fmcg_catalog.gold.fact_inventory;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Hypothesis 2 — product/store coverage.** Compare distinct counts per table: sales
-- MAGIC covers 60 products, inventory only 59 — one product is entirely absent from inventory.

-- COMMAND ----------

SELECT
    'Sales' AS source,
    COUNT(DISTINCT product_id) AS products,
    COUNT(DISTINCT store_id) AS stores
FROM fmcg_catalog.gold.fact_sales

UNION ALL

SELECT
    'Inventory',
    COUNT(DISTINCT product_id),
    COUNT(DISTINCT store_id)
FROM fmcg_catalog.gold.fact_inventory;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Hypothesis 3 — definitions.** Re-check the inventory arithmetic as a sanity test:
-- MAGIC 75,021 + 23,111 − 13,801 = 84,331 ✓. Internally consistent — so the gap lives *between*
-- MAGIC the datasets, not inside inventory.

-- COMMAND ----------

SELECT
    SUM(opening_stock) AS opening_stock,
    SUM(received_qty) AS received_qty,
    SUM(sold_qty) AS sold_qty,
    SUM(closing_stock) AS closing_stock
FROM fmcg_catalog.gold.fact_inventory;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Finding 1** – Date coverage
-- MAGIC
-- MAGIC Sales includes June 29, while inventory ends on June 28. This may explain part of the mismatch, but we need to quantify it.
-- MAGIC
-- MAGIC **Finding 2** – Product coverage
-- MAGIC
-- MAGIC Sales contains 60 products, while Inventory contains 59. One product is missing from the inventory dataset.
-- MAGIC
-- MAGIC **Finding 3** – Inventory arithmetic
-- MAGIC
-- MAGIC The inventory calculation is consistent:
-- MAGIC
-- MAGIC 75,021 + 23,111 − 13,801 = 84,331.
-- MAGIC
-- MAGIC However, that does not establish that inventory sold_qty reconciles to sales transaction quantities.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Identify the missing product**
-- MAGIC
-- MAGIC The anti-join again, at the right moment: which product_ids exist in fact_sales but not
-- MAGIC fact_inventory? → P024.

-- COMMAND ----------

SELECT DISTINCT
    s.product_id
FROM fmcg_catalog.gold.fact_sales s
LEFT ANTI JOIN fmcg_catalog.gold.fact_inventory i
    ON s.product_id = i.product_id
ORDER BY s.product_id;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Quantify hypothesis 1** — how much did June 29 (the extra sales day) actually sell?
-- MAGIC 15 transactions, 87 units. The date gap explains only 87 of the 5,172 units.

-- COMMAND ----------

SELECT
    transaction_date,
    COUNT(*) AS transactions,
    SUM(quantity) AS sales_units,
    ROUND(SUM(sales_amount), 2) AS revenue
FROM fmcg_catalog.gold.fact_sales
WHERE transaction_date = DATE '2026-06-29'
GROUP BY transaction_date;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 6 — Compare quantities over the common range**
-- MAGIC
-- MAGIC Remove both known distortions (June 29 sales; P024) and re-measure: 18,886 − 13,801 still
-- MAGIC leaves 5,085. The mystery continues — good investigations don't stop at the first
-- MAGIC plausible explanation.

-- COMMAND ----------

SELECT
    (SELECT SUM(quantity)
     FROM fmcg_catalog.gold.fact_sales
     WHERE transaction_date <= DATE '2026-06-28')
       AS sales_units_until_june_28,

    (SELECT SUM(sold_qty)
     FROM fmcg_catalog.gold.fact_inventory
     WHERE snapshot_date <= DATE '2026-06-28')
       AS inventory_sold_until_june_28;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC 1. Findings so far
-- MAGIC Missing product: P024
-- MAGIC - Sales contains 60 products.
-- MAGIC - Inventory contains 59 products.
-- MAGIC - P024 appears in Sales but not Inventory.
-- MAGIC Date difference: June 29, 2026
-- MAGIC - Transactions: 15
-- MAGIC - Sales units: 87
-- MAGIC - Revenue: ₹27,917.07
-- MAGIC 2. Reconciliation breakdown
-- MAGIC Metric	Units
-- MAGIC Total sales units	18,973
-- MAGIC June 29 sales units	87
-- MAGIC Sales through June 28	18,886
-- MAGIC Inventory sold quantity	13,801
-- MAGIC Remaining difference through June 28	5,085
-- MAGIC The 87 units explain only part of the 5,172-unit difference. We still have 5,085 units to investigate.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Check sales for P024** — 45 transactions, 375 units, ~68K revenue with zero inventory
-- MAGIC record. A source-coverage issue, not a pipeline bug.

-- COMMAND ----------

SELECT
    product_id,
    COUNT(*) AS transactions,
    SUM(quantity) AS total_sales_units,
    ROUND(SUM(sales_amount), 2) AS total_revenue
FROM fmcg_catalog.gold.fact_sales
WHERE product_id = 'P024'
GROUP BY product_id;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Compare sales vs inventory per product**
-- MAGIC
-- MAGIC The mismatch isn't one product: P056 +345, P051 +327, P028 +323… and even *negative*
-- MAGIC differences (P043: inventory 447 vs sales 290). Signs point to a *definition* difference,
-- MAGIC not missing rows.

-- COMMAND ----------

SELECT
    s.product_id,
    s.sales_units,
    COALESCE(i.inventory_sold_units, 0) AS inventory_sold_units,
    s.sales_units -
        COALESCE(i.inventory_sold_units, 0) AS difference
FROM (
    SELECT
        product_id,
        SUM(quantity) AS sales_units
    FROM fmcg_catalog.gold.fact_sales
    WHERE transaction_date <= DATE '2026-06-28'
    GROUP BY product_id
) s
LEFT JOIN (
    SELECT
        product_id,
        SUM(sold_qty) AS inventory_sold_units
    FROM fmcg_catalog.gold.fact_inventory
    WHERE snapshot_date <= DATE '2026-06-28'
    GROUP BY product_id
) i
    ON s.product_id = i.product_id
ORDER BY difference DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Root-cause findings
-- MAGIC 375 units
-- MAGIC Missing product P024
-- MAGIC - 45 sales transactions
-- MAGIC - 375 units sold
-- MAGIC - ₹67,923.14 revenue
-- MAGIC - No inventory sold quantity recorded
-- MAGIC
-- MAGIC Other products also have substantial differences:
-- MAGIC Product	Sales units	Inventory sold	Difference
-- MAGIC P056	385	40	+345
-- MAGIC P051	374	47	+327
-- MAGIC P028	382	59	+323
-- MAGIC P048	324	36	+288
-- MAGIC P058	395	126	+269
-- MAGIC P015	357	100	+257
-- MAGIC P037	359	113	+246
-- MAGIC Notice that some products have negative differences. For example, P043 has 447 inventory units against 290 sales units.
-- MAGIC
-- MAGIC This suggests the issue is broader than missing product coverage.
-- MAGIC
-- MAGIC Important technical observation
-- MAGIC Your current comparison uses:
-- MAGIC - Total sales quantity across transactions.
-- MAGIC - Total sold_qty across inventory snapshots.
-- MAGIC These fields may not represent the same measurement period or business definition.
-- MAGIC
-- MAGIC For example, if inventory snapshots contain cumulative sold quantities, summing every snapshot would double-count stock movement.
-- MAGIC
-- MAGIC We need to inspect the dataset's snapshot behavior before declaring a data-quality defect.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Inspect inventory snapshots**
-- MAGIC
-- MAGIC Look at the raw snapshot rows: is `sold_qty` a per-snapshot delta or a running total?
-- MAGIC How often is a product-store combination actually snapshotted?

-- COMMAND ----------

SELECT
    snapshot_id,
    snapshot_date,
    store_id,
    product_id,
    opening_stock,
    received_qty,
    sold_qty,
    closing_stock
FROM fmcg_catalog.gold.fact_inventory
WHERE product_id = 'P056'
ORDER BY snapshot_date, store_id;

-- COMMAND ----------

SELECT
    snapshot_id,
    snapshot_date,
    store_id,
    product_id,
    opening_stock,
    received_qty,
    sold_qty,
    closing_stock
FROM fmcg_catalog.silver.inventory
WHERE product_id = 'P024'
ORDER BY snapshot_date, store_id;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC P024 – Important finding
-- MAGIC Your Silver inventory query returned no rows for P024.
-- MAGIC
-- MAGIC Therefore:
-- MAGIC - P024 exists in Sales.
-- MAGIC - P024 does not exist in Silver Inventory.
-- MAGIC - P024 cannot appear in Gold Inventory.
-- MAGIC - Its 375 sales units contribute to the reconciliation difference.
-- MAGIC This is a source coverage issue, not a Gold transformation failure.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Investigate coverage by store and date**
-- MAGIC
-- MAGIC How many records per store, and how are snapshot dates distributed over the half-year?

-- COMMAND ----------

SELECT
    product_id,
    COUNT(*) AS snapshot_records,
    COUNT(DISTINCT store_id) AS stores_covered,
    MIN(snapshot_date) AS first_snapshot,
    MAX(snapshot_date) AS last_snapshot,
    SUM(sold_qty) AS total_snapshot_sold
FROM fmcg_catalog.silver.inventory
WHERE product_id = 'P056'
GROUP BY product_id;

-- COMMAND ----------

SELECT
    store_id,
    COUNT(*) AS snapshot_records,
    MIN(snapshot_date) AS first_snapshot,
    MAX(snapshot_date) AS last_snapshot,
    SUM(sold_qty) AS total_sold
FROM fmcg_catalog.silver.inventory
WHERE product_id = 'P056'
GROUP BY store_id
ORDER BY store_id;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Check the snapshot distribution**
-- MAGIC
-- MAGIC Count records per date — the spread (1 record on Jan 1, 7 on Feb 13, 5 on Jun 27)
-- MAGIC reveals snapshots are occasional samples, not a daily census.

-- COMMAND ----------

SELECT
    snapshot_date,
    COUNT(*) AS snapshot_records,
    COUNT(DISTINCT product_id) AS products_covered,
    COUNT(DISTINCT store_id) AS stores_covered,
    SUM(sold_qty) AS total_sold_qty
FROM fmcg_catalog.silver.inventory
GROUP BY snapshot_date
ORDER BY snapshot_date;

-- COMMAND ----------

SELECT
    COUNT(*) AS total_inventory_records,
    COUNT(DISTINCT product_id) AS distinct_products,
    COUNT(DISTINCT store_id) AS distinct_stores,
    COUNT(DISTINCT CONCAT(product_id, '_', store_id)) AS product_store_combinations
FROM fmcg_catalog.silver.inventory;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC inventory data is not a complete daily inventory dataset.
-- MAGIC
-- MAGIC For example:
-- MAGIC - On January 1, only 1 product-store combination was recorded.
-- MAGIC - On February 13, 7 records were recorded.
-- MAGIC - On June 27, 5 records were recorded.
-- MAGIC - There are 247 distinct product-store combinations, out of a possible 885 (59 × 15).
-- MAGIC This means we cannot assume all products and stores have inventory records on every date.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Important discovery: Inventory records are sparse
-- MAGIC Only 247 of 885 possible product-store combinations appear in the inventory data.
-- MAGIC
-- MAGIC This is approximately 27.9% coverage.
-- MAGIC
-- MAGIC However, we still don't know whether the missing combinations represent:
-- MAGIC - Products not stocked at those stores.
-- MAGIC - Missing source records.
-- MAGIC - Inventory snapshots captured only for selected products and stores.
-- MAGIC We must not automatically classify them as errors.
-- MAGIC
-- MAGIC
-- MAGIC One important modeling correction
-- MAGIC Our current fact_inventory is a snapshot fact table, not a complete daily inventory fact table.
-- MAGIC
-- MAGIC Its grain is:
-- MAGIC
-- MAGIC One row per inventory snapshot ID.
-- MAGIC
-- MAGIC That means:
-- MAGIC - opening_stock, received_qty, sold_qty, and closing_stock belong to that individual snapshot.
-- MAGIC - Summing them is valid only for the set of snapshots being analyzed, not necessarily as a complete business-wide inventory movement report.
-- MAGIC - We should not compare their totals directly with all sales transactions without aligning coverage and business definitions.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Identify duplicate product-store-date snapshots**
-- MAGIC
-- MAGIC Could two snapshot_ids describe the same product-store-date? They can — `snapshot_id`
-- MAGIC is the grain, not the combination — and that's fine for a snapshot fact.

-- COMMAND ----------

SELECT
    product_id,
    store_id,
    snapshot_date,
    COUNT(*) AS record_count
FROM fmcg_catalog.silver.inventory
GROUP BY
    product_id,
    store_id,
    snapshot_date
HAVING COUNT(*) > 1
ORDER BY record_count DESC;

-- COMMAND ----------

SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT snapshot_id) AS unique_snapshot_ids,
    COUNT(DISTINCT CONCAT(
        product_id, '_',
        store_id, '_',
        CAST(snapshot_date AS STRING)
    )) AS unique_product_store_dates
FROM fmcg_catalog.silver.inventory;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Inventory validation results**
-- MAGIC Confirmed grain:
-- MAGIC One record per snapshot_id, representing one product at one store on one snapshot date.
-- MAGIC We can now treat fact_inventory as a snapshot fact table with sparse coverage.
-- MAGIC
-- MAGIC **Final inventory modeling decision**
-- MAGIC Keep the existing table:
-- MAGIC fmcg_catalog.gold.fact_inventory
-- MAGIC Do not manufacture missing records or replace missing inventory values with zero. We don't know whether those combinations represent unstocked products or missing source data.
-- MAGIC Also, keep the sales-versus-inventory reconciliation difference documented as an unresolved coverage/definition difference, not a confirmed data defect.