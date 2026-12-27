-- Databricks notebook source
-- DBTITLE 1,Returns cleaning concept
-- MAGIC %md
-- MAGIC # Silver Cleaning — Returns
-- MAGIC
-- MAGIC **Concept.** Returns are a **transactional fact** referencing sales via `transaction_id`.
-- MAGIC Their defining data-quality risk is **referential integrity**: a return whose `transaction_id`
-- MAGIC doesn't exist in sales is unexplainable revenue reversal and will break gold fact-table joins.
-- MAGIC
-- MAGIC ## What to check in returns data
-- MAGIC
-- MAGIC - `return_id` unique — no double-processed returns
-- MAGIC - `transaction_id` exists in `silver.sales` — every return belongs to a real sale
-- MAGIC - `return_qty > 0` and `return_qty ≤` the sold quantity (you can't return more than was bought)
-- MAGIC - `return_reason` standardized to a known set (Damaged, Expired, Wrong item, …)
-- MAGIC
-- MAGIC ## Pattern
-- MAGIC
-- MAGIC Inspect bronze → trim keys, validate quantities and reasons → check the transaction link →
-- MAGIC create `silver.returns` → verify counts.
-- MAGIC
-- MAGIC > 💡 **What you'll learn:** how to clean a *child* fact table with a **cross-table integrity check** —
-- MAGIC > the same check you'd write for orders→shipments or invoices→payments.

-- COMMAND ----------

SELECT *
FROM fmcg_catalog.bronze.returns
LIMIT 20;

-- COMMAND ----------

DESCRIBE TABLE fmcg_catalog.bronze.returns;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 2 — Identify data-quality issues**
-- MAGIC
-- MAGIC Five checks, one per concern: duplicates (A), NULLs (B), invalid quantities (C), impossible
-- MAGIC dates (D), and — the returns-specific one — references to sales that don't exist.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **A. Duplicate return IDs** — a return processed twice reverses revenue twice.
-- MAGIC Zero rows = each return recorded once.

-- COMMAND ----------

SELECT
    return_id,
    COUNT(*) AS duplicate_count
FROM fmcg_catalog.bronze.returns
GROUP BY return_id
HAVING COUNT(*) > 1;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **B. NULL values** — any NULL key, date, quantity or reason makes the return
-- MAGIC unexplainable. All zeros = complete.

-- COMMAND ----------

SELECT
    COUNT(*) AS total_records,
    COUNT_IF(return_id IS NULL) AS null_return_id,
    COUNT_IF(transaction_id IS NULL) AS null_transaction_id,
    COUNT_IF(return_date IS NULL) AS null_return_date,
    COUNT_IF(return_qty IS NULL) AS null_return_qty,
    COUNT_IF(return_reason IS NULL) AS null_return_reason
FROM fmcg_catalog.bronze.returns;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **C. Invalid return quantities** — `return_qty <= 0` is impossible (that's no return at
-- MAGIC all). Zero rows = valid.

-- COMMAND ----------

SELECT *
FROM fmcg_catalog.bronze.returns
WHERE return_qty <= 0;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **D. Check return dates** — a return dated in the future is a data-entry error:
-- MAGIC `return_date > CURRENT_DATE()`. Zero rows = all dates plausible.

-- COMMAND ----------

SELECT *
FROM fmcg_catalog.bronze.returns
WHERE return_date > CURRENT_DATE();

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Validate sales references (anti-join)**
-- MAGIC
-- MAGIC Returns link to sales via `transaction_id`; a return for a sale that never happened is
-- MAGIC unexplainable revenue reversal. This joins silver.sales (the cleaned fact) and keeps only
-- MAGIC returns that matched nothing. Zero rows = every return belongs to a real sale.

-- COMMAND ----------

SELECT
    r.return_id,
    r.transaction_id,
    r.return_qty
FROM fmcg_catalog.bronze.returns r

LEFT JOIN fmcg_catalog.silver.sales s
    ON r.transaction_id = s.transaction_id

WHERE s.transaction_id IS NULL;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Returned quantity vs sold quantity**
-- MAGIC
-- MAGIC You cannot return more than was bought. The INNER JOIN brings each return next to its
-- MAGIC original sale's quantity; rows where `return_qty > quantity` are logic violations.
-- MAGIC Zero rows = consistent.

-- COMMAND ----------

SELECT
    r.return_id,
    r.transaction_id,
    r.return_qty,
    s.quantity AS original_quantity
FROM fmcg_catalog.bronze.returns r

JOIN fmcg_catalog.silver.sales s
    ON r.transaction_id = s.transaction_id

WHERE r.return_qty > s.quantity;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Standardize return reasons (domain check)**
-- MAGIC
-- MAGIC GROUP BY the reason values to see the vocabulary before cleaning: Expired / Damaged /
-- MAGIC Wrong item / Customer changed mind. Unknown or misspelled values would split the returns
-- MAGIC report into phantom categories; silver will UPPER them so grouping is consistent.

-- COMMAND ----------

SELECT
    return_reason,
    COUNT(*) AS total_returns
FROM fmcg_catalog.bronze.returns
GROUP BY return_reason
ORDER BY total_returns DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 3 — Create silver.returns**
-- MAGIC
-- MAGIC Every rule from the checks above, encoded in one CTAS: trimmed keys, `UPPER` reason for
-- MAGIC consistent casing, valid date (not in the future), positive quantity, and `ROW_NUMBER()`
-- MAGIC dedup keeping the latest record per return_id. The WHERE clause mirrors checks A–D
-- MAGIC exactly — the checks were how we *derived* the cleaning rules, not just decoration.

-- COMMAND ----------

CREATE OR REPLACE TABLE fmcg_catalog.silver.returns
USING DELTA
AS

WITH ranked_returns AS
(
    SELECT
        TRIM(return_id) AS return_id,

        TRIM(transaction_id) AS transaction_id,

        return_date,

        return_qty,

        UPPER(TRIM(return_reason)) AS return_reason,

        ROW_NUMBER() OVER (
            PARTITION BY TRIM(return_id)
            ORDER BY return_date DESC
        ) AS rn

    FROM fmcg_catalog.bronze.returns

    WHERE return_id IS NOT NULL
      AND TRIM(return_id) <> ''

      AND transaction_id IS NOT NULL
      AND TRIM(transaction_id) <> ''

      AND return_date IS NOT NULL

      AND return_qty > 0

      AND return_date <= CURRENT_DATE()

      AND return_reason IS NOT NULL
      AND TRIM(return_reason) <> ''
)

SELECT
    return_id,
    transaction_id,
    return_date,
    return_qty,
    return_reason

FROM ranked_returns
WHERE rn = 1;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 4 — Validate silver.returns**
-- MAGIC
-- MAGIC Familiar health check: total = distinct, no nulls, no invalid quantities, no duplicate
-- MAGIC keys. 100 / 100 / 0 / 0 / 0 / 0 = a fact table that joins cleanly to sales.

-- COMMAND ----------

SELECT
    COUNT(*) AS total_returns,

    COUNT(DISTINCT return_id) AS unique_returns,

    COUNT_IF(return_id IS NULL) AS null_return_ids,

    COUNT_IF(transaction_id IS NULL) AS null_transaction_ids,

    COUNT_IF(return_qty <= 0) AS invalid_quantities,

    COUNT_IF(return_reason IS NULL) AS null_reasons

FROM fmcg_catalog.silver.returns;

-- COMMAND ----------

SELECT
    return_id,
    COUNT(*) AS duplicate_count
FROM fmcg_catalog.silver.returns
GROUP BY return_id
HAVING COUNT(*) > 1;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Build a returns summary**
-- MAGIC
-- MAGIC First analytics on the cleaned table: returns by reason — the "why do customers return"
-- MAGIC question a quality team asks. Gold's `vw_returns_summary` later turns this into a
-- MAGIC percentage view.

-- COMMAND ----------

SELECT
    return_reason,
    COUNT(*) AS total_return_transactions,
    SUM(return_qty) AS total_returned_quantity
FROM fmcg_catalog.silver.returns
GROUP BY return_reason
ORDER BY total_returned_quantity DESC;