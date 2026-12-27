-- Databricks notebook source
-- DBTITLE 1,Incremental processing concept
-- MAGIC %md
-- MAGIC # Incremental Processing — Load Only What's New
-- MAGIC
-- MAGIC **Concept.** Reloading the whole table every night is a **full load** — simple but slow and
-- MAGIC wasteful as data grows. An **incremental load** processes only rows that are new or changed
-- MAGIC since the last run, identified by a **watermark** column like `updated_at`.
-- MAGIC
-- MAGIC ## Full vs incremental
-- MAGIC
-- MAGIC | | Full load | Incremental load |
-- MAGIC |---|---|---|
-- MAGIC | Rows processed | Every row, every run | Only new/changed rows |
-- MAGIC | Runtime | Grows with table size | Stays roughly constant |
-- MAGIC | Complexity | Low | Medium (must handle updates, not just inserts) |
-- MAGIC
-- MAGIC ## The key tool: `MERGE` (upsert)
-- MAGIC
-- MAGIC ```sql
-- MAGIC MERGE INTO target t
-- MAGIC USING source s ON t.id = s.id
-- MAGIC WHEN MATCHED AND t.updated_at < s.updated_at THEN UPDATE SET *
-- MAGIC WHEN NOT MATCHED THEN INSERT *;
-- MAGIC ```
-- MAGIC
-- MAGIC - **WHEN MATCHED → UPDATE** — the row already exists (e.g. quantity changed) → update it.
-- MAGIC - **WHEN NOT MATCHED → INSERT** — a brand-new row → insert it.
-- MAGIC
-- MAGIC This notebook simulates a source table receiving new rows over time and syncs them into a target
-- MAGIC with MERGE — the everyday engine of incremental pipelines.
-- MAGIC
-- MAGIC > 💡 **What you'll learn:** the watermark + MERGE pattern used by virtually every production
-- MAGIC > batch pipeline — and why `updated_at` on every source row is worth fighting for.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 1 — Create the source table**
-- MAGIC
-- MAGIC A small lab stands in for a real source system. The key column is `updated_at` — a
-- MAGIC change timestamp. Incremental processing is only possible when the source can tell you
-- MAGIC *what changed and when*; without a watermark column you're stuck full-reloading.

-- COMMAND ----------

CREATE OR REPLACE TABLE fmcg_catalog.bronze.incremental_sales_source (
    transaction_id STRING,
    product_id STRING,
    quantity INT,
    sales_amount DECIMAL(10,2),
    updated_at TIMESTAMP
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 2 — Insert initial data** — three source rows (T001–T003), each stamped
-- MAGIC with a different `updated_at`. Treat these as "day one" of history.

-- COMMAND ----------

INSERT INTO fmcg_catalog.bronze.incremental_sales_source
VALUES
('T001', 'P001', 2, 100, TIMESTAMP '2026-12-20 10:00:00'),
('T002', 'P002', 3, 200, TIMESTAMP '2026-12-21 11:00:00'),
('T003', 'P003', 4, 300, TIMESTAMP '2026-12-22 12:00:00');

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 3 — Create the target table (empty, same schema)**
-- MAGIC
-- MAGIC `WHERE 1 = 0` is the classic trick: CTAS copies the *schema* but not a single row.
-- MAGIC We get a structurally identical silver table to load into — no manual column list to
-- MAGIC keep in sync.

-- COMMAND ----------

CREATE OR REPLACE TABLE fmcg_catalog.silver.incremental_sales_target
AS
SELECT *
FROM fmcg_catalog.bronze.incremental_sales_source
WHERE 1 = 0;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 4 — Perform the initial load** — the one full copy (all 3 rows). After
-- MAGIC this first load, we never bulk-load again: everything from here on is *new data only*.
-- MAGIC The COUNT below confirms the starting point.

-- COMMAND ----------

INSERT INTO fmcg_catalog.silver.incremental_sales_target
SELECT *
FROM fmcg_catalog.bronze.incremental_sales_source;

-- COMMAND ----------

SELECT COUNT(*)
FROM fmcg_catalog.silver.incremental_sales_target;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 5 — New data arrives at the source** — two fresh rows (T004, T005) land
-- MAGIC in bronze. The target doesn't know about them yet. This simulates a new batch/day.

-- COMMAND ----------

INSERT INTO fmcg_catalog.bronze.incremental_sales_source
VALUES
('T004', 'P004', 5, 400, TIMESTAMP '2026-12-23 09:00:00'),
('T005', 'P005', 6, 500, TIMESTAMP '2026-12-23 10:00:00');

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 6 — Process only the new records**
-- MAGIC
-- MAGIC The `WHERE updated_at > <last watermark>` filter is the heart of incremental
-- MAGIC processing: only rows newer than the last load move to silver — 2 rows, not all 5. In
-- MAGIC production that watermark is tracked automatically (Auto Loader checkpoints, MERGE).
-- MAGIC Note the limitation: plain INSERT-append can't handle rows that were *updated* or
-- MAGIC *deleted* at the source — that's exactly what CDC solves next.

-- COMMAND ----------

INSERT INTO fmcg_catalog.silver.incremental_sales_target
SELECT *
FROM fmcg_catalog.bronze.incremental_sales_source
WHERE updated_at > TIMESTAMP '2026-12-22 12:00:00';

-- COMMAND ----------

SELECT *
FROM fmcg_catalog.silver.incremental_sales_target
ORDER BY transaction_id;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Lesson 10: Change Data Capture (CDC) in Databricks.**

-- COMMAND ----------

-- MAGIC %md
-- MAGIC CDC is one of the most important concepts in production Data Engineering. It helps us capture changes from source systems without reloading entire datasets.