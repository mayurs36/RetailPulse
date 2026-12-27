-- Databricks notebook source
-- MAGIC %md
-- MAGIC **What is Delta Lake?**
-- MAGIC
-- MAGIC Delta Lake is an open-source storage framework that adds reliability and advanced data-management capabilities to data lakes.
-- MAGIC
-- MAGIC It provides features such as:
-- MAGIC - ACID transactions
-- MAGIC - Schema enforcement
-- MAGIC - Schema evolution
-- MAGIC - Time travel
-- MAGIC - Data versioning
-- MAGIC - Update, delete and merge operations
-- MAGIC - Optimized data management
-- MAGIC
-- MAGIC **Simple explanation:**
-- MAGIC A traditional data lake stores files such as CSV and Parquet. Delta Lake adds a transaction layer that tracks changes to data and helps maintain consistency.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Parquet vs Delta Lake**
-- MAGIC
-- MAGIC - Parquet: NO (Acid transactions, time travel, schema enforcement, transaction logs,UPDATE / DELETE / MERGE)
-- MAGIC - Delta Table: Yes(Acid transactions, time travel, schema enforcement, transaction logs,UPDATE / DELETE / MERGE)

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Delta Lake architecture
-- MAGIC
-- MAGIC **A. Data files**
-- MAGIC - Store actual table records.
-- MAGIC - Usually stored in Parquet format.
-- MAGIC - Contain the business data.
-- MAGIC
-- MAGIC **B. Transaction log (_delta_log)**
-- MAGIC - Tracks committed table changes.
-- MAGIC - Records which data files are added or removed.
-- MAGIC - Stores table metadata and schema information.
-- MAGIC - Helps Databricks reconstruct a consistent table version.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **ACID transactions**
-- MAGIC
-- MAGIC ACID represents four properties that help ensure reliable database transactions.
-- MAGIC
-- MAGIC - Atomicity:    All or nothing	
-- MAGIC - Consistency:	Data remains valid	
-- MAGIC - Isolation: 	Concurrent operations are controlled,	for eg:Two jobs updating a table don't expose partial changes
-- MAGIC - Durability:	Committed changes persist,	Eg. Successfully committed sales remain stored

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # Practicals

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 1 — Inspect our existing Delta tables**
-- MAGIC
-- MAGIC `DESCRIBE DETAIL` is Delta's "X-ray": format = delta, numFiles = 1, size ≈ 32 KB,
-- MAGIC no partition columns, plus metadata like deletion vectors and row tracking. Whenever you
-- MAGIC inherit a table, this is the first command to run — it tells you what the table *is*
-- MAGIC physically, not just its schema.

-- COMMAND ----------

DESCRIBE DETAIL fmcg_catalog.gold.fact_sales;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 2 — Check table history**
-- MAGIC
-- MAGIC `DESCRIBE HISTORY` lists every committed version: version number, timestamp, user,
-- MAGIC operation. Here: version 0, `CREATE OR REPLACE TABLE AS SELECT` — the whole gold layer
-- MAGIC started life in a single commit. Every future write appends a new row here.

-- COMMAND ----------

DESCRIBE HISTORY fmcg_catalog.gold.fact_sales;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 3 — Check table properties**
-- MAGIC
-- MAGIC `SHOW TBLPROPERTIES` reveals the table features Delta has enabled: deletion vectors,
-- MAGIC row tracking, v2 checkpoints, supported features like invariants and vacuum checks.
-- MAGIC These are mostly set automatically by Databricks — you're reading the engine's
-- MAGIC configuration, and some (like `delta.enableDeletionVectors`) directly affect how
-- MAGIC UPDATEs and DELETEs perform.

-- COMMAND ----------

SHOW TBLPROPERTIES fmcg_catalog.gold.fact_sales;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Delta Lake Time Travel and Versioning.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC 1. What is Time Travel?
-- MAGIC
-- MAGIC Delta Lake maintains a transaction history for each table.
-- MAGIC Whenever a transaction successfully changes a Delta table, a new version is committed.
-- MAGIC
-- MAGIC 2. How to access previous versions
-- MAGIC
-- MAGIC **Version number**
-- MAGIC SELECT *
-- MAGIC FROM fmcg_catalog.gold.fact_sales
-- MAGIC VERSION AS OF 0;
-- MAGIC
-- MAGIC **Timestamp**
-- MAGIC SELECT *
-- MAGIC FROM fmcg_catalog.gold.fact_sales
-- MAGIC TIMESTAMP AS OF '2026-12-20 10:00:00';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Check the version history again** — one table, one list of commits. The columns to
-- MAGIC read: `version` (which commit), `timestamp` (when), `userName` (who), `operation`
-- MAGIC (what kind of change), `operationParameters` (the details of that change).

-- COMMAND ----------

DESCRIBE HISTORY fmcg_catalog.gold.fact_sales;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Your turn — read the history like an auditor.** From the `DESCRIBE HISTORY` output:
-- MAGIC
-- MAGIC - Earliest available version: **0** (the CREATE OR REPLACE that built fact_sales)
-- MAGIC - Latest version: also 0 — no writes have happened since creation
-- MAGIC - Operation performed: `CREATE OR REPLACE TABLE AS SELECT` by your user
-- MAGIC
-- MAGIC One row of history = one table's entire biography so far.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Query the latest version** — a plain SELECT always reads the newest commit: 2,500
-- MAGIC rows. This is the number we'll compare against after asking for an *older* version.

-- COMMAND ----------

SELECT COUNT(*) AS latest_record_count
FROM fmcg_catalog.gold.fact_sales;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Query an earlier version** — append `VERSION AS OF 0` to the FROM clause and Delta
-- MAGIC re-reads the table *exactly as that commit saw it*. With only version 0 existing,
-- MAGIC this returns the same 2,500 rows — but after any UPDATE/DELETE you'd see the pre-change
-- MAGIC data. This is Time Travel: history is queryable, not just logged.

-- COMMAND ----------

SELECT COUNT(*) AS historical_record_count
FROM fmcg_catalog.gold.fact_sales
VERSION AS OF 0;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Compare historical and current records** — run both counts side by side (latest vs
-- MAGIC `VERSION AS OF`). Equal today; different the moment someone writes. Analysts use this
-- MAGIC pattern to answer "what changed and when?" without restoring anything.

-- COMMAND ----------

SELECT
    'Current' AS table_version,
    COUNT(*) AS total_records
FROM fmcg_catalog.gold.fact_sales
UNION ALL
SELECT
    'Historical' AS table_version,
    COUNT(*) AS total_records
FROM fmcg_catalog.gold.fact_sales
VERSION AS OF 0;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Delta Lake RESTORE – Recovering Accidentally Modified Data.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **What is RESTORE?**
-- MAGIC
-- MAGIC Suppose someone accidentally deletes 500 sales records from your FMCG sales table.
-- MAGIC
-- MAGIC Before deletion:
-- MAGIC Version 5
-- MAGIC 2,500 sales records.
-- MAGIC
-- MAGIC After accidental deletion:
-- MAGIC Version 6
-- MAGIC 2,000 sales records.
-- MAGIC
-- MAGIC You can use Delta Lake RESTORE to bring the table back to an earlier version.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Restore using a version number** — `RESTORE ... TO VERSION AS OF n` rolls the table
-- MAGIC back to commit n. Two subtleties: RESTORE itself is logged as a *new* version (so it's
-- MAGIC undoable), and any data written after version n is lost. That's why you always read
-- MAGIC DESCRIBE HISTORY first.

-- COMMAND ----------

RESTORE TABLE fmcg_catalog.gold.fact_sales
TO VERSION AS OF 0;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Or restore using a timestamp** — `TO TIMESTAMP AS OF` restores to the last commit
-- MAGIC before that moment. Use it when you know *when* things went wrong but not the exact
-- MAGIC version number.

-- COMMAND ----------

RESTORE TABLE fmcg_catalog.gold.fact_sales
TO TIMESTAMP AS OF '2026-12-21 19:41:19.671';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Inspect before restoring
-- MAGIC
-- MAGIC **Important**
-- MAGIC
-- MAGIC  We will not modify your actual production-style Gold table during this exercise.
-- MAGIC
-- MAGIC Notebook reminder: Continue in your existing notebook:

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 1 — Create a safe test table**
-- MAGIC
-- MAGIC Never rehearse disaster recovery on data you care about. Copy a small slice into a
-- MAGIC scratch table; every destructive operation from here on targets this table only.

-- COMMAND ----------

CREATE OR REPLACE TABLE fmcg_catalog.gold.fact_sales_restore_lab
AS
SELECT *
FROM fmcg_catalog.gold.fact_sales;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 2 — Check the record count** — the baseline. You can't verify a recovery
-- MAGIC if you never measured what "recovered" looks like.

-- COMMAND ----------

SELECT COUNT(*) AS total_records
FROM fmcg_catalog.gold.fact_sales_restore_lab;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 3 — Check history** — confirm the test table starts at a known version
-- MAGIC (0, the CTAS). This is the map you'll navigate back on.

-- COMMAND ----------

DESCRIBE HISTORY fmcg_catalog.gold.fact_sales_restore_lab;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 4 — Create a controlled change**
-- MAGIC
-- MAGIC Deliberately "break" the test table (delete some rows) so a new version is committed —
-- MAGIC simulating the accident RESTORE exists for. Safe because we caused it on purpose, on a
-- MAGIC throwaway copy. Note how the DELETE appends to history rather than erasing it.

-- COMMAND ----------

DELETE FROM fmcg_catalog.gold.fact_sales_restore_lab
WHERE transaction_id IN (
    SELECT transaction_id
    FROM fmcg_catalog.gold.fact_sales_restore_lab
    LIMIT 10
);

-- COMMAND ----------

SELECT COUNT(*)
FROM fmcg_catalog.gold.fact_sales_restore_lab;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 6 — Verify restoration**
-- MAGIC
-- MAGIC After the RESTORE: count is back to baseline, and `DESCRIBE HISTORY` shows both the
-- MAGIC DELETE commit *and* the RESTORE commit. Recovery is itself a logged, auditable
-- MAGIC operation — the timeline never breaks.

-- COMMAND ----------

SELECT COUNT(*) AS restored_records
FROM fmcg_catalog.gold.fact_sales_restore_lab;

-- COMMAND ----------

DESCRIBE HISTORY fmcg_catalog.gold.fact_sales_restore_lab;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Lesson 4: Delta Lake VACUUM and Data Retention.**

-- COMMAND ----------

-- MAGIC %md
-- MAGIC 1. **What is VACUUM?**
-- MAGIC
-- MAGIC VACUUM is a Delta Lake maintenance command that removes old, unreferenced data files from a Delta table's storage.
-- MAGIC
-- MAGIC For example:
-- MAGIC
-- MAGIC Imagine you update 100 sales records.
-- MAGIC - Delta writes new Parquet files containing the updated data.
-- MAGIC - Older Parquet files become obsolete.
-- MAGIC - The transaction log marks those old files as no longer active.
-- MAGIC - VACUUM can eventually remove those obsolete files.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **VACUUM syntax — dry run first**
-- MAGIC
-- MAGIC `VACUUM` reports (dry run) which obsolete files *would* be deleted, without deleting
-- MAGIC anything. Always dry-run before a real VACUUM — the file list it prints is your
-- MAGIC preview of an irreversible operation.

-- COMMAND ----------

VACUUM fmcg_catalog.gold.fact_sales
DRY RUN;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Actual VACUUM** — now the files are physically removed and storage is reclaimed.
-- MAGIC Compare the deleted-file list with the dry run: they should match exactly.

-- COMMAND ----------

VACUUM fmcg_catalog.gold.fact_sales;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Custom retention**
-- MAGIC
-- MAGIC `RETAIN 168 HOURS` keeps a week of obsolete files. The retention window is how far back
-- MAGIC Time Travel can reach after a VACUUM: files older than the window are gone for good —
-- MAGIC which is exactly why the default is 7 days and why shrinking it is a deliberate decision.

-- COMMAND ----------

VACUUM fmcg_catalog.gold.fact_sales
RETAIN 168 HOURS;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Do not casually run VACUUM with short retention periods.**
-- MAGIC
-- MAGIC It can permanently remove data files required to read historical table versions. Time Travel and RESTORE may stop working for those versions.
-- MAGIC
-- MAGIC Databricks also has a retention safety check to prevent unsafe VACUUM operations by default.
-- MAGIC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 1 — Inspect table history**
-- MAGIC
-- MAGIC Before vacuuming: read the log. How many versions exist? How much history is at
-- MAGIC stake? Vacuuming a table with one version is trivial; on a table with 500 versions it's
-- MAGIC a real decision.

-- COMMAND ----------

DESCRIBE HISTORY
fmcg_catalog.gold.fact_sales_restore_lab;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 2 — Check table details** — `numFiles` and size before the operation;
-- MAGIC the same query after VACUUM shows what actually changed on disk.

-- COMMAND ----------

DESCRIBE DETAIL
fmcg_catalog.gold.fact_sales_restore_lab;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 3 — Run VACUUM dry run**
-- MAGIC
-- MAGIC On our project tables the dry run typically reports nothing to delete — files are
-- MAGIC younger than the retention window. An empty result here is the *correct answer*, not a
-- MAGIC failure.

-- COMMAND ----------

VACUUM
fmcg_catalog.gold.fact_sales_restore_lab
DRY RUN;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### What is OPTIMIZE?
-- MAGIC OPTIMIZE improves Delta table performance by reorganizing small data files into larger, more efficient files.
-- MAGIC
-- MAGIC This process is commonly called compaction.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **OPTIMIZE syntax**
-- MAGIC
-- MAGIC `OPTIMIZE table` compacts many small files into fewer large ones. The syntax is
-- MAGIC trivial; the skill is knowing *when*: after workloads that write many small commits —
-- MAGIC streaming, Auto Loader, frequent MERGEs. Too few files → overhead; too many small
-- MAGIC files → the "small file problem" OPTIMIZE exists to fix.

-- COMMAND ----------

OPTIMIZE fmcg_catalog.gold.fact_sales;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **OPTIMIZE vs VACUUM**
-- MAGIC
-- MAGIC | Feature | OPTIMIZE | VACUUM |
-- MAGIC |---|---|---|
-- MAGIC | Main purpose | File compaction | Remove obsolete files |
-- MAGIC | Improves file layout | Yes | No |
-- MAGIC | Removes obsolete files physically | Not immediately | Yes |
-- MAGIC | Changes logical table records | No | No |
-- MAGIC | Helps query performance | Often | Primarily storage maintenance |

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 1 — Inspect current table details** — `numFiles` before OPTIMIZE: the
-- MAGIC "before" measurement you'll compare against.

-- COMMAND ----------

DESCRIBE DETAIL
fmcg_catalog.gold.fact_sales;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 2 — Run OPTIMIZE on a safe test table**
-- MAGIC
-- MAGIC Compaction merges small Parquet files into bigger ones, so each query opens fewer
-- MAGIC files. On a one-file scratch table the effect is invisible — which is exactly why we
-- MAGIC use a throwaway table rather than the real fact tables.

-- COMMAND ----------

OPTIMIZE
fmcg_catalog.gold.fact_sales_restore_lab;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 3 — Inspect table details again** — `numFiles` after: expect the count to
-- MAGIC drop (or stay at 1). The before/after comparison *is* the evidence of compaction —
-- MAGIC always measure both sides of a performance operation.

-- COMMAND ----------

DESCRIBE DETAIL
fmcg_catalog.gold.fact_sales_restore_lab;

-- COMMAND ----------

SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT transaction_id) AS unique_transactions,
    ROUND(SUM(sales_amount), 2) AS total_revenue
FROM fmcg_catalog.gold.fact_sales;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Z-ORDER**:
-- MAGIC
-- MAGIC Z-ORDER is a data-layout optimization technique that colocates related values in the same data files.
-- MAGIC
-- MAGIC For example, if analysts frequently filter sales by product_id, Z-ORDER can organize data to improve data skipping for that column.

-- COMMAND ----------

OPTIMIZE table_name
ZORDER BY (product_id, store_id);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **What is Liquid Clustering?**
-- MAGIC
-- MAGIC Liquid Clustering is a modern Delta Lake data-layout technique.
-- MAGIC
-- MAGIC It organizes data based on selected clustering columns and can adapt as data changes

-- COMMAND ----------

CREATE TABLE sales_clustered
CLUSTER BY (product_id, store_id)
AS
SELECT *
FROM fmcg_catalog.gold.fact_sales;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Apply this to our FMCG project**
-- MAGIC
-- MAGIC Before adding Z-ORDER or Liquid Clustering to real tables, ask whether the table needs
-- MAGIC it at all: how many files does it have, how big are they, and how do queries actually
-- MAGIC filter the data? Layout optimization on a tiny table is wasted effort.

-- COMMAND ----------

-- Product-level analysis
SELECT *
FROM fmcg_catalog.gold.fact_sales
WHERE product_id = 'P056';

-- COMMAND ----------

-- Store-level analysis
SELECT *
FROM fmcg_catalog.gold.fact_sales
WHERE store_id = 'S013';

-- COMMAND ----------

-- Date-level analysis
SELECT *
FROM fmcg_catalog.gold.fact_sales
WHERE transaction_date BETWEEN '2026-01-01' AND '2026-01-31';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 1 — Inspect clustering metadata**
-- MAGIC
-- MAGIC `SHOW TBLPROPERTIES` / `DESCRIBE DETAIL` reveal whether clustering columns are already
-- MAGIC set. On our tables `clusterByAuto` = true — Databricks is already managing clustering
-- MAGIC automatically, so manual Z-ORDER would be redundant.

-- COMMAND ----------

DESCRIBE DETAIL fmcg_catalog.gold.fact_sales;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 2 — Check frequent filter columns**
-- MAGIC
-- MAGIC Pick clustering keys from *query behaviour*, not intuition: which columns do reports
-- MAGIC actually filter on? In this project, dashboards slice by store and category — those
-- MAGIC would be the candidates if the table were large enough to benefit.

-- COMMAND ----------

SELECT
    product_id,
    COUNT(*) AS transactions,
    SUM(quantity) AS total_quantity,
    ROUND(SUM(sales_amount), 2) AS revenue
FROM fmcg_catalog.gold.fact_sales
GROUP BY product_id
ORDER BY revenue DESC
LIMIT 10;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 3 — Inspect table history** — even layout operations commit versions: the
-- MAGIC log records OPTIMIZE and clustering changes, not just data edits. The audit trail
-- MAGIC tracks the table's physical life too.

-- COMMAND ----------

DESCRIBE HISTORY fmcg_catalog.gold.fact_sales;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC We won't run Z-ORDER against your existing table because its metadata indicates automatic clustering is enabled. Also, the table currently has only one small file, so neither technique is likely to demonstrate a meaningful performance improvement.