-- Databricks notebook source
-- DBTITLE 1,Execution plan concept
-- MAGIC %md
-- MAGIC # Spark Performance — Reading Execution Plans
-- MAGIC
-- MAGIC **Concept.** When SQL runs on Spark, the **Catalyst optimizer** turns it into a physical plan:
-- MAGIC a tree of steps (scan → filter → join → shuffle → aggregate). `EXPLAIN` shows you that tree.
-- MAGIC Reading it is the single most useful performance skill — before touching any query, you look
-- MAGIC at what Spark *actually did*, not what you asked for.
-- MAGIC
-- MAGIC ## How to read a plan (bottom-up!)
-- MAGIC
-- MAGIC ```
-- MAGIC == Physical Plan ==
-- MAGIC Exchange (shuffle)          ← data moved across the network (expensive!)
-- MAGIC   SortAggregate            ← aggregation
-- MAGIC     Sort                   ← sort for the aggregate
-- MAGIC       Project / Filter     ← columns kept / rows dropped
-- MAGIC         FileScan (Delta)   ← data actually read from storage
-- MAGIC ```
-- MAGIC
-- MAGIC ## Red flags to look for
-- MAGIC
-- MAGIC | Symptom in the plan | What it usually means |
-- MAGIC |---|---|
-- MAGIC | `Exchange` / shuffle on a huge input | Join without pre-filtering, or wrong join strategy |
-- MAGIC | `Scan` reading more files/columns than needed | Missing partition filter or column pruning |
-- MAGIC | `BroadcastHashJoin` with a huge table on the wrong side | Should be shuffled (SMJ) instead |
-- MAGIC
-- MAGIC In this notebook you'll `EXPLAIN` real queries against the FMCG gold tables and learn to
-- MAGIC spot these patterns.
-- MAGIC
-- MAGIC > 💡 **What you'll learn:** to diagnose a slow query from evidence instead of superstition.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 1 — Run your first EXPLAIN query**
-- MAGIC
-- MAGIC `EXPLAIN FORMATTED` prints the *physical plan* — the exact operators Spark (here,
-- MAGIC Databricks' Photon engine) will execute: `PhotonScan` (read the Delta/Parquet files),
-- MAGIC `PhotonColumnarToRow`, `CollectLimit` for the LIMIT. Two things to read in the output:
-- MAGIC the **Output [10]** list (all 10 columns of fact_sales flow through) and the **file
-- MAGIC location** — proof the query reads from cloud storage, not a cache. The plan is your
-- MAGIC X-ray: every performance question starts here.

-- COMMAND ----------

EXPLAIN FORMATTED
SELECT *
FROM fmcg_catalog.gold.fact_sales
LIMIT 100;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **exercise – Column pruning**
-- MAGIC
-- MAGIC Instead of reading all 10 columns, Spark can read only the two required columns.
-- MAGIC
-- MAGIC This can reduce I/O, memory usage and processing overhead, especially with wide tables.

-- COMMAND ----------

EXPLAIN FORMATTED
SELECT
    transaction_id,
    sales_amount
FROM fmcg_catalog.gold.fact_sales
LIMIT 100;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Predicate Pushdown**
-- MAGIC
-- MAGIC Predicate pushdown means Spark applies filters as close to the data source as
-- MAGIC possible — ideally inside the file reader — so most rows are never transported at
-- MAGIC all. Run the query and find the proof in the plan: `DictionaryFilters:
-- MAGIC (transaction_date >= 2026-06-01)` attached to the scan. The filter travelled *down*
-- MAGIC into the Parquet reader; June-only rows were the only ones read.

-- COMMAND ----------

EXPLAIN FORMATTED
SELECT
    transaction_id,
    sales_amount
FROM fmcg_catalog.gold.fact_sales
WHERE transaction_date >= DATE '2026-06-01'
LIMIT 100;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Narrow vs Wide Transformations**
-- MAGIC
-- MAGIC Spark transformations fall into two categories based on how data moves between partitions:
-- MAGIC
-- MAGIC **Narrow transformations**
-- MAGIC
-- MAGIC * Each output partition depends on data from **at most one** input partition.
-- MAGIC * No data needs to be shuffled across the network between executors.
-- MAGIC * Operations like `filter`, `select`, `withColumn`, `map`, and `LIMIT` are narrow.
-- MAGIC * They are cheap, fast, and can be pipelined — Spark can process them in a single stage.
-- MAGIC
-- MAGIC **Wide transformations (shuffles)**
-- MAGIC
-- MAGIC * Each output partition depends on data from **many** input partitions.
-- MAGIC * Spark must exchange (shuffle) data across the network to regroup rows — for example by key or by sort order.
-- MAGIC * Operations like `groupBy` + aggregation, `join`, `orderBy`, and `distinct` are wide.
-- MAGIC * Shuffles are expensive: they involve disk I/O, network transfer, and serialization, and they introduce a **stage boundary** in the physical plan.
-- MAGIC
-- MAGIC In the `EXPLAIN FORMATTED` output you ran above, notice how simple `SELECT ... LIMIT` queries (narrow: column pruning and predicate pushdown only) complete in a single exchange-free stage. A query with a `GROUP BY` or `JOIN` would show an `Exchange` operator and a new stage boundary.
-- MAGIC
-- MAGIC **Why it matters:** minimizing wide transformations — or reducing the amount of data flowing into them — is one of the most effective ways to improve Spark query performance.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Now inspect a narrow operation**
-- MAGIC
-- MAGIC A WHERE on `sales_amount` — each partition filters itself, no data moves. In the
-- MAGIC plan you'll see one stage, a scan with a pushed-down filter, no Exchange operator.
-- MAGIC Narrow = cheap = pipelined in a single pass.

-- COMMAND ----------

EXPLAIN FORMATTED
SELECT
    transaction_id,
    sales_amount
FROM fmcg_catalog.gold.fact_sales
WHERE sales_amount > 2000;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Then inspect a wide operation**
-- MAGIC
-- MAGIC `GROUP BY store_id` must gather all rows per store together — a **shuffle**. The
-- MAGIC plan now shows an `Exchange hashpartitioning(store_id, ...)` operator and a stage
-- MAGIC boundary (and note the `AdaptiveSparkPlan` wrapper: AQE re-plans as statistics arrive).
-- MAGIC One extra operator, one network round-trip of data — the price of every GROUP BY and
-- MAGIC JOIN.

-- COMMAND ----------

EXPLAIN FORMATTED
SELECT
    store_id,
    SUM(sales_amount) AS total_revenue
FROM fmcg_catalog.gold.fact_sales
GROUP BY store_id;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Force a repartition** — up next: deliberately change the partition layout and
-- MAGIC watch the plan change.

-- COMMAND ----------

EXPLAIN FORMATTED
SELECT
    store_id,
    SUM(sales_amount) AS total_revenue
FROM fmcg_catalog.gold.fact_sales
DISTRIBUTE BY store_id;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Repartition by store**
-- MAGIC
-- MAGIC Re-distribute the data so every store's rows live in the same partition. Watch for
-- MAGIC the explicit Exchange/shuffle this introduces in the plan — you are paying for a
-- MAGIC regrouping on purpose (e.g., to co-locate data for a join or a partitioned write).

-- COMMAND ----------

EXPLAIN FORMATTED
SELECT
    store_id,
    SUM(sales_amount) AS total_revenue
FROM fmcg_catalog.gold.fact_sales
GROUP BY store_id
DISTRIBUTE BY store_id;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Senior Data Engineer interview question
-- MAGIC **Why is shuffle expensive in Spark?**
-- MAGIC
-- MAGIC Because it can involve:
-- MAGIC - Network data transfer between executors.
-- MAGIC - Disk I/O for intermediate shuffle data.
-- MAGIC - Serialization and deserialization.
-- MAGIC - Memory pressure and possible spills.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Partitions and Repartitioning
-- MAGIC
-- MAGIC **What is a partition?**
-- MAGIC
-- MAGIC A Spark dataset is split into **partitions** — chunks of rows that can be processed in parallel by different executors. The number of partitions determines your parallelism: too few partitions underutilize the cluster, while too many add scheduling overhead.
-- MAGIC
-- MAGIC **Repartitioning** changes how rows are distributed across partitions. In SQL you do it with `DISTRIBUTE BY <column>`, which forces a **shuffle** — data is exchanged across the network so all rows with the same value of that column land in the same partition.
-- MAGIC
-- MAGIC Compare the queries below:
-- MAGIC
-- MAGIC * The plain `GROUP BY store_id` already requires a shuffle by `store_id` to do the aggregation.
-- MAGIC * Adding `DISTRIBUTE BY store_id` forces a shuffle **upfront**, regrouping the data by store before the aggregation.
-- MAGIC
-- MAGIC In the `EXPLAIN FORMATTED` output, look for the **`Exchange hashpartitioning(store_id, ...)`** operator and the resulting **stage boundary** — repartitioning is never free, so only force it when you have a reason (e.g., co-locating data for multiple downstream joins or a costly write layout).

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Inspect repartitioning** — the EXPLAIN output for a distributed query: count the
-- MAGIC Exchange operators and stage boundaries; each one is shuffle cost you should be able
-- MAGIC to justify.

-- COMMAND ----------

EXPLAIN FORMATTED
SELECT *
FROM fmcg_catalog.gold.fact_sales
DISTRIBUTE BY store_id;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Now inspect coalescing**
-- MAGIC
-- MAGIC The mirror image: `coalesce` *merges* partitions without a shuffle — the plan shows
-- MAGIC no Exchange. It's the cheap way to shrink partition count (e.g., before writing few
-- MAGIC large files); the trade-off is it reduces parallelism, since merged partitions are
-- MAGIC processed by fewer tasks.

-- COMMAND ----------

EXPLAIN FORMATTED
SELECT *
FROM fmcg_catalog.gold.fact_sales
LIMIT 100;