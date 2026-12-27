-- Databricks notebook source
-- DBTITLE 1,Stream monitoring concept
-- MAGIC %md
-- MAGIC # Auto Loader — Monitoring a Stream
-- MAGIC
-- MAGIC **Concept.** A stream that stops is worse than a job that fails — jobs fail loudly,
-- MAGIC streams just... quietly stop ingesting. Monitoring means reading the stream's own
-- MAGIC progress metrics regularly and knowing what "healthy" looks like.
-- MAGIC
-- MAGIC ## Key streaming metrics to watch
-- MAGIC
-- MAGIC | Metric | Question it answers |
-- MAGIC |---|---|
-- MAGIC | `inputRowsPerSecond` / `processedRowsPerSecond` | Is the stream keeping up with incoming data? |
-- MAGIC | `numInputRows` (cumulative) | Is data actually flowing? Flat = stalled. |
-- MAGIC | `stateDurationMs` / batch duration | Are batches finishing on time? |
-- MAGIC | `latestOffset` / files seen | Is the stream discovering new files at all? |
-- MAGIC
-- MAGIC ## In this notebook
-- MAGIC
-- MAGIC You'll inspect a streaming query's status object (Python `query.status` / `query.lastProgress`)
-- MAGIC and translate those raw numbers into a health judgment: running, lagging, or stalled.
-- MAGIC
-- MAGIC > 💡 **What you'll learn:** the observability habit for streaming — "if you can't measure it,
-- MAGIC > you don't have a pipeline, you have a hope."

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 1 — Inspect your streaming query status**
-- MAGIC
-- MAGIC `spark.streams.active` is the control panel: for each live query it prints its name,
-- MAGIC id, and a `status` object (current state, triggers, sources). For our one-shot
-- MAGIC `availableNow` runs this list is usually empty by the time you look — which itself is
-- MAGIC the first monitoring lesson: a finished batch query leaves the *table*, not the
-- MAGIC query, as its record.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC for q in spark.streams.active:
-- MAGIC     print("Query Name:", q.name)
-- MAGIC     print("Query ID:", q.id)
-- MAGIC     print("Active:", q.isActive)
-- MAGIC     print("Status:", q.status)

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 2 — Inspect Delta table history (the durable record)**
-- MAGIC
-- MAGIC Since the queries are gone, read what they left behind: `DESCRIBE HISTORY` on the
-- MAGIC Auto Loader target shows `STREAMING UPDATE` commits, each carrying the query ID, the
-- MAGIC epoch (batch) number, and operation metrics like numOutputRows and numAddedFiles. The
-- MAGIC transaction log is the streaming pipeline's black box.

-- COMMAND ----------

DESCRIBE HISTORY fmcg_catalog.bronze.autoloader_sales;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Important production concepts**
-- MAGIC
-- MAGIC **A. Epoch ID**
-- MAGIC
-- MAGIC Your history shows:
-- MAGIC - Epoch 0: processed the initial four records.
-- MAGIC - Epoch 1: processed the next two records.
-- MAGIC An epoch is a batch of data processed by a streaming query.
-- MAGIC
-- MAGIC **B. Query ID**
-- MAGIC
-- MAGIC Both streaming updates have the same query ID:
-- MAGIC
-- MAGIC be185eae-e73a-473b-95e2-f5dab837f245
-- MAGIC
-- MAGIC This indicates that both batches belong to the same streaming query.
-- MAGIC
-- MAGIC **C. Operation metrics**
-- MAGIC
-- MAGIC For version 2:
-- MAGIC numOutputRows: 2
-- MAGIC numAddedFiles: 1
-- MAGIC numRemovedFiles: 0
-- MAGIC
-- MAGIC
-- MAGIC This means two rows were written into one new Delta data file, without removing existing files.
-- MAGIC
-- MAGIC **D. Transaction versions**
-- MAGIC
-- MAGIC Delta Lake maintains a transaction history. Each successful operation creates a new table version, allowing you to inspect historical states using Time Travel, subject to retention.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Inspect streaming progress** — `q.lastProgress` is the richest monitoring object
-- MAGIC per query: batch id, duration, sources, rows processed, state operators. Empty for
-- MAGIC finished one-shot queries; gold for a continuously running stream.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC for q in spark.streams.active:
-- MAGIC     print(q.lastProgress)

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Query the history like a table (the production habit)**
-- MAGIC
-- MAGIC `DESCRIBE HISTORY` can be used *inside* a FROM clause — so you can SELECT and filter
-- MAGIC it: here only STREAMING UPDATE operations, newest first. This is how you'd build an
-- MAGIC actual monitoring dashboard over your pipeline: query ID, epoch, rows written per
-- MAGIC batch, straight from the log.

-- COMMAND ----------

DESCRIBE HISTORY fmcg_catalog.bronze.autoloader_sales;

-- COMMAND ----------

SELECT
    version,
    timestamp,
    operation,
    operationParameters,
    operationMetrics
FROM (DESCRIBE HISTORY fmcg_catalog.bronze.autoloader_sales)
WHERE operation = 'STREAMING UPDATE'
ORDER BY version DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 3 — Re-run the stream (the checkpoint lesson)**
-- MAGIC
-- MAGIC Re-run the same Auto Loader with the *same* checkpoint. Watch what it ingests:
-- MAGIC nothing old, only files not yet seen (batchId picks up where it left off). The
-- MAGIC checkpoint is what makes Auto Loader exactly-once — you can re-run as many times as
-- MAGIC you like without duplicating rows. Corollary: a *deleted* checkpoint means the next
-- MAGIC run re-reads everything.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC source_path = "/Volumes/fmcg_catalog/bronze/raw_files/auto_loader_sales/"
-- MAGIC
-- MAGIC schema_path = "/Volumes/fmcg_catalog/bronze/raw_files/auto_loader_schema/"
-- MAGIC
-- MAGIC delta_checkpoint_path = (
-- MAGIC     "/Volumes/fmcg_catalog/bronze/raw_files/"
-- MAGIC     "auto_loader_delta_checkpoint/"
-- MAGIC )
-- MAGIC
-- MAGIC target_table = "fmcg_catalog.bronze.autoloader_sales"

-- COMMAND ----------

-- MAGIC %python
-- MAGIC df = (
-- MAGIC     spark.readStream
-- MAGIC     .format("cloudFiles")
-- MAGIC     .option("cloudFiles.format", "json")
-- MAGIC     .option("cloudFiles.schemaLocation", schema_path)
-- MAGIC     .load(source_path)
-- MAGIC )
-- MAGIC
-- MAGIC query = (
-- MAGIC     df.writeStream
-- MAGIC       .format("delta")
-- MAGIC       .option("mergeSchema", "true")
-- MAGIC       .option("checkpointLocation", delta_checkpoint_path)
-- MAGIC       .trigger(availableNow=True)
-- MAGIC       .toTable(target_table)
-- MAGIC )
-- MAGIC
-- MAGIC query.awaitTermination()
-- MAGIC
-- MAGIC print(query.lastProgress)
-- MAGIC print(query.status)

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Production monitoring checklist**
-- MAGIC
-- MAGIC You should monitor these metrics in a real pipeline:
-- MAGIC - Input rows and processing rate.
-- MAGIC - Files outstanding and backlog bytes.
-- MAGIC - Batch execution duration.
-- MAGIC - Corrupted or missing files.
-- MAGIC - Streaming query failures.
-- MAGIC - Delta transaction history.
-- MAGIC - Checkpoint health and continuity.