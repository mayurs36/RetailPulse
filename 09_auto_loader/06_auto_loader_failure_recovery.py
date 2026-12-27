# Databricks notebook source
# DBTITLE 1,Failure recovery concept
# MAGIC %md
# MAGIC # Auto Loader — Failure & Recovery
# MAGIC
# MAGIC **Concept — checkpoints.** What happens when a stream crashes mid-batch — after reading
# MAGIC 5,000 files but before committing? Restarting from zero would duplicate everything.
# MAGIC Auto Loader's **checkpoint location** stores exactly how far the stream got, so on restart
# MAGIC it resumes from the last committed point.
# MAGIC
# MAGIC ## The recovery guarantees
# MAGIC
# MAGIC | Failure | Recovery behavior |
# MAGIC |---|---|
# MAGIC | Crash mid-batch | Uncommitted work is discarded; batch replays from checkpoint |
# MAGIC | Already-written files | **Not reprocessed** — tracked in the checkpoint's file inventory |
# MAGIC | Corrupt file | Stream retries / quarantines (see notebook 04), then continues |
# MAGIC
# MAGIC This is what "**exactly-once**" means in practice: not that failures can't happen, but that
# MAGIC recovery never produces duplicate or lost data.
# MAGIC
# MAGIC ## In this notebook
# MAGIC
# MAGIC Simulate a failure mid-stream, restart from the checkpoint, and verify the target table
# MAGIC contains each record exactly once.
# MAGIC
# MAGIC > 💡 **What you'll learn:** why every serious streaming pipeline has a checkpoint location —
# MAGIC > and how to test recovery *before* you need it in production.

# COMMAND ----------

# MAGIC %md
# MAGIC **Step 1 — Configure the lab paths**
# MAGIC
# MAGIC A clean, isolated lab (own source dir, schema location, checkpoint, target table) —
# MAGIC because this notebook deliberately restarts streams and must not disturb the other
# MAGIC Auto Loader experiments' checkpoints.

# COMMAND ----------

source_path = "/Volumes/fmcg_catalog/bronze/raw_files/recovery_lab/"

schema_path = "/Volumes/fmcg_catalog/bronze/raw_files/recovery_schema/"

checkpoint_path = "/Volumes/fmcg_catalog/bronze/raw_files/recovery_checkpoint/"

target_table = "fmcg_catalog.bronze.autoloader_recovery_lab"

dbutils.fs.mkdirs(source_path)

print("Recovery lab paths configured.")

# COMMAND ----------

# MAGIC %md
# MAGIC **Step 2 — Create sample JSON files** — two clean transactions (REC001, REC002) land
# MAGIC in the source directory. The `dbutils.fs.ls` confirms the file is really there before
# MAGIC any stream touches it.

# COMMAND ----------

import json

recovery_data = [
    {
        "transaction_id": "REC001",
        "product_id": "P001",
        "quantity": 5,
        "sales_amount": 500.00
    },
    {
        "transaction_id": "REC002",
        "product_id": "P002",
        "quantity": 3,
        "sales_amount": 300.00
    }
]

dbutils.fs.put(
    source_path + "recovery_001.json",
    "\n".join(json.dumps(row) for row in recovery_data),
    True
)

display(dbutils.fs.ls(source_path))

# COMMAND ----------

# MAGIC %md
# MAGIC **Step 3 — Create the Auto Loader stream**
# MAGIC
# MAGIC The familiar `readStream` + cloudFiles setup with schema inference. Note that just
# MAGIC defining the stream doesn't read anything yet — Spark streams are lazy; nothing
# MAGIC happens until the write starts.

# COMMAND ----------

df_recovery = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", schema_path)
    .load(source_path)
)

df_recovery.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC **Step 4 — Perform the initial ingestion** — first one-shot run: reads the source,
# MAGIC writes 2 rows to the Delta table, and — crucially — records in the checkpoint which
# MAGIC files it has already seen. This checkpoint is the state we'll test under "restart".

# COMMAND ----------

recovery_query = (
    df_recovery.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", checkpoint_path)
    .trigger(availableNow=True)
    .toTable(target_table)
)

recovery_query.awaitTermination()

print("Initial recovery lab ingestion completed.")

# COMMAND ----------

# MAGIC %md
# MAGIC **Step 5 — Validate** — baseline: 2 records, 2 unique transactions, 800 revenue.
# MAGIC If the restart later duplicates these, these numbers will double — that's the test.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_records,
# MAGIC     COUNT(DISTINCT transaction_id) AS unique_transactions,
# MAGIC     SUM(sales_amount) AS total_revenue
# MAGIC FROM fmcg_catalog.bronze.autoloader_recovery_lab;

# COMMAND ----------

# MAGIC %md
# MAGIC **Step 6 — Simulate a pipeline restart**
# MAGIC
# MAGIC Rebuild the *same* stream definition from scratch — exactly what happens after a
# MAGIC cluster restart, a job failure, or a redeploy — using the same source, schema location
# MAGIC and, most importantly, the **same checkpoint**. The question this answers: does the
# MAGIC new run re-read the old files?

# COMMAND ----------

restarted_query = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", schema_path)
    .load(source_path)
    .writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", checkpoint_path)
    .trigger(availableNow=True)
    .toTable(target_table)
)

restarted_query.awaitTermination()

print("Pipeline restarted successfully.")

# COMMAND ----------

# MAGIC %md
# MAGIC **Step 7 — Validate duplicate prevention**
# MAGIC
# MAGIC Still 2 / 2 / 800 — identical to before the restart. The checkpoint told the new
# MAGIC run exactly which files were already consumed, so nothing was re-ingested. This is
# MAGIC Auto Loader's exactly-once guarantee surviving a restart, proven with numbers.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_records,
# MAGIC     COUNT(DISTINCT transaction_id) AS unique_transactions,
# MAGIC     SUM(sales_amount) AS total_revenue
# MAGIC FROM fmcg_catalog.bronze.autoloader_recovery_lab;

# COMMAND ----------

# MAGIC %md
# MAGIC **Step 8 — Create another JSON file** — new data arrives after the restart: the
# MAGIC normal steady-state of a live pipeline. The stream has never seen this file.

# COMMAND ----------

new_recovery_data = [
    {
        "transaction_id": "REC003",
        "product_id": "P003",
        "quantity": 4,
        "sales_amount": 400.00
    },
    {
        "transaction_id": "REC004",
        "product_id": "P004",
        "quantity": 2,
        "sales_amount": 200.00
    }
]

dbutils.fs.put(
    source_path + "recovery_002.json",
    "\n".join(json.dumps(row) for row in new_recovery_data),
    True
)

# COMMAND ----------

# MAGIC %md
# MAGIC **Step 9 — Restart the stream again** — same definition, same checkpoint. This run
# MAGIC should pick up *only* the new file: old ones are checkpointed as done, new one
# MAGIC isn't.

# COMMAND ----------

new_query = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", schema_path)
    .load(source_path)
    .writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", checkpoint_path)
    .trigger(availableNow=True)
    .toTable(target_table)
)

new_query.awaitTermination()

print("New file processed successfully.")

# COMMAND ----------

# MAGIC %md
# MAGIC **Step 10 — Validate the final state**
# MAGIC
# MAGIC The counts grew by exactly the new file's rows — and the distinct-transaction count
# MAGIC still matches the total. The full recovery contract demonstrated: **no duplicates on
# MAGIC restart, no data missed either**. That combination is what production systems mean by
# MAGIC exactly-once ingestion.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_records,
# MAGIC     COUNT(DISTINCT transaction_id) AS unique_transactions,
# MAGIC     SUM(sales_amount) AS total_revenue
# MAGIC FROM fmcg_catalog.bronze.autoloader_recovery_lab;