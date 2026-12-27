-- Databricks notebook source
-- DBTITLE 1,Auto Loader schema evolution concept
-- MAGIC %md
-- MAGIC # Auto Loader — Schema Evolution
-- MAGIC
-- MAGIC **Concept.** Real files change: a new `loyalty_points` column appears in January's JSON.
-- MAGIC Auto Loader handles this with `cloudFiles.schemaEvolutionMode`:
-- MAGIC
-- MAGIC | Mode | Behavior when a new column appears |
-- MAGIC |---|---|
-- MAGIC | `addNewColumns` (recommended) | New column is added to the target schema; old data shows NULL |
-- MAGIC | `rescue` | Unknown columns are moved to `_rescued_data` (see notebook 03) |
-- MAGIC | `none` | Schema fixed — new columns ignored |
-- MAGIC
-- MAGIC ## Why this matters for streaming
-- MAGIC
-- MAGIC A batch load can be fixed and re-run after a schema change; a **stream is always on**.
-- MAGIC Without evolution, a new column either crashes the stream or is silently dropped —
-- MAGIC either way you lose data. With it, the stream keeps running and the schema grows safely.
-- MAGIC
-- MAGIC In this notebook you'll drop a file with a new column into the source path and watch the
-- MAGIC streaming table pick it up without restarting.
-- MAGIC
-- MAGIC > 💡 **What you'll learn:** designing ingestion that survives source changes — the difference
-- MAGIC > between a demo pipeline and one that runs unattended for months.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 1 — Create a JSON file with a new column**
-- MAGIC
-- MAGIC The source system evolves: a new file (sales_004.json) adds `discount_amount`, which
-- MAGIC the existing files don't have. First the paths are configured — source dir, schema
-- MAGIC location, checkpoints, target table — then the new file lands. Every Auto Loader
-- MAGIC practical needs these same four coordinates.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC source_path = "/Volumes/fmcg_catalog/bronze/raw_files/auto_loader_sales/"
-- MAGIC
-- MAGIC schema_path = "/Volumes/fmcg_catalog/bronze/raw_files/auto_loader_schema/"
-- MAGIC
-- MAGIC checkpoint_path = "/Volumes/fmcg_catalog/bronze/raw_files/auto_loader_checkpoint/"
-- MAGIC
-- MAGIC delta_checkpoint_path = "/Volumes/fmcg_catalog/bronze/raw_files/auto_loader_delta_checkpoint/"
-- MAGIC
-- MAGIC target_table = "fmcg_catalog.bronze.autoloader_sales"
-- MAGIC
-- MAGIC print("Paths configured successfully")

-- COMMAND ----------

-- MAGIC %python
-- MAGIC import json
-- MAGIC
-- MAGIC sales_data_4 = [
-- MAGIC     {
-- MAGIC         "transaction_id": "AL007",
-- MAGIC         "product_id": "P007",
-- MAGIC         "store_id": "S007",
-- MAGIC         "quantity": 3,
-- MAGIC         "sales_amount": 300.00,
-- MAGIC         "discount_amount": 30.00
-- MAGIC     },
-- MAGIC     {
-- MAGIC         "transaction_id": "AL008",
-- MAGIC         "product_id": "P008",
-- MAGIC         "store_id": "S008",
-- MAGIC         "quantity": 4,
-- MAGIC         "sales_amount": 400.00,
-- MAGIC         "discount_amount": 40.00
-- MAGIC     }
-- MAGIC ]
-- MAGIC
-- MAGIC dbutils.fs.put(
-- MAGIC     source_path + "sales_004.json",
-- MAGIC     "\n".join(json.dumps(row) for row in sales_data_4),
-- MAGIC     True
-- MAGIC )

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 2 — Inspect the current inferred schema**
-- MAGIC
-- MAGIC Re-read the source with Auto Loader's *default* evolution mode. Notice what the
-- MAGIC schema shows: the original six columns plus `_rescued_data` — the new
-- MAGIC `discount_amount` is NOT in the schema. In the default `rescue` mode, unknown columns
-- MAGIC don't fail the load, but they also don't join the table: they're diverted into the
-- MAGIC rescued-data column instead. That's the behaviour we're about to change.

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
-- MAGIC df.printSchema()

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 3 — Enable schema evolution**
-- MAGIC
-- MAGIC `cloudFiles.schemaEvolutionMode = addNewColumns` changes the contract: instead of
-- MAGIC rescuing unknown columns, Auto Loader now *adds them to the schema*. Fresh schema and
-- MAGIC checkpoint paths are used so this evolved stream doesn't collide with the earlier
-- MAGIC one's state. `printSchema()` now shows `discount_amount` as a first-class column.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC evolved_schema_path = (
-- MAGIC     "/Volumes/fmcg_catalog/bronze/raw_files/"
-- MAGIC     "auto_loader_evolved_schema/"
-- MAGIC )
-- MAGIC
-- MAGIC evolved_checkpoint_path = (
-- MAGIC     "/Volumes/fmcg_catalog/bronze/raw_files/"
-- MAGIC     "auto_loader_evolved_checkpoint/"
-- MAGIC )

-- COMMAND ----------

-- MAGIC %python
-- MAGIC df_evolved = (
-- MAGIC     spark.readStream
-- MAGIC     .format("cloudFiles")
-- MAGIC     .option("cloudFiles.format", "json")
-- MAGIC     .option("cloudFiles.schemaLocation", evolved_schema_path)
-- MAGIC     .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
-- MAGIC     .load(source_path)
-- MAGIC )

-- COMMAND ----------

-- MAGIC %python
-- MAGIC df_evolved.printSchema()

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 4 — Write the evolved stream to a separate Delta table**
-- MAGIC
-- MAGIC A one-shot batch-style run (`trigger(availableNow=True)` — process what exists, then
-- MAGIC stop) into its own target table, with two important options: `checkpointLocation`
-- MAGIC (remembers which files were already read) and `mergeSchema=true` (lets the Delta
-- MAGIC table itself grow the new column). Checkpoint = exactly-once across runs;
-- MAGIC mergeSchema = the write side of schema evolution.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC evolved_target_table = "fmcg_catalog.bronze.autoloader_sales_evolved"
-- MAGIC
-- MAGIC query = (
-- MAGIC     df_evolved.writeStream
-- MAGIC     .format("delta")
-- MAGIC     .outputMode("append")
-- MAGIC     .option("checkpointLocation", evolved_checkpoint_path)
-- MAGIC     .option("mergeSchema", "true")
-- MAGIC     .trigger(availableNow=True)
-- MAGIC     .toTable(evolved_target_table)
-- MAGIC )
-- MAGIC
-- MAGIC query.awaitTermination()
-- MAGIC
-- MAGIC print("Schema evolution ingestion completed.")

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 5 — Validate the table**
-- MAGIC
-- MAGIC 8 records, 8 unique transactions, and both measures — total revenue 2,700 and total
-- MAGIC discount 70 — aggregate fine. The older rows simply read NULL for `discount_amount`,
-- MAGIC just like the `ALTER TABLE ADD COLUMNS` demo in the Delta Lake notebook: evolution is
-- MAGIC additive, never destructive.

-- COMMAND ----------

SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT transaction_id) AS unique_transactions,
    ROUND(SUM(CAST(sales_amount AS DOUBLE)), 2) AS total_revenue,
    ROUND(SUM(CAST(discount_amount AS DOUBLE)), 2) AS total_discount
FROM fmcg_catalog.bronze.autoloader_sales_evolved;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Inspect the evolved table** — look at the actual rows: files 1–3 with NULL
-- MAGIC discount, files 4+ with real values, in one table, no rewrite, no reload.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Inspect the evolved table's schema and rows**
-- MAGIC
-- MAGIC `DESCRIBE TABLE` shows `discount_amount` is now a real column; the row-level SELECT
-- MAGIC shows old rows reading NULL for it and new rows carrying values — one table, two
-- MAGIC generations, no rewrite.

-- COMMAND ----------

DESCRIBE TABLE fmcg_catalog.bronze.autoloader_sales_evolved;

-- COMMAND ----------

SELECT
    transaction_id,
    product_id,
    quantity,
    sales_amount,
    discount_amount
FROM fmcg_catalog.bronze.autoloader_sales_evolved
ORDER BY transaction_id;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Setup for the next scenario — define paths**
-- MAGIC
-- MAGIC New coordinates for the rescued-data experiment: separate schema location,
-- MAGIC checkpoint, and target table, so its state can't contaminate the previous stream.
-- MAGIC Reusing this pattern is the safe way to experiment with Auto Loader.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC source_path = "/Volumes/fmcg_catalog/bronze/raw_files/auto_loader_sales/"
-- MAGIC
-- MAGIC rescued_schema_path = "/Volumes/fmcg_catalog/bronze/raw_files/rescued_schema/"
-- MAGIC
-- MAGIC rescued_checkpoint_path = "/Volumes/fmcg_catalog/bronze/raw_files/rescued_checkpoint/"
-- MAGIC
-- MAGIC rescued_target_table = "fmcg_catalog.bronze.autoloader_sales_rescued"

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Setup — create a problematic JSON file**
-- MAGIC
-- MAGIC sales_005.json carries two new kinds of trouble: `quantity` is the string
-- MAGIC "INVALID" (a type mismatch) and there's a brand-new `customer_feedback` column no
-- MAGIC schema knows about. Under strict schema enforcement this whole file would be rejected;
-- MAGIC the rescued-data mechanism (next notebook) will instead *preserve* the bad parts
-- MAGIC without losing the good ones.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC import json
-- MAGIC
-- MAGIC bad_sales_data = [
-- MAGIC     {
-- MAGIC         "transaction_id": "AL009",
-- MAGIC         "product_id": "P009",
-- MAGIC         "store_id": "S009",
-- MAGIC         "quantity": "INVALID",
-- MAGIC         "sales_amount": 500.00,
-- MAGIC         "discount_amount": 50.00,
-- MAGIC         "customer_feedback": "Good"
-- MAGIC     },
-- MAGIC     {
-- MAGIC         "transaction_id": "AL010",
-- MAGIC         "product_id": "P010",
-- MAGIC         "store_id": "S010",
-- MAGIC         "quantity": 5,
-- MAGIC         "sales_amount": 600.00,
-- MAGIC         "discount_amount": 60.00,
-- MAGIC         "customer_feedback": "Excellent"
-- MAGIC     }
-- MAGIC ]
-- MAGIC
-- MAGIC dbutils.fs.put(
-- MAGIC     source_path + "sales_005.json",
-- MAGIC     "\n".join(json.dumps(row) for row in bad_sales_data),
-- MAGIC     True
-- MAGIC )