-- Databricks notebook source
-- DBTITLE 1,Rescued data concept
-- MAGIC %md
-- MAGIC # Auto Loader — Rescued Data
-- MAGIC
-- MAGIC **Concept.** When incoming files contain columns that don't fit the table schema, you have two
-- MAGIC choices: fail, or **rescue** — park the unexpected data in a special `_rescued_data` column
-- MAGIC so nothing is ever lost and someone can review it later.
-- MAGIC
-- MAGIC ## How it works
-- MAGIC
-- MAGIC - Enable `cloudFiles.schemaEvolutionMode = rescue` (or set `rescuedDataColumn`).
-- MAGIC - Any column not in the inferred/expected schema — wrong name, wrong type, or extra field —
-- MAGIC is stored as JSON inside `_rescued_data` for that row.
-- MAGIC - The load **succeeds**; the anomalies are quarantined *inside* the row instead of failing it.
-- MAGIC
-- MAGIC ## Rescue vs quarantine (next notebook)
-- MAGIC
-- MAGIC | | Rescued data | Quarantine table |
-- MAGIC |---|---|---|
-- MAGIC | Scope | Extra/mismatched **columns** | Entire malformed **rows** |
-- MAGIC | Where it goes | `_rescued_data` column in the target | Separate table for review |
-- MAGIC
-- MAGIC > 💡 **What you'll learn:** the "never drop data silently" design principle — every anomaly
-- MAGIC > is captured somewhere a human can find it.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 1 — Configure the rescued-data setup**
-- MAGIC
-- MAGIC Same four coordinates as before (source, schema location, checkpoint, target) — but
-- MAGIC this stream will run with `schemaEvolutionMode = rescue`, the setting that decides
-- MAGIC what happens to data that doesn't fit the schema.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC source_path = "/Volumes/fmcg_catalog/bronze/raw_files/auto_loader_sales/"
-- MAGIC
-- MAGIC rescued_schema_path = "/Volumes/fmcg_catalog/bronze/raw_files/rescued_schema/"
-- MAGIC
-- MAGIC rescued_checkpoint_path = "/Volumes/fmcg_catalog/bronze/raw_files/rescued_checkpoint/"
-- MAGIC
-- MAGIC rescued_target_table = "fmcg_catalog.bronze.autoloader_sales_rescued"
-- MAGIC
-- MAGIC print("All paths configured successfully.")

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 2 — Let Auto Loader infer the schema (with rescue on)**
-- MAGIC
-- MAGIC With inference, the schema happily grows to include `customer_feedback` — but it
-- MAGIC also types everything as string, and bad values like quantity "INVALID" would still
-- MAGIC be indistinguishable from good ones. This shows why inference alone isn't enough for
-- MAGIC curated tables.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC df_rescued = (
-- MAGIC     spark.readStream
-- MAGIC     .format("cloudFiles")
-- MAGIC     .option("cloudFiles.format", "json")
-- MAGIC     .option("cloudFiles.schemaLocation", rescued_schema_path)
-- MAGIC     .option("cloudFiles.schemaEvolutionMode", "rescue")
-- MAGIC     .option("rescuedDataColumn", "_rescued_data")
-- MAGIC     .load(source_path)
-- MAGIC )
-- MAGIC
-- MAGIC df_rescued.printSchema()

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 3 — Define the expected schema (take control)**
-- MAGIC
-- MAGIC Now declare the contract explicitly with a PySpark `StructType`: exact columns,
-- MAGIC exact types (INT quantity, DOUBLE amounts), and *no* customer_feedback. From here,
-- MAGIC Auto Loader enforces our schema instead of guessing one.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC from pyspark.sql.types import (
-- MAGIC     StructType, StructField,
-- MAGIC     StringType, IntegerType, DoubleType
-- MAGIC )
-- MAGIC
-- MAGIC expected_schema = StructType([
-- MAGIC     StructField("transaction_id", StringType(), True),
-- MAGIC     StructField("product_id", StringType(), True),
-- MAGIC     StructField("store_id", StringType(), True),
-- MAGIC     StructField("quantity", IntegerType(), True),
-- MAGIC     StructField("sales_amount", DoubleType(), True),
-- MAGIC     StructField("discount_amount", DoubleType(), True)
-- MAGIC ])

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 4 — Create the rescued-data stream**
-- MAGIC
-- MAGIC The recipe: `.schema(expected_schema)` + `schemaEvolutionMode = rescue` +
-- MAGIC `rescuedDataColumn = _rescued_data`. The result: the declared columns come through
-- MAGIC properly typed, and anything that doesn't fit — a bad type value, an unknown column —
-- MAGIC is diverted into `_rescued_data` as JSON instead of failing the load.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC df_rescued = (
-- MAGIC     spark.readStream
-- MAGIC     .format("cloudFiles")
-- MAGIC     .schema(expected_schema)
-- MAGIC     .option("cloudFiles.format", "json")
-- MAGIC     .option("cloudFiles.schemaLocation", rescued_schema_path)
-- MAGIC     .option("cloudFiles.schemaEvolutionMode", "rescue")
-- MAGIC     .option("rescuedDataColumn", "_rescued_data")
-- MAGIC     .load(source_path)
-- MAGIC )
-- MAGIC
-- MAGIC df_rescued.printSchema()

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 5 — Write to a separate Delta table**
-- MAGIC
-- MAGIC Same one-shot `availableNow` trigger and checkpoint pattern as before. After this
-- MAGIC run, the *good* fields of every file — including the problematic sales_005.json — are
-- MAGIC in the table, and the bad parts are captured, not dropped.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC query = (
-- MAGIC     df_rescued.writeStream
-- MAGIC     .format("delta")
-- MAGIC     .outputMode("append")
-- MAGIC     .option("checkpointLocation", rescued_checkpoint_path)
-- MAGIC     .trigger(availableNow=True)
-- MAGIC     .toTable(rescued_target_table)
-- MAGIC )
-- MAGIC
-- MAGIC query.awaitTermination()
-- MAGIC
-- MAGIC print("Rescued-data ingestion completed.")

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 6 — Inspect the rescued records**
-- MAGIC
-- MAGIC The two problem rows, side by side:
-- MAGIC
-- MAGIC - **AL009**: `quantity` is NULL in the column — but `"quantity":"INVALID"` sits
-- MAGIC   preserved inside `_rescued_data`. The row was NOT lost; the bad value was
-- MAGIC   quarantined for later review.
-- MAGIC - **AL010**: perfectly valid row — its only "crime" is the extra `customer_feedback`
-- MAGIC   column, which went to `_rescued_data` while the real fields loaded normally.
-- MAGIC
-- MAGIC Rescue = zero data loss *and* zero pipeline failure. That's the bronze-layer
-- MAGIC philosophy: land everything, recover everything.

-- COMMAND ----------

SELECT
    transaction_id,
    quantity,
    sales_amount,
    discount_amount,
    _rescued_data
FROM fmcg_catalog.bronze.autoloader_sales_rescued
WHERE transaction_id IN ('AL009', 'AL010');