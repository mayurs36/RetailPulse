-- Databricks notebook source
-- MAGIC %md
-- MAGIC **What is Auto Loader?**
-- MAGIC
-- MAGIC Auto Loader is a Databricks feature that incrementally processes new files arriving in cloud storage.
-- MAGIC
-- MAGIC For example, imagine an FMCG company receives sales files throughout the day:
-- MAGIC
-- MAGIC Instead of manually loading each file, Auto Loader discovers new files and processes them incrementally.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Auto Loader vs COPY INTO**
-- MAGIC
-- MAGIC | Feature | COPY INTO | Auto Loader |
-- MAGIC |---|---|---|
-- MAGIC | Ingestion | Incremental file loading | Incremental file discovery and ingestion |
-- MAGIC | Processing style | SQL file ingestion | Structured Streaming |
-- MAGIC | New file detection | On subsequent executions | Continuous or scheduled micro-batches |
-- MAGIC | Checkpointing | Uses file tracking metadata | Uses streaming checkpoints |
-- MAGIC | Schema evolution | Supported | Supported |
-- MAGIC | Best use | Simple file ingestion | Scalable ongoing ingestion |

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **5. Important Auto Loader concepts**
-- MAGIC
-- MAGIC **A. Schema inference:**
-- MAGIC Auto Loader can infer the schema from incoming files.
-- MAGIC
-- MAGIC **B. Schema evolution:**
-- MAGIC It can detect new columns and support schema changes through configured evolution modes.
-- MAGIC
-- MAGIC **C. Checkpointing:**
-- MAGIC It remembers which files or offsets have already been processed so that processing can resume after failures.
-- MAGIC
-- MAGIC **D. File notification vs directory listing:**
-- MAGIC Auto Loader can discover files through directory listing or supported file-notification mechanisms.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Understand our lab architecture**
-- MAGIC
-- MAGIC ```mermaid
-- MAGIC flowchart LR
-- MAGIC     A["Incoming JSON files<br>FMCG sales events"] --> B["Auto Loader<br>cloudFiles source"]
-- MAGIC     B --> C["Schema + Checkpoint<br>Schema tracking and progress tracking"]
-- MAGIC     C --> D[("Bronze Delta table<br>Incrementally ingested sales")]
-- MAGIC ```

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Create our sample incoming files**

-- COMMAND ----------

-- MAGIC %python
-- MAGIC source_path = "/Volumes/fmcg_catalog/bronze/raw_files/auto_loader_sales/"
-- MAGIC
-- MAGIC schema_path = "/Volumes/fmcg_catalog/bronze/raw_files/auto_loader_schema/"
-- MAGIC
-- MAGIC checkpoint_path = "/Volumes/fmcg_catalog/bronze/raw_files/auto_loader_checkpoint/"
-- MAGIC
-- MAGIC target_table = "fmcg_catalog.bronze.autoloader_sales"
-- MAGIC
-- MAGIC print("Source:", source_path)
-- MAGIC print("Schema:", schema_path)
-- MAGIC print("Checkpoint:", checkpoint_path)
-- MAGIC print("Target:", target_table)

-- COMMAND ----------

-- MAGIC %python
-- MAGIC import json
-- MAGIC
-- MAGIC sales_data_1 = [
-- MAGIC     {
-- MAGIC         "transaction_id": "AL001",
-- MAGIC         "product_id": "P001",
-- MAGIC         "store_id": "S001",
-- MAGIC         "quantity": 5,
-- MAGIC         "sales_amount": 250.00
-- MAGIC     },
-- MAGIC     {
-- MAGIC         "transaction_id": "AL002",
-- MAGIC         "product_id": "P002",
-- MAGIC         "store_id": "S002",
-- MAGIC         "quantity": 3,
-- MAGIC         "sales_amount": 450.00
-- MAGIC     }
-- MAGIC ]
-- MAGIC
-- MAGIC sales_data_2 = [
-- MAGIC     {
-- MAGIC         "transaction_id": "AL003",
-- MAGIC         "product_id": "P003",
-- MAGIC         "store_id": "S003",
-- MAGIC         "quantity": 4,
-- MAGIC         "sales_amount": 320.00
-- MAGIC     },
-- MAGIC     {
-- MAGIC         "transaction_id": "AL004",
-- MAGIC         "product_id": "P004",
-- MAGIC         "store_id": "S004",
-- MAGIC         "quantity": 2,
-- MAGIC         "sales_amount": 180.00
-- MAGIC     }
-- MAGIC ]
-- MAGIC
-- MAGIC dbutils.fs.mkdirs(source_path)
-- MAGIC
-- MAGIC dbutils.fs.put(
-- MAGIC     source_path + "sales_001.json",
-- MAGIC     "\n".join(json.dumps(row) for row in sales_data_1),
-- MAGIC     True
-- MAGIC )
-- MAGIC
-- MAGIC dbutils.fs.put(
-- MAGIC     source_path + "sales_002.json",
-- MAGIC     "\n".join(json.dumps(row) for row in sales_data_2),
-- MAGIC     True
-- MAGIC )
-- MAGIC
-- MAGIC display(dbutils.fs.ls(source_path))

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **2. Next practical: Configure Auto Loader**

-- COMMAND ----------

-- MAGIC %python
-- MAGIC query = (
-- MAGIC     df.writeStream
-- MAGIC       .format("delta")
-- MAGIC       .outputMode("append")
-- MAGIC       .option("checkpointLocation", checkpoint_path)
-- MAGIC       .trigger(availableNow=True)
-- MAGIC       .toTable(target_table)
-- MAGIC )
-- MAGIC
-- MAGIC query.awaitTermination()
-- MAGIC
-- MAGIC print("Auto Loader ingestion completed.")

-- COMMAND ----------

SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT transaction_id) AS unique_transactions,
    ROUND(SUM(sales_amount), 2) AS total_revenue
FROM fmcg_catalog.bronze.autoloader_sales;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 1 – Create a separate checkpoint for the Delta sink**

-- COMMAND ----------

-- MAGIC %python
-- MAGIC delta_checkpoint_path = (
-- MAGIC     "/Volumes/fmcg_catalog/bronze/raw_files/"
-- MAGIC     "auto_loader_delta_checkpoint/"
-- MAGIC )
-- MAGIC
-- MAGIC print(delta_checkpoint_path)

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 2 – Run Auto Loader again with the new checkpoint**

-- COMMAND ----------

-- MAGIC %python
-- MAGIC query = (
-- MAGIC     df.writeStream
-- MAGIC       .format("delta")
-- MAGIC       .outputMode("append")
-- MAGIC       .option("checkpointLocation", delta_checkpoint_path)
-- MAGIC       .trigger(availableNow=True)
-- MAGIC       .toTable(target_table)
-- MAGIC )
-- MAGIC
-- MAGIC query.awaitTermination()
-- MAGIC
-- MAGIC print("Auto Loader ingestion completed.")

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 3 – Validate the Bronze table**

-- COMMAND ----------

SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT transaction_id) AS unique_transactions,
    ROUND(SUM(sales_amount), 2) AS total_revenue
FROM fmcg_catalog.bronze.autoloader_sales;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 1 – Create a third JSON file**

-- COMMAND ----------

-- MAGIC %python
-- MAGIC import json
-- MAGIC
-- MAGIC sales_data_3 = [
-- MAGIC     {
-- MAGIC         "transaction_id": "AL005",
-- MAGIC         "product_id": "P005",
-- MAGIC         "store_id": "S005",
-- MAGIC         "quantity": 6,
-- MAGIC         "sales_amount": 600.00
-- MAGIC     },
-- MAGIC     {
-- MAGIC         "transaction_id": "AL006",
-- MAGIC         "product_id": "P006",
-- MAGIC         "store_id": "S006",
-- MAGIC         "quantity": 2,
-- MAGIC         "sales_amount": 200.00
-- MAGIC     }
-- MAGIC ]
-- MAGIC
-- MAGIC dbutils.fs.put(
-- MAGIC     source_path + "sales_003.json",
-- MAGIC     "\n".join(json.dumps(row) for row in sales_data_3),
-- MAGIC     True
-- MAGIC )
-- MAGIC
-- MAGIC display(dbutils.fs.ls(source_path))

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 2 – Rerun the streaming query**

-- COMMAND ----------

-- MAGIC %python
-- MAGIC query = (
-- MAGIC     df.writeStream
-- MAGIC       .format("delta")
-- MAGIC       .outputMode("append")
-- MAGIC       .option("checkpointLocation", delta_checkpoint_path)
-- MAGIC       .trigger(availableNow=True)
-- MAGIC       .toTable(target_table)
-- MAGIC )
-- MAGIC
-- MAGIC query.awaitTermination()
-- MAGIC
-- MAGIC print("Incremental ingestion completed.")

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 3 – Validate**

-- COMMAND ----------

SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT transaction_id) AS unique_transactions,
    ROUND(SUM(sales_amount), 2) AS total_revenue
FROM fmcg_catalog.bronze.autoloader_sales;