-- Databricks notebook source
-- MAGIC %md
-- MAGIC **What is SCD?**
-- MAGIC SCD stands for Slowly Changing Dimension.
-- MAGIC
-- MAGIC In a Data Warehouse, dimension information can change over time.
-- MAGIC
-- MAGIC For example, a customer moves from Pune to Mumbai.
-- MAGIC
-- MAGIC **What is SCD Type 1?**
-- MAGIC SCD Type 1 overwrites the existing value with the new value.
-- MAGIC
-- MAGIC It does not maintain historical records.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical — Build SCD Type 1**
-- MAGIC
-- MAGIC The pattern: a dimension table + a feed of changed customers + one MERGE. Watch what
-- MAGIC happens to history (spoiler: it vanishes — that's what Type 1 means).

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 1 — Create the customer dimension**
-- MAGIC
-- MAGIC A dedicated `dim_customer_scd1` table so we can experiment without touching the real
-- MAGIC dim_customer. Same shape, deliberately — easy to compare the two approaches later.

-- COMMAND ----------

CREATE OR REPLACE TABLE fmcg_catalog.gold.dim_customer_scd1 (
    customer_id STRING,
    customer_name STRING,
    city STRING,
    segment STRING
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 2 — Insert initial records** — C001 Rahul (Pune), C002 Amit (Mumbai,
-- MAGIC Wholesale), C003 Priya. Memorize C001's city: Pune. That's the value Type 1 will
-- MAGIC overwrite — and Type 2 (next notebook) will preserve.

-- COMMAND ----------

INSERT INTO fmcg_catalog.gold.dim_customer_scd1
VALUES
('C001', 'Rahul', 'Pune', 'Retail'),
('C002', 'Amit', 'Mumbai', 'Wholesale'),
('C003', 'Priya', 'Nashik', 'Retail');

-- COMMAND ----------

SELECT *
FROM fmcg_catalog.gold.dim_customer_scd1
ORDER BY customer_id;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 3 — Create the source updates feed**
-- MAGIC
-- MAGIC The "source system" that knows about changes: same four columns, no history columns,
-- MAGIC no operation flags — just the *new truth* per customer. Most business source systems
-- MAGIC look like this, which is why dimensions need SCD strategies at all.

-- COMMAND ----------

CREATE OR REPLACE TABLE fmcg_catalog.bronze.customer_updates_scd1 (
    customer_id STRING,
    customer_name STRING,
    city STRING,
    segment STRING
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Insert the updates** — C001 moved Pune → Mumbai, C002 upgraded Wholesale → Premium,
-- MAGIC C004 is brand new. Two updates and one arrival: exactly the cases a MERGE must
-- MAGIC handle.

-- COMMAND ----------

INSERT INTO fmcg_catalog.bronze.customer_updates_scd1
VALUES
('C001', 'Rahul', 'Mumbai', 'Retail'),
('C002', 'Amit', 'Mumbai', 'Premium'),
('C004', 'Sneha', 'Pune', 'Retail');

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Apply SCD Type 1 with one MERGE**
-- MAGIC
-- MAGIC `WHEN MATCHED` → overwrite every attribute with the source's values (no history
-- MAGIC kept — the old Pune row is gone forever). `WHEN NOT MATCHED` → insert the new
-- MAGIC customer. The result row counts (2 updated, 1 inserted) read like an audit line for
-- MAGIC free.

-- COMMAND ----------

MERGE INTO fmcg_catalog.gold.dim_customer_scd1 AS target

USING fmcg_catalog.bronze.customer_updates_scd1 AS source

ON target.customer_id = source.customer_id

WHEN MATCHED THEN
    UPDATE SET
        target.customer_name = source.customer_name,
        target.city = source.city,
        target.segment = source.segment

WHEN NOT MATCHED THEN
    INSERT (
        customer_id,
        customer_name,
        city,
        segment
    )
    VALUES (
        source.customer_id,
        source.customer_name,
        source.city,
        source.segment
    );

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Validate the dimension**
-- MAGIC
-- MAGIC C001 now shows Mumbai — and there is *no trace* it was ever in Pune. 4 rows, latest
-- MAGIC values only. That's the trade-off of Type 1: simple, storage-cheap, current — but
-- MAGIC no history. If Finance asks "what was C001's city in March?", Type 1 cannot answer;
-- MAGIC that's SCD Type 2's job.

-- COMMAND ----------

SELECT *
FROM fmcg_catalog.gold.dim_customer_scd1
ORDER BY customer_id;