-- Databricks notebook source
-- DBTITLE 1,Quarantine concept
-- MAGIC %md
-- MAGIC # Auto Loader — Quarantining Bad Records
-- MAGIC
-- MAGIC **Concept.** Some files are unfixable: corrupt JSON, wrong delimiters, half-written uploads.
-- MAGIC Failing the whole stream because of one bad file gives an attacker (or a flaky vendor FTP)
-- MAGIC the power to stop your pipeline. **Quarantine** flips that: bad files/rows go to a
-- MAGIC separate table, good data flows on, and someone fixes the bad batch later.
-- MAGIC
-- MAGIC ## The pattern
-- MAGIC
-- MAGIC ```
-- MAGIC new files → parse OK?  ── yes → target table
-- MAGIC                    └── no  → quarantine table (with the error, for review/replay)
-- MAGIC ```
-- MAGIC
-- MAGIC ## What makes a good quarantine table
-- MAGIC
-- MAGIC - Stores the original record **and** the failure reason
-- MAGIC - Is monitored — a growing quarantine table is an incident, not a feature
-- MAGIC - Supports **replay**: after fixing the source, reprocess quarantined records
-- MAGIC
-- MAGIC > 💡 **What you'll learn:** fault-tolerant pipeline design — deciding *in advance* what happens
-- MAGIC to data your pipeline can't parse, instead of discovering it during a 2 a.m. outage.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 1 — Build the quarantine table**
-- MAGIC
-- MAGIC Separate the suspects from the evidence: filter the rescued-data table to rows where
-- MAGIC `_rescued_data IS NOT NULL` — the AL009/AL010 problem rows — into their own Delta
-- MAGIC table, stamped `quarantined_at` with `current_timestamp()`. The full original row is
-- MAGIC kept (including the rescued payload), so nothing is ever lost while it awaits review.
-- MAGIC 2 records, 2 unique transactions.

-- COMMAND ----------

CREATE OR REPLACE TABLE fmcg_catalog.bronze.sales_quarantine
USING DELTA
AS
SELECT
    transaction_id,
    product_id,
    store_id,
    quantity,
    sales_amount,
    discount_amount,
    _rescued_data,
    current_timestamp() AS quarantined_at
FROM fmcg_catalog.bronze.autoloader_sales_rescued
WHERE _rescued_data IS NOT NULL;

-- COMMAND ----------

SELECT
    COUNT(*) AS quarantined_records,
    COUNT(DISTINCT transaction_id) AS unique_transactions
FROM fmcg_catalog.bronze.sales_quarantine;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 2 — Create the clean Silver table**
-- MAGIC
-- MAGIC The mirror image: only rows with *empty* rescued data flow to silver, and — the
-- MAGIC silver-layer signature move — the loose string types from Auto Loader inference are
-- MAGIC CAST to proper INT/DECIMAL. Bronze rescued everything; silver now enforces types on
-- MAGIC the survivors.

-- COMMAND ----------

CREATE OR REPLACE TABLE fmcg_catalog.silver.autoloader_sales_clean
USING DELTA
AS
SELECT
    transaction_id,
    product_id,
    store_id,
    CAST(quantity AS INT) AS quantity,
    CAST(sales_amount AS DECIMAL(12,2)) AS sales_amount,
    CAST(discount_amount AS DECIMAL(12,2)) AS discount_amount
FROM fmcg_catalog.bronze.autoloader_sales_rescued
WHERE _rescued_data IS NULL;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 3 — Validate the Silver table**
-- MAGIC
-- MAGIC 8 valid records, 8 unique transactions, 29 units, 2,700 revenue — the well-behaved
-- MAGIC majority, now typed and trustworthy. Note the arithmetic: 8 clean + 2 quarantined =
-- MAGIC 10 rows seen in total. Nothing vanished.

-- COMMAND ----------

SELECT
    COUNT(*) AS valid_records,
    COUNT(DISTINCT transaction_id) AS unique_transactions,
    SUM(quantity) AS total_quantity,
    SUM(sales_amount) AS total_revenue
FROM fmcg_catalog.silver.autoloader_sales_clean;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 4 — Check the separation**
-- MAGIC
-- MAGIC One UNION ALL, two counts: 8 valid in silver / 2 quarantined in bronze. This is the
-- MAGIC branch pattern every production pipeline uses — a quarantine path plus a clean path —
-- MAGIC and the two counts together should always account for every source row.

-- COMMAND ----------

SELECT
    'Valid Silver' AS record_type,
    COUNT(*) AS total_records
FROM fmcg_catalog.silver.autoloader_sales_clean

UNION ALL

SELECT
    'Quarantined' AS record_type,
    COUNT(*) AS total_records
FROM fmcg_catalog.bronze.sales_quarantine;