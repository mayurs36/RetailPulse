# Databricks notebook source
# DBTITLE 1,Bronze Layer — Raw Data Ingestion
# MAGIC %md
# MAGIC # Bronze Layer — Raw Data Ingestion
# MAGIC
# MAGIC Creates the six bronze Delta tables in `fmcg_catalog.bronze` and loads the raw FMCG CSVs from the `raw_files` volume using `COPY INTO`, then validates row counts, duplicates, nulls, referential integrity, and business rules.

# COMMAND ----------

# DBTITLE 1,Prerequisites intro
# MAGIC %md
# MAGIC **Prerequisites — schema and volume**
# MAGIC
# MAGIC Raw FMCG CSVs live in `/Volumes/fmcg_catalog/bronze/raw_files/` under `customers/`, `dirty_sales/`, `inventory/`, `products/`, `returns/`, `sales/`, `stores/`. Volume paths must be created before uploading files.

# COMMAND ----------

# DBTITLE 1,Create bronze schema and volume
# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS fmcg_catalog.bronze
# MAGIC COMMENT 'Raw source data for FMCG project';
# MAGIC
# MAGIC CREATE VOLUME IF NOT EXISTS fmcg_catalog.bronze.raw_files;

# COMMAND ----------

# DBTITLE 1,List raw files in volume
# MAGIC %sql
# MAGIC LIST '/Volumes/fmcg_catalog/bronze/raw_files/';

# COMMAND ----------

# DBTITLE 1,Ingestion strategy
# MAGIC %md
# MAGIC **Ingestion strategy**
# MAGIC
# MAGIC 1. Create the bronze table with an explicit schema.
# MAGIC 2. Load the CSV using `COPY INTO`.
# MAGIC 3. Verify inserted records.
# MAGIC 4. Check the data.
# MAGIC
# MAGIC We use Delta tables because they provide ACID transactions, schema enforcement, time travel, and support for UPDATE, DELETE and MERGE operations.

# COMMAND ----------

# DBTITLE 1,Create bronze.sales table
# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS fmcg_catalog.bronze.sales
# MAGIC (
# MAGIC     transaction_id STRING,
# MAGIC     transaction_date DATE,
# MAGIC     customer_id STRING,
# MAGIC     product_id STRING,
# MAGIC     store_id STRING,
# MAGIC     quantity INT,
# MAGIC     unit_price DECIMAL(10,2),
# MAGIC     discount_pct DECIMAL(5,2),
# MAGIC     sales_amount DECIMAL(12,2),
# MAGIC     payment_method STRING,
# MAGIC     source_file STRING
# MAGIC )
# MAGIC USING DELTA
# MAGIC COMMENT 'Raw FMCG sales transaction data';

# COMMAND ----------

# DBTITLE 1,Create bronze.customers table
# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS fmcg_catalog.bronze.customers
# MAGIC (
# MAGIC     customer_id STRING,
# MAGIC     customer_name STRING,
# MAGIC     city STRING,
# MAGIC     state STRING,
# MAGIC     segment STRING
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# DBTITLE 1,Create bronze.products table
# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS fmcg_catalog.bronze.products
# MAGIC (
# MAGIC     product_id STRING,
# MAGIC     product_name STRING,
# MAGIC     category STRING,
# MAGIC     brand STRING,
# MAGIC     unit_price DECIMAL(10,2)
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# DBTITLE 1,Create bronze.stores table
# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS fmcg_catalog.bronze.stores
# MAGIC (
# MAGIC     store_id STRING,
# MAGIC     store_name STRING,
# MAGIC     city STRING,
# MAGIC     channel STRING
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# DBTITLE 1,Create bronze.inventory table
# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS fmcg_catalog.bronze.inventory
# MAGIC (
# MAGIC     snapshot_id STRING,
# MAGIC     snapshot_date DATE,
# MAGIC     store_id STRING,
# MAGIC     product_id STRING,
# MAGIC     opening_stock INT,
# MAGIC     received_qty INT,
# MAGIC     sold_qty INT
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# DBTITLE 1,Create bronze.returns table
# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS fmcg_catalog.bronze.returns
# MAGIC (
# MAGIC     return_id STRING,
# MAGIC     transaction_id STRING,
# MAGIC     return_date DATE,
# MAGIC     return_qty INT,
# MAGIC     return_reason STRING
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# DBTITLE 1,Show bronze tables
# MAGIC %sql
# MAGIC SHOW TABLES IN fmcg_catalog.bronze;

# COMMAND ----------

# DBTITLE 1,COPY INTO intro and gotchas
# MAGIC %md
# MAGIC **Load the six CSV files with COPY INTO**
# MAGIC
# MAGIC COPY INTO loads files into an *existing* Delta table and is idempotent — re-running skips
# MAGIC already-ingested files. Below, one statement per table. The clause-order and CAST gotchas
# MAGIC from the sales load are baked into every statement:
# MAGIC
# MAGIC Gotchas learned from the sales load:
# MAGIC - `FILES = (...)` must come before `FORMAT_OPTIONS (...)`, or PARSE_SYNTAX_ERROR.
# MAGIC - Inferred DOUBLE still fails to merge into DECIMAL(p,s) target columns — wrap the source in a SELECT with explicit `CAST(col AS DECIMAL(p,s))` for decimal columns.

# COMMAND ----------

# DBTITLE 1,COPY INTO bronze.sales
# MAGIC %sql
# MAGIC COPY INTO fmcg_catalog.bronze.sales
# MAGIC FROM (
# MAGIC     SELECT
# MAGIC         transaction_id,
# MAGIC         transaction_date,
# MAGIC         customer_id,
# MAGIC         product_id,
# MAGIC         store_id,
# MAGIC         quantity,
# MAGIC         CAST(unit_price AS DECIMAL(10,2)) AS unit_price,
# MAGIC         CAST(discount_pct AS DECIMAL(5,2)) AS discount_pct,
# MAGIC         CAST(sales_amount AS DECIMAL(12,2)) AS sales_amount,
# MAGIC         payment_method,
# MAGIC         source_file
# MAGIC     FROM '/Volumes/fmcg_catalog/bronze/raw_files/sales/'
# MAGIC )
# MAGIC FILEFORMAT = CSV
# MAGIC FILES = ('sales.csv')
# MAGIC FORMAT_OPTIONS (
# MAGIC     'header' = 'true',
# MAGIC     'inferSchema' = 'true'
# MAGIC );

# COMMAND ----------

# DBTITLE 1,COPY INTO bronze.customers
# MAGIC %sql
# MAGIC COPY INTO fmcg_catalog.bronze.customers
# MAGIC FROM '/Volumes/fmcg_catalog/bronze/raw_files/customers/'
# MAGIC FILEFORMAT = CSV
# MAGIC FILES = ('customers.csv')
# MAGIC FORMAT_OPTIONS ('header' = 'true');

# COMMAND ----------

# DBTITLE 1,COPY INTO bronze.products
# MAGIC %sql
# MAGIC COPY INTO fmcg_catalog.bronze.products
# MAGIC FROM (
# MAGIC     SELECT
# MAGIC         product_id,
# MAGIC         product_name,
# MAGIC         category,
# MAGIC         brand,
# MAGIC         CAST(unit_price AS DECIMAL(10,2)) AS unit_price
# MAGIC     FROM '/Volumes/fmcg_catalog/bronze/raw_files/products/'
# MAGIC )
# MAGIC FILEFORMAT = CSV
# MAGIC FILES = ('products.csv')
# MAGIC FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'true');

# COMMAND ----------

# DBTITLE 1,COPY INTO bronze.stores
# MAGIC %sql
# MAGIC COPY INTO fmcg_catalog.bronze.stores
# MAGIC FROM '/Volumes/fmcg_catalog/bronze/raw_files/stores/'
# MAGIC FILEFORMAT = CSV
# MAGIC FILES = ('stores.csv')
# MAGIC FORMAT_OPTIONS ('header' = 'true');

# COMMAND ----------

# DBTITLE 1,COPY INTO bronze.inventory
# MAGIC %sql
# MAGIC COPY INTO fmcg_catalog.bronze.inventory
# MAGIC FROM '/Volumes/fmcg_catalog/bronze/raw_files/inventory/'
# MAGIC FILEFORMAT = CSV
# MAGIC FILES = ('inventory_snapshots.csv')
# MAGIC FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'true');

# COMMAND ----------

# DBTITLE 1,COPY INTO bronze.returns
# MAGIC %sql
# MAGIC COPY INTO fmcg_catalog.bronze.returns
# MAGIC FROM '/Volumes/fmcg_catalog/bronze/raw_files/returns/'
# MAGIC FILEFORMAT = CSV
# MAGIC FILES = ('returns.csv')
# MAGIC FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'true');

# COMMAND ----------

# DBTITLE 1,Verify section
# MAGIC %md
# MAGIC **Verify all bronze tables**
# MAGIC
# MAGIC First verification, one row per table. Expected: sales 2,500 / customers 120 / products 60 /
# MAGIC stores 15 / inventory 300 / returns 100. A count that doesn't match its source file means a
# MAGIC skipped or double load — fix it before anything downstream reads bronze.

# COMMAND ----------

# DBTITLE 1,Row counts per bronze table
# MAGIC %sql
# MAGIC SELECT 'sales' AS table_name, COUNT(*) AS records
# MAGIC FROM fmcg_catalog.bronze.sales
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'customers', COUNT(*)
# MAGIC FROM fmcg_catalog.bronze.customers
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'products', COUNT(*)
# MAGIC FROM fmcg_catalog.bronze.products
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'stores', COUNT(*)
# MAGIC FROM fmcg_catalog.bronze.stores
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'inventory', COUNT(*)
# MAGIC FROM fmcg_catalog.bronze.inventory
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'returns', COUNT(*)
# MAGIC FROM fmcg_catalog.bronze.returns;

# COMMAND ----------

# DBTITLE 1,Duplicates section
# MAGIC %md
# MAGIC **Check duplicate records**
# MAGIC
# MAGIC Trick: `COUNT(*) − COUNT(DISTINCT key)` per table — any positive value means duplicate keys
# MAGIC exist. Zero everywhere means every table has a unique business key, which is the foundation
# MAGIC silver's dedup step and gold's joins rely on.

# COMMAND ----------

# DBTITLE 1,Duplicate check across tables
# MAGIC %sql
# MAGIC SELECT 'sales' AS table_name,
# MAGIC        COUNT(*) - COUNT(DISTINCT transaction_id) AS duplicate_records
# MAGIC FROM fmcg_catalog.bronze.sales
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'customers', COUNT(*) - COUNT(DISTINCT customer_id)
# MAGIC FROM fmcg_catalog.bronze.customers
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'products', COUNT(*) - COUNT(DISTINCT product_id)
# MAGIC FROM fmcg_catalog.bronze.products
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'stores', COUNT(*) - COUNT(DISTINCT store_id)
# MAGIC FROM fmcg_catalog.bronze.stores;

# COMMAND ----------

# DBTITLE 1,Nulls section
# MAGIC %md
# MAGIC **Check NULL values**
# MAGIC
# MAGIC `COUNT_IF(col IS NULL)` counts missing values per required column in one pass. NULLs in
# MAGIC keys or amounts are rows that cannot join or aggregate — silver must repair or exclude them.
# MAGIC All zeros = the load is structurally complete.

# COMMAND ----------

# DBTITLE 1,Null check on sales
# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_records,
# MAGIC     COUNT_IF(transaction_id IS NULL) AS null_transaction_id,
# MAGIC     COUNT_IF(transaction_date IS NULL) AS null_transaction_date,
# MAGIC     COUNT_IF(customer_id IS NULL) AS null_customer_id,
# MAGIC     COUNT_IF(product_id IS NULL) AS null_product_id,
# MAGIC     COUNT_IF(store_id IS NULL) AS null_store_id,
# MAGIC     COUNT_IF(quantity IS NULL) AS null_quantity,
# MAGIC     COUNT_IF(unit_price IS NULL) AS null_unit_price,
# MAGIC     COUNT_IF(sales_amount IS NULL) AS null_sales_amount
# MAGIC FROM fmcg_catalog.bronze.sales;

# COMMAND ----------

# DBTITLE 1,Invalid values section
# MAGIC %md
# MAGIC **Check invalid business values**
# MAGIC
# MAGIC Non-null does not mean valid. This scan looks for values that violate business rules:
# MAGIC non-positive quantity or price, discounts outside 0–1, negative sales. Any row returned is
# MAGIC dirty data silver must filter out; zero rows = clean.

# COMMAND ----------

# DBTITLE 1,Invalid business values check
# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM fmcg_catalog.bronze.sales
# MAGIC WHERE
# MAGIC     quantity <= 0
# MAGIC     OR unit_price <= 0
# MAGIC     OR discount_pct < 0
# MAGIC     OR discount_pct > 1
# MAGIC     OR sales_amount < 0;

# COMMAND ----------

# DBTITLE 1,Referential integrity section
# MAGIC %md
# MAGIC **Check referential integrity**
# MAGIC
# MAGIC A sales transaction may reference a customer, product, or store that does not exist.
# MAGIC
# MAGIC The **anti-join** pattern: LEFT JOIN each dimension, then count the facts whose dimension key
# MAGIC stayed NULL — those are the orphans. Wrapping the three checks in UNION ALL gives one row
# MAGIC per dimension in a single result. Zero orphans everywhere means gold's INNER JOINs will not
# MAGIC silently drop sales.

# COMMAND ----------

# DBTITLE 1,Orphan sales rows check
# MAGIC %sql
# MAGIC SELECT 'customer' AS missing_dimension, COUNT(*) AS orphan_sales_rows
# MAGIC FROM fmcg_catalog.bronze.sales s
# MAGIC LEFT JOIN fmcg_catalog.bronze.customers c
# MAGIC     ON s.customer_id = c.customer_id
# MAGIC WHERE c.customer_id IS NULL
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'product', COUNT(*)
# MAGIC FROM fmcg_catalog.bronze.sales s
# MAGIC LEFT JOIN fmcg_catalog.bronze.products p
# MAGIC     ON s.product_id = p.product_id
# MAGIC WHERE p.product_id IS NULL
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'store', COUNT(*)
# MAGIC FROM fmcg_catalog.bronze.sales s
# MAGIC LEFT JOIN fmcg_catalog.bronze.stores st
# MAGIC     ON s.store_id = st.store_id
# MAGIC WHERE st.store_id IS NULL;

# COMMAND ----------

# DBTITLE 1,Sales calculation section
# MAGIC %md
# MAGIC **Validate sales calculations**
# MAGIC
# MAGIC Business rule: Sales = Quantity × UnitPrice × (1 − Discount)
# MAGIC
# MAGIC The query recomputes every row's amount and returns only rows where the stored value differs
# MAGIC by more than 0.02 (a tolerance that absorbs cent-rounding). Rows returned = the source
# MAGIC system computed differently — decide whether to trust the stored value or recompute before
# MAGIC silver aggregates revenue.

# COMMAND ----------

# DBTITLE 1,Sales amount mismatch check
# MAGIC %sql
# MAGIC SELECT
# MAGIC     transaction_id,
# MAGIC     quantity,
# MAGIC     unit_price,
# MAGIC     discount_pct,
# MAGIC     sales_amount,
# MAGIC     ROUND(
# MAGIC         quantity * unit_price * (1 - discount_pct),
# MAGIC         2
# MAGIC     ) AS calculated_amount
# MAGIC FROM fmcg_catalog.bronze.sales
# MAGIC WHERE ABS(
# MAGIC     sales_amount -
# MAGIC     ROUND(quantity * unit_price * (1 - discount_pct), 2)
# MAGIC ) > 0.02;

# COMMAND ----------

# DBTITLE 1,Validation report section
# MAGIC %md
# MAGIC **Consolidated validation report**
# MAGIC
# MAGIC Two summary queries close the notebook: the first reports total / null-key / distinct-key
# MAGIC counts per table (`unique_records = total_records` means clean keys); the second counts
# MAGIC NULLs per column across all six tables using CASE WHEN. In a production pipeline these
# MAGIC become scheduled checks — the bronze layer's health dashboard.

# COMMAND ----------

# DBTITLE 1,Consolidated validation report
# MAGIC %sql
# MAGIC SELECT
# MAGIC     'Sales' AS table_name,
# MAGIC     COUNT(*) AS total_records,
# MAGIC     COUNT_IF(transaction_id IS NULL) AS null_records,
# MAGIC     COUNT(DISTINCT transaction_id) AS unique_records
# MAGIC FROM fmcg_catalog.bronze.sales
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Customers',
# MAGIC     COUNT(*),
# MAGIC     COUNT_IF(customer_id IS NULL),
# MAGIC     COUNT(DISTINCT customer_id)
# MAGIC FROM fmcg_catalog.bronze.customers
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Products',
# MAGIC     COUNT(*),
# MAGIC     COUNT_IF(product_id IS NULL),
# MAGIC     COUNT(DISTINCT product_id)
# MAGIC FROM fmcg_catalog.bronze.products
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Stores',
# MAGIC     COUNT(*),
# MAGIC     COUNT_IF(store_id IS NULL),
# MAGIC     COUNT(DISTINCT store_id)
# MAGIC FROM fmcg_catalog.bronze.stores;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'sales' AS table_name,
# MAGIC        SUM(CASE WHEN transaction_date IS NULL THEN 1 ELSE 0 END) AS null_dates,
# MAGIC        SUM(CASE WHEN customer_id IS NULL THEN 1 ELSE 0 END) AS null_customer_ids,
# MAGIC        SUM(CASE WHEN product_id IS NULL THEN 1 ELSE 0 END) AS null_product_ids,
# MAGIC        SUM(CASE WHEN store_id IS NULL THEN 1 ELSE 0 END) AS null_store_ids,
# MAGIC        SUM(CASE WHEN quantity IS NULL THEN 1 ELSE 0 END) AS null_quantities,
# MAGIC        SUM(CASE WHEN unit_price IS NULL THEN 1 ELSE 0 END) AS null_prices
# MAGIC FROM fmcg_catalog.bronze.sales
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'customers',
# MAGIC        SUM(CASE WHEN customer_name IS NULL THEN 1 ELSE 0 END),
# MAGIC        SUM(CASE WHEN city IS NULL THEN 1 ELSE 0 END),
# MAGIC        SUM(CASE WHEN state IS NULL THEN 1 ELSE 0 END),
# MAGIC        SUM(CASE WHEN segment IS NULL THEN 1 ELSE 0 END),
# MAGIC        0, 0
# MAGIC FROM fmcg_catalog.bronze.customers
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'products',
# MAGIC        SUM(CASE WHEN product_name IS NULL THEN 1 ELSE 0 END),
# MAGIC        SUM(CASE WHEN category IS NULL THEN 1 ELSE 0 END),
# MAGIC        SUM(CASE WHEN brand IS NULL THEN 1 ELSE 0 END),
# MAGIC        SUM(CASE WHEN unit_price IS NULL THEN 1 ELSE 0 END),
# MAGIC        0, 0
# MAGIC FROM fmcg_catalog.bronze.products
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'stores',
# MAGIC        SUM(CASE WHEN store_name IS NULL THEN 1 ELSE 0 END),
# MAGIC        SUM(CASE WHEN city IS NULL THEN 1 ELSE 0 END),
# MAGIC        0,
# MAGIC        SUM(CASE WHEN channel IS NULL THEN 1 ELSE 0 END),
# MAGIC        0, 0
# MAGIC FROM fmcg_catalog.bronze.stores
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'inventory',
# MAGIC        SUM(CASE WHEN snapshot_date IS NULL THEN 1 ELSE 0 END),
# MAGIC        SUM(CASE WHEN product_id IS NULL THEN 1 ELSE 0 END),
# MAGIC        SUM(CASE WHEN store_id IS NULL THEN 1 ELSE 0 END),
# MAGIC        SUM(CASE WHEN opening_stock IS NULL THEN 1 ELSE 0 END),
# MAGIC        SUM(CASE WHEN received_qty IS NULL THEN 1 ELSE 0 END),
# MAGIC        SUM(CASE WHEN sold_qty IS NULL THEN 1 ELSE 0 END)
# MAGIC FROM fmcg_catalog.bronze.inventory
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'returns',
# MAGIC        SUM(CASE WHEN transaction_id IS NULL THEN 1 ELSE 0 END),
# MAGIC        SUM(CASE WHEN return_date IS NULL THEN 1 ELSE 0 END),
# MAGIC        SUM(CASE WHEN return_reason IS NULL THEN 1 ELSE 0 END),
# MAGIC        SUM(CASE WHEN return_qty IS NULL THEN 1 ELSE 0 END),
# MAGIC        0, 0
# MAGIC FROM fmcg_catalog.bronze.returns;