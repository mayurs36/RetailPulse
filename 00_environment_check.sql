-- Databricks notebook source
-- DBTITLE 1,Project overview — read me first
-- MAGIC %md
-- MAGIC # 🏗️ Databricks 15-Day FMCG Learning Project — Start Here
-- MAGIC
-- MAGIC This project builds a complete **FMCG (Fast-Moving Consumer Goods) retail data platform** on Databricks, step by step — from raw CSV files to business-ready analytics — using the **medallion architecture**.
-- MAGIC
-- MAGIC ## The big picture: how data flows
-- MAGIC
-- MAGIC ```
-- MAGIC Raw CSVs (UC volume)  →  BRONZE (raw, as-is)  →  SILVER (cleaned)  →  GOLD (star schema)  →  BI / Dashboards
-- MAGIC ```
-- MAGIC
-- MAGIC - **Bronze** — ingest data exactly as received, no changes. Cheap to reprocess.
-- MAGIC - **Silver** — clean, deduplicate, standardize. Data you can trust.
-- MAGIC - **Gold** — business-ready star schema (facts + dimensions) for reporting and ML.
-- MAGIC
-- MAGIC ## Project map — follow the folders in order
-- MAGIC
-- MAGIC | Folder | What you learn |
-- MAGIC |---|---|
-- MAGIC | 00_environment_check | Catalogs, schemas, volumes — workspace foundations |
-- MAGIC | 01_bronze_layer | Ingest raw CSVs with COPY INTO; validate loads |
-- MAGIC | 02_silver_layer. | Data cleaning: TRIM, dedup, null handling, quality audit |
-- MAGIC | 03_gold_layer | Star schema: dimension & fact tables, KPI reports |
-- MAGIC | 04_power_bi | Serve gold data to Power BI via views |
-- MAGIC | 05_delta_lake | Delta internals: ACID, time travel, schema evolution |
-- MAGIC | 06_incremental_processing | Load only new/changed rows with MERGE |
-- MAGIC | 07_cdc | Change Data Capture fundamentals |
-- MAGIC | 08_scd | Slowly Changing Dimensions (Type 1 & Type 2) |
-- MAGIC | 09_auto_loader | Incremental file ingestion, schema evolution, quarantine |
-- MAGIC | 10_databricks_workflows | Orchestrate notebooks as scheduled Jobs |
-- MAGIC | 11_spark_performance | EXPLAIN plans and partition management |
-- MAGIC
-- MAGIC ## What this notebook does
-- MAGIC
-- MAGIC Verifies your workspace environment and creates the project foundation:
-- MAGIC the `fmcg_catalog` catalog and the three medallion schemas (`bronze`, `silver`, `gold`),
-- MAGIC plus the `raw_files` volume that holds the source CSVs.
-- MAGIC
-- MAGIC ## Key concepts
-- MAGIC
-- MAGIC - **Catalog** — the top-level data container in Unity Catalog; organizes data and governs access.
-- MAGIC - **Schema** — a grouping of tables/views inside a catalog (like a database).
-- MAGIC - **Volume** — Unity Catalog-managed storage for raw files (CSV/JSON) that SQL can read directly.
-- MAGIC
-- MAGIC > 💡 Run the cells top to bottom; each one either checks the environment or builds a piece of the foundation later notebooks depend on.

-- COMMAND ----------

SELECT
    current_catalog() AS catalog_name,
    current_schema() AS schema_name,
    current_timestamp() AS execution_time;

-- COMMAND ----------

CREATE CATALOG IF NOT EXISTS fmcg_catalog;

-- COMMAND ----------

SHOW CATALOGS;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Create the medallion schemas
-- MAGIC
-- MAGIC Each layer gets its own schema under `fmcg_catalog` — one place per stage of refinement.
-- MAGIC `IF NOT EXISTS` makes the statements safe to re-run, and each schema's `COMMENT` documents
-- MAGIC its purpose so anyone browsing the catalog immediately knows what belongs where:
-- MAGIC **bronze** = raw as-received, **silver** = cleaned & standardized, **gold** = business-ready analytics.

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS fmcg_catalog.bronze
COMMENT 'Raw source data for FMCG project';

CREATE SCHEMA IF NOT EXISTS fmcg_catalog.silver
COMMENT 'Cleaned and standardized FMCG data';

CREATE SCHEMA IF NOT EXISTS fmcg_catalog.gold
COMMENT 'Business-ready FMCG analytical data';

-- COMMAND ----------

SHOW SCHEMAS IN fmcg_catalog;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Create the bronze sales table — explicit schema first**
-- MAGIC
-- MAGIC We create the table *before* loading any file, declaring every column's type ourselves:
-- MAGIC - **IDs as STRING** — identifiers are labels, not numbers; strings avoid arithmetic and precision accidents.
-- MAGIC - **DECIMAL(p,s) for money** — exact decimal math; never FLOAT/DOUBLE for currency.
-- MAGIC - **`USING DELTA`** — Delta provides ACID transactions, schema enforcement, time travel and UPDATE/DELETE/MERGE, which this whole project relies on.
-- MAGIC
-- MAGIC Declaring the schema up front is what makes enforcement possible: a file that doesn't fit the
-- MAGIC schema fails loudly at load time — not silently in a dashboard three weeks later.

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS
fmcg_catalog.bronze.sales
(
    transaction_id STRING,
    transaction_date DATE,
    customer_id STRING,
    product_id STRING,
    store_id STRING,
    quantity INT,
    unit_price DECIMAL(10,2),
    discount_pct DECIMAL(5,2),
    sales_amount DECIMAL(12,2),
    payment_method STRING,
    source_file STRING
)
USING DELTA
COMMENT 'Raw FMCG sales transaction data';

-- COMMAND ----------

SHOW TABLES IN fmcg_catalog.bronze;

-- COMMAND ----------

DESCRIBE TABLE
fmcg_catalog.bronze.sales;

-- COMMAND ----------

SELECT *
FROM fmcg_catalog.bronze.sales;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Create Unity Catalog Volumes:**
-- MAGIC We use Unity Catalog Volumes in Databricks to store and manage non-tabular files such as CSV, JSON, Excel, PDF and images. They provide centralized governance, secure file access, permission management and integration with Databricks notebooks and workflows. We typically use Volumes to store raw files before processing them into Delta tables

-- COMMAND ----------

CREATE VOLUME IF NOT EXISTS
fmcg_catalog.bronze.raw_files;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Upload your FMCG datasets**
-- MAGIC
-- MAGIC Use the Databricks workspace:
-- MAGIC 1. Open Catalog.
-- MAGIC 2. Find fmcg_catalog.
-- MAGIC 3. Expand bronze.
-- MAGIC 4. Open raw_files.
-- MAGIC 5. Upload your extracted FMCG CSV files.
-- MAGIC
-- MAGIC The `LIST` command in the next cell is the verification step — it confirms the files actually
-- MAGIC landed where the later COPY INTO statements will look for them.

-- COMMAND ----------

LIST '/Volumes/fmcg_catalog/bronze/raw_files/';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **COPY INTO — load a CSV into an existing Delta table**
-- MAGIC
-- MAGIC `COPY INTO` is the batch file-to-table loading command. What each piece below does:
-- MAGIC
-- MAGIC - The source path is wrapped in a `SELECT` with explicit `CAST`s — CSVs arrive as text, and
-- MAGIC casting *here* guarantees values fit the table's DECIMAL columns (loading raw text into a
-- MAGIC typed DECIMAL column can fail Delta's schema merge).
-- MAGIC - `FILEFORMAT = CSV` + `'header' = 'true'` — the file's first row holds column names.
-- MAGIC - `FILES = (...)` — limits the load to named files instead of everything in the folder.
-- MAGIC - COPY INTO is **idempotent**: re-running it skips already-loaded files, so a failed run can
-- MAGIC simply be retried without duplicating data.

-- COMMAND ----------

COPY INTO fmcg_catalog.bronze.sales
FROM (
    SELECT
        transaction_id,
        transaction_date,
        customer_id,
        product_id,
        store_id,
        quantity,
        CAST(unit_price AS DECIMAL(10,2)) AS unit_price,
        CAST(discount_pct AS DECIMAL(5,2)) AS discount_pct,
        CAST(sales_amount AS DECIMAL(12,2)) AS sales_amount,
        payment_method,
        source_file
    FROM '/Volumes/fmcg_catalog/bronze/raw_files/sales/'
)
FILEFORMAT = CSV
FILES = ('sales.csv')
FORMAT_OPTIONS (
    'header' = 'true',
    'inferSchema' = 'true'
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Validate the bronze sales load
-- MAGIC
-- MAGIC "The load ran" is not the same as "the data is correct." These checks are the acceptance
-- MAGIC test:
-- MAGIC
-- MAGIC 1. **Row count** — did all records from the CSV land?
-- MAGIC 2. **Sample rows** — do values *look* right (dates parsed, decimals aligned, fields populated)?
-- MAGIC 3. **Duplicates** — does any `transaction_id` appear more than once?
-- MAGIC 4. **NULL scan** — are required columns populated in every row?

-- COMMAND ----------

SELECT COUNT(*) AS total_records
FROM fmcg_catalog.bronze.sales;

-- COMMAND ----------

SELECT *
FROM fmcg_catalog.bronze.sales
LIMIT 10;

-- COMMAND ----------

SELECT
    transaction_id,
    COUNT(*) AS duplicate_count
FROM fmcg_catalog.bronze.sales
GROUP BY transaction_id
HAVING COUNT(*) > 1;

-- COMMAND ----------

SELECT
    COUNT(*) AS total_records,
    COUNT_IF(transaction_id IS NULL) AS null_transaction_id,
    COUNT_IF(customer_id IS NULL) AS null_customer_id,
    COUNT_IF(product_id IS NULL) AS null_product_id,
    COUNT_IF(quantity IS NULL) AS null_quantity,
    COUNT_IF(sales_amount IS NULL) AS null_sales_amount
FROM fmcg_catalog.bronze.sales;

-- COMMAND ----------

SELECT
    COUNT(*) AS total_transactions,
    SUM(quantity) AS total_quantity,
    ROUND(SUM(sales_amount), 2) AS total_revenue,
    ROUND(AVG(sales_amount), 2) AS average_transaction_value
FROM fmcg_catalog.bronze.sales;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Understand our ingestion strategy**
-- MAGIC
-- MAGIC We'll follow this sequence for every table:
-- MAGIC 1. Create the Bronze table.
-- MAGIC 2. Define its schema explicitly.
-- MAGIC 3. Load the CSV using COPY INTO.
-- MAGIC 4. Verify inserted records.
-- MAGIC 5. Check the data.
-- MAGIC
-- MAGIC **Why schema before load?** Declaring the schema up front lets Delta's schema enforcement
-- MAGIC protect the load — a mismatched file fails immediately instead of corrupting the table.
-- MAGIC The next cells repeat this exact loop for the remaining five tables (customers, products,
-- MAGIC stores, inventory, returns); watch how each CREATE TABLE mirrors its CSV's columns.

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS
fmcg_catalog.bronze.customers
(
    customer_id STRING,
    customer_name STRING,
    city STRING,
    state STRING,
    segment STRING
)
USING DELTA;

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS
fmcg_catalog.bronze.products
(
    product_id STRING,
    product_name STRING,
    category STRING,
    brand STRING,
    unit_price DECIMAL(10,2)
)
USING DELTA;

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS
fmcg_catalog.bronze.stores
(
    store_id STRING,
    store_name STRING,
    city STRING,
    channel STRING
)
USING DELTA;

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS
fmcg_catalog.bronze.inventory
(
    snapshot_id STRING,
    snapshot_date DATE,
    store_id STRING,
    product_id STRING,
    opening_stock INT,
    received_qty INT,
    sold_qty INT
)
USING DELTA;

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS
fmcg_catalog.bronze.returns
(
    return_id STRING,
    transaction_id STRING,
    return_date DATE,
    return_qty INT,
    return_reason STRING
)
USING DELTA;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Load the remaining five tables with COPY INTO**
-- MAGIC
-- MAGIC Same pattern as sales, one table at a time. Differences worth noticing:
-- MAGIC
-- MAGIC - `customers` and `stores` load straight from the path — all their columns are strings, so
-- MAGIC no casting is needed.
-- MAGIC - `products`, `inventory` and `returns` carry numbers/dates, so they use `inferSchema = 'true'`
-- MAGIC (or explicit casts) to get typed values.
-- MAGIC - Each result reports `num_affected_rows` / `num_inserted_rows` — your first verification,
-- MAGIC before running any SELECT.

-- COMMAND ----------

COPY INTO fmcg_catalog.bronze.customers
FROM '/Volumes/fmcg_catalog/bronze/raw_files/customers/'
FILEFORMAT = CSV
FILES = ('customers.csv')
FORMAT_OPTIONS ('header' = 'true');

-- COMMAND ----------

COPY INTO fmcg_catalog.bronze.products
FROM (
    SELECT
        product_id,
        product_name,
        category,
        brand,
        CAST(unit_price AS DECIMAL(10,2)) AS unit_price
    FROM '/Volumes/fmcg_catalog/bronze/raw_files/products/'
)
FILEFORMAT = CSV
FILES = ('products.csv')
FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'true');

-- COMMAND ----------

COPY INTO fmcg_catalog.bronze.stores
FROM '/Volumes/fmcg_catalog/bronze/raw_files/stores/'
FILEFORMAT = CSV
FILES = ('stores.csv')
FORMAT_OPTIONS ('header' = 'true');

-- COMMAND ----------

COPY INTO fmcg_catalog.bronze.inventory
FROM '/Volumes/fmcg_catalog/bronze/raw_files/inventory/'
FILEFORMAT = CSV
FILES = ('inventory_snapshots.csv')
FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'true');

-- COMMAND ----------

COPY INTO fmcg_catalog.bronze.returns
FROM '/Volumes/fmcg_catalog/bronze/raw_files/returns/'
FILEFORMAT = CSV
FILES = ('returns.csv')
FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'true');

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Verify all bronze tables**
-- MAGIC
-- MAGIC One `UNION ALL` query, one row per table — much easier to eyeball than six separate queries.
-- MAGIC Expected counts: sales 2,500 / customers 120 / products 60 / stores 15 / inventory 300 /
-- MAGIC returns 100. Any mismatch means a file was skipped (or double-loaded) and must be fixed
-- MAGIC before moving to silver.

-- COMMAND ----------

SELECT 'sales' AS table_name, COUNT(*) AS records
FROM fmcg_catalog.bronze.sales

UNION ALL

SELECT 'customers', COUNT(*)
FROM fmcg_catalog.bronze.customers

UNION ALL

SELECT 'products', COUNT(*)
FROM fmcg_catalog.bronze.products

UNION ALL

SELECT 'stores', COUNT(*)
FROM fmcg_catalog.bronze.stores

UNION ALL

SELECT 'inventory', COUNT(*)
FROM fmcg_catalog.bronze.inventory

UNION ALL

SELECT 'returns', COUNT(*)
FROM fmcg_catalog.bronze.returns;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Check for duplicate records**
-- MAGIC
-- MAGIC Pattern: `GROUP BY <key> HAVING COUNT(*) > 1` surfaces any key appearing more than once.
-- MAGIC Every table has one business key (`transaction_id`, `customer_id`, `product_id`, `store_id`)
-- MAGIC that must be unique. Duplicates double-count revenue in every downstream report — silver's
-- MAGIC `DISTINCT` will remove them, but measuring them here first tells you the size of the problem.

-- COMMAND ----------

SELECT
    transaction_id,
    COUNT(*) AS duplicate_count
FROM fmcg_catalog.bronze.sales
GROUP BY transaction_id
HAVING COUNT(*) > 1;

-- COMMAND ----------

SELECT customer_id, COUNT(*)
FROM fmcg_catalog.bronze.customers
GROUP BY customer_id
HAVING COUNT(*) > 1;

-- COMMAND ----------

SELECT product_id, COUNT(*)
FROM fmcg_catalog.bronze.products
GROUP BY product_id
HAVING COUNT(*) > 1;

-- COMMAND ----------

SELECT store_id, COUNT(*)
FROM fmcg_catalog.bronze.stores
GROUP BY store_id
HAVING COUNT(*) > 1;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Check NULL values**
-- MAGIC
-- MAGIC `COUNT_IF(column IS NULL)` counts violations per column in a single pass. NULLs in required
-- MAGIC columns (IDs, dates, amounts) are rows that cannot join, filter or aggregate — silver must
-- MAGIC repair or exclude them. All zeros = the files are structurally complete.

-- COMMAND ----------

SELECT
    COUNT(*) AS total_records,

    COUNT_IF(transaction_id IS NULL) AS null_transaction_id,

    COUNT_IF(transaction_date IS NULL) AS null_transaction_date,

    COUNT_IF(customer_id IS NULL) AS null_customer_id,

    COUNT_IF(product_id IS NULL) AS null_product_id,

    COUNT_IF(store_id IS NULL) AS null_store_id,

    COUNT_IF(quantity IS NULL) AS null_quantity,

    COUNT_IF(unit_price IS NULL) AS null_unit_price,

    COUNT_IF(sales_amount IS NULL) AS null_sales_amount

FROM fmcg_catalog.bronze.sales;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Check for invalid business values**
-- MAGIC
-- MAGIC A value can be non-null and still wrong. This check tests ranges: `quantity <= 0`,
-- MAGIC `unit_price <= 0`, `discount_pct` outside 0–1, negative amounts. Rows returned here are the
-- MAGIC dirty data — candidates for exclusion or repair in silver. Zero rows returned = clean.

-- COMMAND ----------

SELECT *
FROM fmcg_catalog.bronze.sales
WHERE
    quantity <= 0
    OR unit_price <= 0
    OR discount_pct < 0
    OR discount_pct > 1
    OR sales_amount < 0;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Check referential integrity**
-- MAGIC
-- MAGIC A sales transaction referencing a customer who doesn't exist is an **orphan** — it will
-- MAGIC silently vanish from gold's INNER JOINs and quietly change totals. The pattern used below
-- MAGIC is the **anti-join**: LEFT JOIN the dimension, then keep only rows where the dimension's key
-- MAGIC is NULL — those are the facts that matched nothing. Zero rows = every foreign key resolves.

-- COMMAND ----------

SELECT s.*
FROM fmcg_catalog.bronze.sales s
LEFT JOIN fmcg_catalog.bronze.customers c
    ON s.customer_id = c.customer_id
WHERE c.customer_id IS NULL;

-- COMMAND ----------

SELECT s.*
FROM fmcg_catalog.bronze.sales s
LEFT JOIN fmcg_catalog.bronze.products p
    ON s.product_id = p.product_id
WHERE p.product_id IS NULL;

-- COMMAND ----------

SELECT s.*
FROM fmcg_catalog.bronze.sales s
LEFT JOIN fmcg_catalog.bronze.stores st
    ON s.store_id = st.store_id
WHERE st.store_id IS NULL;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Validate sales calculations — re-derive and compare**
-- MAGIC
-- MAGIC The query below recomputes each row's `sales_amount` from its inputs and returns only rows
-- MAGIC where the stored value differs by more than 0.02 — a tolerance that absorbs rounding to
-- MAGIC cents. Any row returned means the source system computed the amount differently; silver
-- MAGIC must then decide whether to trust the stored value or recompute.
-- MAGIC
-- MAGIC \[
-- MAGIC Sales = Quantity \times UnitPrice \times (1-Discount)
-- MAGIC \]

-- COMMAND ----------

SELECT
    transaction_id,
    quantity,
    unit_price,
    discount_pct,
    sales_amount,

    ROUND(
        quantity * unit_price * (1 - discount_pct),
        2
    ) AS calculated_amount

FROM fmcg_catalog.bronze.sales

WHERE ABS(
    sales_amount -
    ROUND(quantity * unit_price * (1 - discount_pct), 2)
) > 0.02;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Consolidated validation report**
-- MAGIC
-- MAGIC One final query summarizing every table: total rows, rows with NULL keys, and distinct keys.
-- MAGIC If `unique_records = total_records` for every table, the keys are clean. In production this
-- MAGIC style of query becomes a scheduled check or an alert — the difference between hoping the
-- MAGIC data is right and knowing it is.

-- COMMAND ----------

SELECT
    'Sales' AS table_name,
    COUNT(*) AS total_records,
    COUNT_IF(transaction_id IS NULL) AS null_records,
    COUNT(DISTINCT transaction_id) AS unique_records
FROM fmcg_catalog.bronze.sales

UNION ALL

SELECT
    'Customers',
    COUNT(*),
    COUNT_IF(customer_id IS NULL),
    COUNT(DISTINCT customer_id)
FROM fmcg_catalog.bronze.customers

UNION ALL

SELECT
    'Products',
    COUNT(*),
    COUNT_IF(product_id IS NULL),
    COUNT(DISTINCT product_id)
FROM fmcg_catalog.bronze.products

UNION ALL

SELECT
    'Stores',
    COUNT(*),
    COUNT_IF(store_id IS NULL),
    COUNT(DISTINCT store_id)
FROM fmcg_catalog.bronze.stores;