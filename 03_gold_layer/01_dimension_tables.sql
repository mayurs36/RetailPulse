-- Databricks notebook source
-- DBTITLE 1,Star schema and dimensions concept
-- MAGIC %md
-- MAGIC # Gold Layer — Dimension Tables (Star Schema)
-- MAGIC
-- MAGIC **Concept — the star schema.** Gold models data the way analysts think: a central **fact table**
-- MAGIC (sales transactions) surrounded by **dimension tables** (who, what, where, when) joined by keys.
-- MAGIC Drawn on paper it looks like a star ⭐ — hence the name.
-- MAGIC
-- MAGIC ## Facts vs dimensions
-- MAGIC
-- MAGIC | | Dimension (dim_*) | Fact (fact_*) |
-- MAGIC |---|---|---|
-- MAGIC | Describes | **Who / what / where** — context | **Events / measurements** — what happened |
-- MAGIC | Rows | One per entity (customer, product, store) | One per event (transaction, return) |
-- MAGIC | Columns | Descriptive attributes (name, city, category) | Numeric measures (quantity, amount) + keys |
-- MAGIC | Volume | Small (dozens–thousands) | Large (millions) |
-- MAGIC | Changes | Slowly (see 08_scd) | Append-only |
-- MAGIC
-- MAGIC ## What this notebook does
-- MAGIC
-- MAGIC Builds `dim_customer`, `dim_product`, `dim_store` (and `dim_date` if present) from silver tables —
-- MAGIC keeping only the columns analysts will slice and filter by.
-- MAGIC
-- MAGIC > 💡 **What you'll learn:** how to translate cleaned silver tables into a modeling standard
-- MAGIC > every BI tool (Power BI, Tableau, SQL) is optimized to query.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 1 — Create dim_customer**
-- MAGIC
-- MAGIC Gold's first table is a straight projection of silver.customers: business key +
-- MAGIC descriptive attributes, no cleaning logic — that already happened in silver. Gold shapes
-- MAGIC the data for *analysis*, it doesn't repair it. Expected: 120 rows.

-- COMMAND ----------

CREATE OR REPLACE TABLE fmcg_catalog.gold.dim_customer
USING DELTA
AS

SELECT
    customer_id,
    customer_name,
    city,
    state,
    segment

FROM fmcg_catalog.silver.customers;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 2 — Create dim_product**
-- MAGIC
-- MAGIC Same projection pattern from silver.products — key, name, category, brand, price.
-- MAGIC Expected: 60 rows.

-- COMMAND ----------

CREATE OR REPLACE TABLE fmcg_catalog.gold.dim_product
USING DELTA
AS

SELECT
    product_id,
    product_name,
    category,
    brand,
    unit_price

FROM fmcg_catalog.silver.products;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 3 — Create dim_store**
-- MAGIC
-- MAGIC The third and final dimension, from silver.stores. Once these three exist, gold has its
-- MAGIC star schema's points; the next notebooks build the fact tables that reference them.
-- MAGIC Expected: 15 rows.

-- COMMAND ----------

CREATE OR REPLACE TABLE fmcg_catalog.gold.dim_store
USING DELTA
AS

SELECT
    store_id,
    store_name,
    city,
    channel

FROM fmcg_catalog.silver.stores;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 4 — Validate the dimensions**
-- MAGIC
-- MAGIC `SHOW TABLES` confirms all three dim_ tables exist in gold; the row-count reconciliation
-- MAGIC against silver (120 / 60 / 15, matching exactly) proves the projections lost nothing.
-- MAGIC Dimensions are now stable, unique-keyed, and ready to be joined by facts.

-- COMMAND ----------

SHOW TABLES IN fmcg_catalog.gold;

-- COMMAND ----------

SELECT 'Silver Customers' AS table_name, COUNT(*) AS records
FROM fmcg_catalog.silver.customers

UNION ALL

SELECT 'Gold Customers', COUNT(*)
FROM fmcg_catalog.gold.dim_customer

UNION ALL

SELECT 'Silver Products', COUNT(*)
FROM fmcg_catalog.silver.products

UNION ALL

SELECT 'Gold Products', COUNT(*)
FROM fmcg_catalog.gold.dim_product

UNION ALL

SELECT 'Silver Stores', COUNT(*)
FROM fmcg_catalog.silver.stores

UNION ALL

SELECT 'Gold Stores', COUNT(*)
FROM fmcg_catalog.gold.dim_store;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Understand an important concept: Dimension table types**
-- MAGIC In real projects, dimensions can change over time.
-- MAGIC
-- MAGIC For example, a customer changes their city.
-- MAGIC Customer	Previous city	New city
-- MAGIC C001	Pune	Mumbai
-- MAGIC There are different ways to handle these changes.
-- MAGIC Type	Behaviour
-- MAGIC SCD Type 0	Never change existing value
-- MAGIC SCD Type 1	Overwrite previous value
-- MAGIC SCD Type 2	Maintain historical records
-- MAGIC SCD Type 3	Maintain limited previous values
-- MAGIC We'll implement SCD Type 1 and Type 2 later using Databricks SQL.