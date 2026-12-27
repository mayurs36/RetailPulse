-- Databricks notebook source
-- DBTITLE 1,Customer cleaning concept
-- MAGIC %md
-- MAGIC # Silver Cleaning — Customers
-- MAGIC
-- MAGIC **Concept.** Customer data is the messiest table in most retail warehouses: inconsistent casing,
-- MAGIC extra whitespace, invalid emails/phones, duplicate customers, and mixed date formats.
-- MAGIC
-- MAGIC ## The cleaning recipe applied here
-- MAGIC
-- MAGIC 1. **Profile first** — inspect the bronze table and look for: NULLs, blanks, distinct-value anomalies
-- MAGIC    (e.g. city stored as `'pune'`, `'Pune '`, `'PUNE'`).
-- MAGIC 2. **Standardize** — `TRIM()` whitespace, `LOWER()` or `INITCAP()` casing, normalize formats.
-- MAGIC 3. **Deduplicate** — pick one surviving row per business key (e.g. `customer_id`).
-- MAGIC 4. **Create + verify** — build `fmcg_catalog.silver.customers` and check row counts against bronze.
-- MAGIC
-- MAGIC > 💡 **What you'll learn:** how to profile a real (dirty) table, decide what "clean" means for it,
-- MAGIC > and write the SQL that enforces that definition.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 1 — Inspect the bronze customers table**
-- MAGIC
-- MAGIC Always profile before cleaning. The sample rows reveal the standardization problems to fix:
-- MAGIC mixed casing in `city` / `state` / `segment`, possible whitespace around IDs, and potential
-- MAGIC duplicates. `DESCRIBE TABLE` confirms the column list that will map one-to-one into silver.

-- COMMAND ----------

SELECT *
FROM fmcg_catalog.bronze.customers
LIMIT 20;

-- COMMAND ----------

DESCRIBE TABLE fmcg_catalog.bronze.customers;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 2 — Identify duplicate records**
-- MAGIC
-- MAGIC `GROUP BY customer_id HAVING COUNT(*) > 1` finds duplicated customer keys. Duplicates in a
-- MAGIC dimension are poison: gold's joins would multiply every one of that customer's sales rows.
-- MAGIC Zero rows here = keys are unique — but the next cell uses `row_number()` dedup anyway,
-- MAGIC which also handles duplicates that carry *different* attribute values.

-- COMMAND ----------

SELECT
    customer_id,
    COUNT(*) AS duplicate_count
FROM fmcg_catalog.bronze.customers
GROUP BY customer_id
HAVING COUNT(*) > 1;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 3 — Create silver.customers**
-- MAGIC
-- MAGIC This CTAS does three jobs in one statement:
-- MAGIC
-- MAGIC - **Standardize casing** — `TRIM` all keys; `INITCAP(city)` ("mumbai" → "Mumbai"),
-- MAGIC   `UPPER(state)` for consistent state codes, `LOWER(segment)` for consistent segment values.
-- MAGIC   The same value must be spelled the same everywhere, or category reports silently split.
-- MAGIC - **Deduplicate with `row_number()`** — rank rows per `customer_id` and keep only
-- MAGIC   `rn = 1`. Unlike `DISTINCT`, this works even when duplicate keys carry different values.
-- MAGIC - **Filter** — drop null/empty keys inside the CTE's WHERE clause.
-- MAGIC
-- MAGIC The CTE (`WITH ranked_customers`) keeps the logic readable: first clean and rank,
-- MAGIC then select the survivors.

-- COMMAND ----------

Create or replace table fmcg_catalog.silver.customers
using delta as

with ranked_customers as
(
    select
    trim(customer_id) as customer_id,
    trim(customer_name) as customer_name,
    initcap(trim(city)) as city,
    Upper(trim(state)) as state,
    lower(trim(segment)) as segment,

    row_number() over (partition by trim(customer_id) order by customer_id) as rn
    from fmcg_catalog.bronze.customers

    where customer_id is not null and trim(customer_id) <> ''
)

select
    customer_id,
    customer_name,
    city,
    state,
    segment
from ranked_customers
where rn = 1;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 4 — Validate silver.customers**
-- MAGIC
-- MAGIC One-row health check: total = distinct (keys unique), no null IDs, no missing names.
-- MAGIC 120 / 120 / 0 / 0 means the dimension is clean and complete — ready to become gold's
-- MAGIC `dim_customer`.

-- COMMAND ----------

SELECT
    COUNT(*) AS total_customers,
    COUNT(DISTINCT customer_id) AS unique_customers,
    COUNT_IF(customer_id IS NULL) AS null_customer_ids,
    COUNT_IF(customer_name IS NULL OR customer_name = '') AS missing_names
FROM fmcg_catalog.silver.customers;

-- COMMAND ----------

SELECT
    customer_id,
    COUNT(*) AS records
FROM fmcg_catalog.silver.customers
GROUP BY customer_id
HAVING COUNT(*) > 1;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 5 — Compare bronze vs silver**
-- MAGIC
-- MAGIC 120 in, 120 out: the cleaning standardized values and deduplicated *without* losing any
-- MAGIC customer. (A drop here would mean duplicate or invalid keys were removed — the difference
-- MAGIC should always be explainable by the rules above.)

-- COMMAND ----------

SELECT 'Bronze' AS layer, COUNT(*) AS records
FROM fmcg_catalog.bronze.customers

UNION ALL

SELECT 'Silver', COUNT(*)
FROM fmcg_catalog.silver.customers;