# RetailPulse — FMCG Data on Databricks (15-Day Learning Project)

An end-to-end **FMCG (Fast-Moving Consumer Goods) retail data platform** built on Databricks, step by step over 15 days — from raw CSV files to business-ready analytics, using the **medallion architecture** (Bronze → Silver → Gold).

## Dataset

A sample FMCG retail dataset:

| Entity | Rows |
| --- | --- |
| Sales | 2,500 |
| Customers | 120 |
| Products | 60 |
| Stores | 15 |
| Inventory | 300 |
| Returns | 100 |

The raw CSVs are included in this repo under **`data/`**, one subfolder per entity (`customers`, `dirty_sales`, `inventory`, `products`, `returns`, `sales`, `stores`). The `dirty_sales/` folder holds the intentionally messy file used for data-quality experiments, and `auto_loader_sales/` / `recovery_lab/` contain the small JSON micro-batches used in the Auto Loader labs (schema evolution, rescued data, failure recovery). `retail_landing/` holds the raw CSVs that feed the retail SDP pipeline described below. In the original project these files live in a Unity Catalog volume (`/Volumes/fmcg_catalog/bronze/raw_files/`).

## Project Map

| Folder | What it covers |
| --- | --- |
| `00_environment_check` | Project overview, environment setup and validation |
| `01_Bronze_Layer` | Typed Delta tables + `COPY INTO` loads from the raw volume, with validation checks |
| `02_silver_layer` | Per-entity cleaning (customers, products, stores, inventory, returns) and a silver quality audit |
| `03_gold_layer` | Dimension & fact tables, business summary, KPI report, Power BI preparation |
| `04_power_bi` | Gold views for Power BI (Import vs DirectQuery, connection walkthrough) |
| `05_delta_lake` | Delta Lake fundamentals, schema enforcement & evolution, OPTIMIZE/VACUUM |
| `06_incremental_processing` | Incremental loads with checkpoints |
| `07_cdc` | Change Data Capture fundamentals |
| `08_scd` | SCD Type 1 and Type 2 |
| `09_auto_loader` | Auto Loader: fundamentals, schema evolution, rescued data, quarantine, monitoring, failure recovery |
| `10_databricks_workflows` | Jobs / workflow fundamentals |
| `11_spark_performance` | Query execution plans, partition management |

## Retail Pipeline (Spark Declarative Pipeline)

A second, smaller pipeline built as a **Lakeflow Spark Declarative Pipeline (SDP)** — one streaming ingestion table and four materialized views. Code lives in `retail_pipeline/`:

| File | Dataset | What it does |
| --- | --- | --- |
| `employee_bronze.sql` | `retail_bronze` (streaming table) | Auto Loader ingestion of raw order CSVs from a UC volume (`/Volumes/workspace/default/retail_landing/`), with type inference and schema evolution (`addNewColumns`) |
| `retail_silver.sql` | `retail_silver` | Cleaning: dedup by `order_id` (latest wins), validity filters (null/positive checks, no rescued data), payment-method whitelist, `total_amount = ROUND(quantity × unit_price, 2)` |
| `retail_gold.sql` | `retail_gold` | Business aggregates by store city × product × payment method: total orders, quantity, revenue, average order value |
| `retail_data_quality.sql` | `retail_data_quality` | Data-quality metrics over bronze: null/invalid counts per rule |
| `retail_quarantine.sql` | `retail_quarantine` | Rejected rows retained for investigation with a `rejection_reason` breakdown |

Tables publish to catalog `workspace`, schema `default`, on serverless compute. The landing CSVs are included under `data/retail_landing/` — upload them to a UC volume (e.g. `/Volumes/workspace/default/retail_landing/`) to reproduce the run.

## Reading the Notebooks

The notebooks are exported in **Databricks source format**:

* `.sql` files use `-- COMMAND ----------` cell separators; markdown cells are marked `-- MAGIC %md`.
* `.py` files use `# COMMAND ----------` and `# MAGIC %md`.

To reuse them in Databricks: **Workspace → Import** a file (source format is auto-detected), or commit them to a Repo.

## Requirements

* A Databricks workspace (Unity Catalog enabled).
* A catalog (e.g. `fmcg_catalog`) with `bronze`, `silver`, `gold` schemas.
* The raw CSVs from `data/` uploaded into a UC volume (e.g. `/Volumes/fmcg_catalog/bronze/raw_files/`) to reproduce the bronze loads.

## Highlights

* Real data-quality work: dirty sales rows quarantined and repaired (rescued data, schema evolution).
* Full medallion pipeline with row-count validation at every layer.
* Power BI hand-off views (`vw_sales_detail`, `vw_monthly_sales`)
