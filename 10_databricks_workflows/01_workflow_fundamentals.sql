-- Databricks notebook source
-- DBTITLE 1,Jobs orchestration concept
-- MAGIC %md
-- MAGIC # Databricks Jobs (Workflows) — Orchestration
-- MAGIC
-- MAGIC **Concept.** So far every notebook ran **manually, top to bottom**. Production pipelines can't
-- MAGIC depend on someone clicking "Run all" at 6 a.m. — they need **orchestration**: a definition of
-- MAGIC which tasks run, in what order, with what compute, on what schedule, and what to do when
-- MAGIC something fails. In Databricks that's a **Job**.
-- MAGIC
-- MAGIC ## Why orchestration matters
-- MAGIC
-- MAGIC - **Ordering** — gold can't run before silver finishes (task dependencies).
-- MAGIC - **Automation** — triggers: schedule (cron), file arrival, or another job finishing.
-- MAGIC - **Reliability** — automatic retries, alerts, and a run history for every execution.
-- MAGIC - **Compute control** — each task gets its own right-sized cluster, started and stopped for it.
-- MAGIC
-- MAGIC ## How to read this notebook
-- MAGIC
-- MAGIC It walks the terms (see the terminology table below), then shows building a small multi-task
-- MAGIC job: bronze → silver → gold as chained notebook tasks, so the whole 15-day project could run
-- MAGIC end-to-end unattended.
-- MAGIC
-- MAGIC > 💡 **What you'll learn:** the jump from "a folder of notebooks" to "a production pipeline" —
-- MAGIC > the last piece of the data engineering loop.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Important terminology**
-- MAGIC | Term        | Simple meaning                          |
-- MAGIC |-------------|-----------------------------------------|
-- MAGIC | Job         | Complete automated workflow             |
-- MAGIC | Task        | One individual activity                 |
-- MAGIC | Notebook    | Code executed by a task                 |
-- MAGIC | Dependency  | Defines which task must finish first    |
-- MAGIC | Trigger     | Determines when a job starts            |
-- MAGIC | Schedule    | Runs a job at a specified time          |
-- MAGIC | Retry       | Runs a failed task again                |
-- MAGIC | Run         | One execution of a job                  |

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 1 — Model the FMCG pipeline as a task sequence (in SQL)**
-- MAGIC
-- MAGIC Before touching the Jobs UI, sketch what a job *is*: an ordered list of tasks with a
-- MAGIC dependency chain — Bronze ingestion → Silver transformation → Gold transformation →
-- MAGIC data-quality validation. This query just prints the shape (all SUCCESS) so the
-- MAGIC structure is explicit: in a real job, each row would be a notebook task whose
-- MAGIC failure would stop the tasks below it.

-- COMMAND ----------


SELECT
    'Bronze Ingestion' AS task_name,
    'SUCCESS' AS status

UNION ALL

SELECT
    'Silver Transformation',
    'SUCCESS'

UNION ALL

SELECT
    'Gold Transformation',
    'SUCCESS'

UNION ALL

SELECT
    'Data Quality Validation',
    'SUCCESS';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 2 — Check the actual FMCG pipeline counts**
-- MAGIC
-- MAGIC The evidence that such a chain really ran: 2,500 sales rows flow identically through
-- MAGIC bronze → silver → gold. A job orchestrating this project would run the layer
-- MAGIC notebooks in order, on a schedule or on trigger, with retries and alerting — instead
-- MAGIC of you running each notebook by hand.

-- COMMAND ----------


SELECT 'Bronze Sales' AS layer, COUNT(*) AS total_records
FROM fmcg_catalog.bronze.sales

UNION ALL

SELECT 'Silver Sales', COUNT(*)
FROM fmcg_catalog.silver.sales

UNION ALL

SELECT 'Gold Sales', COUNT(*)
FROM fmcg_catalog.gold.fact_sales;