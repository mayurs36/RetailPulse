-- Databricks notebook source
-- DBTITLE 1,SCD Type 2 concept
-- MAGIC %md
-- MAGIC # SCD Type 2 — Tracking History Over Time
-- MAGIC
-- MAGIC **Concept.** Type 1 (previous notebook) overwrites old values — history is lost.
-- MAGIC **Type 2 keeps the full history**: every change creates a *new row* for the same natural key,
-- MAGIC with validity columns marking when each version was true.
-- MAGIC
-- MAGIC ## The four columns that make Type 2 work
-- MAGIC
-- MAGIC | Column | Purpose |
-- MAGIC |---|---|
-- MAGIC | `effective_from` / `effective_to` | When this version of the row was valid |
-- MAGIC | `is_current` | Fast filter for "latest version" (`WHERE is_current = true`) |
-- MAGIC | surrogate key | A unique key *per version* — `customer_id` alone repeats now! |
-- MAGIC
-- MAGIC ## Example — customer moves from Pune to Mumbai
-- MAGIC
-- MAGIC | customer_id | city | effective_from | effective_to | is_current |
-- MAGIC |---|---|---|---|---|
-- MAGIC | C001 | Pune | 2026-01-01 | 2026-06-30 | false |
-- MAGIC | C001 | Mumbai | 2026-07-01 | 9999-12-31 | true |
-- MAGIC
-- MAGIC Now you can answer **both** "where does C001 live now?" *and* "which city did the Jan sales
-- MAGIC actually happen in?" — the question Type 1 silently answers wrong.
-- MAGIC
-- MAGIC ## Implementation: MERGE with history
-- MAGIC
-- MAGIC New/changed rows get `is_current = true, effective_from = now`; previously-current rows get
-- MAGIC `effective_to = now, is_current = false` — usually one `MERGE` plus a history insert.
-- MAGIC
-- MAGIC > 💡 **What you'll learn:** the dimension-history pattern used for customers, products,
-- MAGIC > employees and prices in virtually every serious warehouse.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **SCD Type 2 – Maintaining Historical Data**

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **How SCD Type 2 works**
-- MAGIC When an existing customer changes:
-- MAGIC 1. Expire the previous record.
-- MAGIC 2. Set its is_current to FALSE.
-- MAGIC 3. Insert a new version.
-- MAGIC 4. Set the new version's is_current to TRUE.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 1 — Create the dimension table (now with history columns)**
-- MAGIC
-- MAGIC Compare with dim_customer_scd1: the same four business columns **plus three SCD2
-- MAGIC columns** — `effective_start_date`, `effective_end_date`, `is_current`. These three
-- MAGIC extra columns are the entire difference between "no history" and "full history".

-- COMMAND ----------

CREATE OR REPLACE TABLE fmcg_catalog.gold.dim_customer_scd2 (
    customer_id STRING,
    customer_name STRING,
    city STRING,
    segment STRING,
    effective_start_date DATE,
    effective_end_date DATE,
    is_current BOOLEAN
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 2 — Insert initial records**
-- MAGIC
-- MAGIC Each customer starts as one open version: start 2026-01-01, end 9999-12-31 (the
-- MAGIC "forever" sentinel), is_current TRUE. The 9999 date means "still true today" — a
-- MAGIC convention you'll see in every SCD2 dimension in industry.

-- COMMAND ----------

INSERT INTO fmcg_catalog.gold.dim_customer_scd2
VALUES
('C001', 'Rahul', 'Pune', 'Retail',
 DATE '2026-01-01', DATE '9999-12-31', TRUE),

('C002', 'Amit', 'Mumbai', 'Wholesale',
 DATE '2026-01-01', DATE '9999-12-31', TRUE),

('C003', 'Priya', 'Nashik', 'Retail',
 DATE '2026-01-01', DATE '9999-12-31', TRUE);

-- COMMAND ----------

SELECT *
FROM fmcg_catalog.gold.dim_customer_scd2
ORDER BY customer_id;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 3 — Create the source updates feed**
-- MAGIC
-- MAGIC Same three changes as the Type 1 notebook (C001 → Mumbai, C002 → Premium, new C004),
-- MAGIC but now with a `change_date` — the timestamp when the new truth became true. Without
-- MAGIC it, we couldn't date the history we're about to create.

-- COMMAND ----------

CREATE OR REPLACE TABLE fmcg_catalog.bronze.customer_updates_scd2 (
    customer_id STRING,
    customer_name STRING,
    city STRING,
    segment STRING,
    change_date DATE
);

-- COMMAND ----------

INSERT INTO fmcg_catalog.bronze.customer_updates_scd2
VALUES
('C001', 'Rahul', 'Mumbai', 'Retail',
 DATE '2026-06-15'),

('C002', 'Amit', 'Mumbai', 'Premium',
 DATE '2026-06-15'),

('C004', 'Sneha', 'Pune', 'Retail',
 DATE '2026-06-15');

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 4 — Expire the old records (half the MERGE)**
-- MAGIC
-- MAGIC Step one of SCD2: close the current version instead of overwriting it. Details that
-- MAGIC matter:
-- MAGIC
-- MAGIC - `ON ... AND target.is_current = TRUE` — only the open version can match; closed
-- MAGIC   history is untouchable
-- MAGIC - the `<=>` (null-safe) comparisons detect *real* changes before touching anything
-- MAGIC - the UPDATE sets `effective_end_date` to the change date and flips `is_current` to
-- MAGIC   FALSE — the old row stays, now dated
-- MAGIC
-- MAGIC 2 rows expired; C003 untouched; C004 not matched (it's new — next practical).

-- COMMAND ----------

MERGE INTO fmcg_catalog.gold.dim_customer_scd2 AS target

USING fmcg_catalog.bronze.customer_updates_scd2 AS source

ON target.customer_id = source.customer_id
AND target.is_current = TRUE

WHEN MATCHED AND (
    NOT (target.customer_name <=> source.customer_name)
    OR NOT (target.city <=> source.city)
    OR NOT (target.segment <=> source.segment)
)
THEN UPDATE SET
    target.effective_end_date = DATE_SUB(source.change_date, 1),
    target.is_current = FALSE;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 5 — Insert the new versions (the other half)**
-- MAGIC
-- MAGIC Step two: add the *new* truth as fresh rows — effective from the change_date, open
-- MAGIC ended (9999-12-31), is_current TRUE. Note this is a plain INSERT (not part of the
-- MAGIC MERGE) selecting from the source, and it covers the C004 brand-new customer too: for
-- MAGIC him there was nothing to expire, only to add.

-- COMMAND ----------

INSERT INTO fmcg_catalog.gold.dim_customer_scd2

SELECT
    source.customer_id,
    source.customer_name,
    source.city,
    source.segment,
    source.change_date AS effective_start_date,
    DATE '9999-12-31' AS effective_end_date,
    TRUE AS is_current

FROM fmcg_catalog.bronze.customer_updates_scd2 source

LEFT JOIN fmcg_catalog.gold.dim_customer_scd2 target
    ON source.customer_id = target.customer_id
    AND target.is_current = TRUE

WHERE target.customer_id IS NULL;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Validate the historical records**
-- MAGIC
-- MAGIC The payoff: C001 now has *two* rows — Pune (Jan 1 – Jun 14, closed) and Mumbai
-- MAGIC (Jun 15 – forever, current). Compare with the Type 1 notebook where Pune simply
-- MAGIC vanished. Ask "where did C001 live in March?" — this table can answer; dim_customer_scd1
-- MAGIC cannot. That's the whole value proposition of SCD Type 2.

-- COMMAND ----------

SELECT
    customer_id,
    customer_name,
    city,
    effective_start_date,
    effective_end_date,
    is_current
FROM fmcg_catalog.gold.dim_customer_scd2
WHERE customer_id = 'C001'
ORDER BY effective_start_date;

-- COMMAND ----------

SELECT *
FROM fmcg_catalog.gold.dim_customer_scd2
WHERE customer_id = 'C001'
AND DATE '2026-03-01'
    BETWEEN effective_start_date AND effective_end_date;

-- COMMAND ----------

SELECT
    customer_id,
    COUNT(*) AS total_versions,
    SUM(CASE WHEN is_current THEN 1 ELSE 0 END) AS current_versions
FROM fmcg_catalog.gold.dim_customer_scd2
GROUP BY customer_id
ORDER BY customer_id;

-- COMMAND ----------

SELECT
    customer_id,
    COUNT(*) AS total_versions,
    SUM(CASE WHEN is_current THEN 1 ELSE 0 END) AS current_versions
FROM fmcg_catalog.gold.dim_customer_scd2
GROUP BY customer_id
ORDER BY customer_id;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **1. Problem: Duplicate source records**

-- COMMAND ----------

SELECT *
FROM (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY customer_id
            ORDER BY change_date DESC
        ) AS rn
    FROM fmcg_catalog.bronze.customer_updates_scd2
)
WHERE rn = 1;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **2. Problem: Multiple updates for one customer**

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **3. Problem: Late-arriving changes**

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **4. Problem: Idempotency**
-- MAGIC Idempotency means that processing the same batch multiple times should not produce unintended additional changes.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **5. Practical: Multiple updates for Rahul**

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 1 — Create a new event table**
-- MAGIC
-- MAGIC Second scenario: what happens when *one customer changes twice in one batch*?
-- MAGIC (The MERGE-only pattern above would fail — multiple source rows matching one target.)

-- COMMAND ----------

CREATE OR REPLACE TABLE
fmcg_catalog.bronze.customer_history_events
(
    customer_id STRING,
    customer_name STRING,
    city STRING,
    segment STRING,
    change_date DATE,
    event_sequence INT
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 2 — Insert multiple events** — several dated changes for the same
-- MAGIC customer (Rahul), the messy real-world case.

-- COMMAND ----------

INSERT INTO fmcg_catalog.bronze.customer_history_events
VALUES
('C001', 'Rahul', 'Mumbai', 'Retail',
 DATE '2026-06-15', 1),

('C001', 'Rahul', 'Delhi', 'Retail',
 DATE '2026-09-01', 2),

('C002', 'Amit', 'Pune', 'Premium',
 DATE '2026-10-01', 1);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 3 — Inspect event ordering** — before processing, confirm the events
-- MAGIC sort correctly by change_date. Multi-event batches must be applied oldest → newest,
-- MAGIC or the history ends up scrambled.

-- COMMAND ----------

SELECT
    *,
    ROW_NUMBER() OVER (
        PARTITION BY customer_id
        ORDER BY change_date, event_sequence
    ) AS event_number
FROM fmcg_catalog.bronze.customer_history_events
ORDER BY customer_id, event_number;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 4 — Build the new history**
-- MAGIC
-- MAGIC With multiple events, the safe approach is to rebuild that customer's versions from
-- MAGIC the ordered event list (rank the events, chain each version's end date to the next
-- MAGIC one's start) rather than MERGE row-by-row. Notice the design: we only touch *that one
-- MAGIC customer's* rows.

-- COMMAND ----------

CREATE OR REPLACE TABLE
fmcg_catalog.gold.dim_customer_scd2_advanced
AS

WITH all_events AS (

    SELECT
        customer_id,
        customer_name,
        city,
        segment,
        effective_start_date AS change_date,
        0 AS event_sequence
    FROM fmcg_catalog.gold.dim_customer_scd2
    WHERE customer_id = 'C001'
      AND effective_start_date = DATE '2026-01-01'

    UNION ALL

    SELECT
        customer_id,
        customer_name,
        city,
        segment,
        change_date,
        event_sequence
    FROM fmcg_catalog.bronze.customer_history_events
),

ordered_events AS (

    SELECT
        *,
        LEAD(change_date) OVER (
            PARTITION BY customer_id
            ORDER BY change_date, event_sequence
        ) AS next_change_date
    FROM all_events
)

SELECT
    customer_id,
    customer_name,
    city,
    segment,
    change_date AS effective_start_date,
    COALESCE(
        DATE_SUB(next_change_date, 1),
        DATE '9999-12-31'
    ) AS effective_end_date,
    CASE
        WHEN next_change_date IS NULL THEN TRUE
        ELSE FALSE
    END AS is_current
FROM ordered_events;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 5 — Verify Rahul's history**
-- MAGIC
-- MAGIC The final proof: one row per version, start/end dates chaining cleanly, exactly one
-- MAGIC is_current = TRUE. That's the invariant every SCD2 dimension must satisfy —
-- MAGIC one current row per business key, no gaps, no overlaps.

-- COMMAND ----------

SELECT *
FROM fmcg_catalog.gold.dim_customer_scd2_advanced
WHERE customer_id = 'C001'
ORDER BY effective_start_date;