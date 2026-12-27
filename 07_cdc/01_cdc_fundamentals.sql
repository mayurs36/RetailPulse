-- Databricks notebook source
-- DBTITLE 1,CDC fundamentals concept
-- MAGIC %md
-- MAGIC # Change Data Capture (CDC)
-- MAGIC
-- MAGIC **Concept.** Source databases don't send you their whole table every night — they record
-- MAGIC **changes**: a row was inserted, updated or deleted. CDC is the discipline of capturing those
-- MAGIC change events and applying them to your warehouse so it mirrors the source.
-- MAGIC
-- MAGIC ## CDC change types
-- MAGIC
-- MAGIC | Event | Meaning | Warehouse action |
-- MAGIC |---|---|---|
-- MAGIC | **I** (Insert) | New row created | INSERT into target |
-- MAGIC | **U** (Update) | Existing row changed | UPDATE (or SCD Type 2 history — see 08_scd) |
-- MAGIC | **D** (Delete) | Row removed | DELETE from target (or soft-delete flag) |
-- MAGIC
-- MAGIC ## The core challenge: **sequencing**
-- MAGIC
-- MAGIC The same customer may be inserted, then updated twice in one day. Applying changes in the wrong
-- MAGIC order leaves stale data. Every CDC pattern — `MERGE`, `APPLY CHANGES INTO`, Debezium-style logs —
-- MAGIC is fundamentally about **applying the latest change per key, in order**.
-- MAGIC
-- MAGIC This notebook walks the pattern hands-on: create a source with change events, apply them to a
-- MAGIC target table, and verify the target ends up matching the source's current state.
-- MAGIC
-- MAGIC > 💡 **What you'll learn:** the vocabulary and mechanics behind every "sync my database to the
-- MAGIC > lakehouse" solution in production.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Lesson 10: Change Data Capture (CDC) in Databricks.**

-- COMMAND ----------

-- MAGIC %md
-- MAGIC CDC is one of the most important concepts in production Data Engineering. It helps us capture changes from source systems without reloading entire datasets.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 1 — Create the target customer table**
-- MAGIC
-- MAGIC The "current state" table in silver — what the business believes is true right now.
-- MAGIC CDC's whole job is keeping this table in sync with the source, row by row, without
-- MAGIC reloading everything.

-- COMMAND ----------

CREATE OR REPLACE TABLE fmcg_catalog.silver.cdc_customers (
    customer_id STRING,
    customer_name STRING,
    city STRING
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 2 — Insert initial customer data** — three customers (C001–C003) as the
-- MAGIC starting snapshot. C001 in Pune, C002 in Mumbai, C003 in Nashik.

-- COMMAND ----------

INSERT INTO fmcg_catalog.silver.cdc_customers
VALUES
('C001', 'Rahul', 'Pune'),
('C002', 'Amit', 'Mumbai'),
('C003', 'Priya', 'Nashik');

-- COMMAND ----------

SELECT *
FROM fmcg_catalog.silver.cdc_customers
ORDER BY customer_id;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 3 — Create the CDC source table**
-- MAGIC
-- MAGIC The event stream's schema is the lesson: business columns (id, name, city) **plus two
-- MAGIC CDC-specific columns** — `operation` (INSERT/UPDATE/DELETE) and `event_timestamp`. Real
-- MAGIC CDC feeds (Debezium, Fivetran, database logs) look exactly like this: a log of *changes*,
-- MAGIC not a copy of *state*.

-- COMMAND ----------

CREATE OR REPLACE TABLE fmcg_catalog.bronze.cdc_customer_events (
    customer_id STRING,
    customer_name STRING,
    city STRING,
    operation STRING,
    event_timestamp TIMESTAMP
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 4 — Insert CDC events**
-- MAGIC
-- MAGIC Three changes land at once: C001 *moves* to Mumbai (UPDATE), C004 Sneha *joins*
-- MAGIC (INSERT), C003 *leaves* (DELETE). All three row-fates that append-only loading can't
-- MAGIC handle — and that the MERGE later must handle correctly.

-- COMMAND ----------

INSERT INTO fmcg_catalog.bronze.cdc_customer_events
VALUES
('C001', 'Rahul', 'Mumbai', 'UPDATE',
 TIMESTAMP '2026-12-26 09:00:00'),

('C004', 'Sneha', 'Pune', 'INSERT',
 TIMESTAMP '2026-12-26 09:05:00'),

('C003', 'Priya', 'Nashik', 'DELETE',
 TIMESTAMP '2026-12-26 09:10:00');

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 5 — Inspect CDC events** — read the feed before applying it: check
-- MAGIC operation values are only I/U/D, timestamps are ordered, no missing keys. Never MERGE
-- MAGIC blindly.

-- COMMAND ----------

SELECT *
FROM fmcg_catalog.bronze.cdc_customer_events
ORDER BY event_timestamp;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Apply the CDC events — Step 1: re-check the source**
-- MAGIC
-- MAGIC (New practical numbering: this section *applies* the events we just created.) A
-- MAGIC last look at the 3 events before running the MERGE that consumes them.

-- COMMAND ----------

SELECT *
FROM fmcg_catalog.bronze.cdc_customer_events;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 2 — Apply CDC events with one MERGE**
-- MAGIC
-- MAGIC The single most important statement in this project so far. One MERGE joins target to
-- MAGIC source on `customer_id` and routes each event by fate:
-- MAGIC
-- MAGIC - `WHEN MATCHED AND operation = 'DELETE'` → remove the row
-- MAGIC - `WHEN MATCHED AND operation = 'UPDATE'` → overwrite name/city
-- MAGIC - `WHEN NOT MATCHED AND operation = 'INSERT'` → add the new customer
-- MAGIC
-- MAGIC All three change types, one atomic, idempotent-ish statement — the exact backbone of
-- MAGIC production CDC pipelines (this is also what `AUTO CDC` in Lakeflow automates).

-- COMMAND ----------

MERGE INTO fmcg_catalog.silver.cdc_customers AS target

USING fmcg_catalog.bronze.cdc_customer_events AS source

ON target.customer_id = source.customer_id

WHEN MATCHED AND source.operation = 'DELETE'
THEN DELETE

WHEN MATCHED AND source.operation = 'UPDATE'
THEN UPDATE SET
    target.customer_name = source.customer_name,
    target.city = source.city

WHEN NOT MATCHED AND source.operation = 'INSERT'
THEN INSERT (
    customer_id,
    customer_name,
    city
)
VALUES (
    source.customer_id,
    source.customer_name,
    source.city
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 3 — Validate the final target**
-- MAGIC
-- MAGIC Expected end state: C001 now shows Mumbai (updated), C004 Sneha present (inserted),
-- MAGIC C003 gone (deleted), C002 untouched. Every event landed exactly once — compare this
-- MAGIC SELECT against your prediction *before* running it.

-- COMMAND ----------

SELECT *
FROM fmcg_catalog.silver.cdc_customers
ORDER BY customer_id;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Step 4 — Verify record count** — 3 customers: started with 3, one in, one out.
-- MAGIC Simple arithmetic as a checksum that the MERGE didn't duplicate or drop anything.

-- COMMAND ----------

SELECT COUNT(*) AS total_customers
FROM fmcg_catalog.silver.cdc_customers;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Important production considerations
-- MAGIC Our first MERGE is a teaching example. A production CDC pipeline needs additional safeguards.
-- MAGIC
-- MAGIC **A. Duplicate events**
-- MAGIC
-- MAGIC If multiple source events exist for one customer in a batch, first deduplicate using a reliable ordering column.
-- MAGIC
-- MAGIC **B. Event ordering**
-- MAGIC
-- MAGIC Suppose C001 receives:
-- MAGIC Event	Timestamp
-- MAGIC UPDATE to Mumbai	10:00
-- MAGIC UPDATE to Pune	10:05
-- MAGIC The later event should win. A source sequence number is even better than relying on timestamps alone.
-- MAGIC
-- MAGIC **C. Idempotency**
-- MAGIC
-- MAGIC Reprocessing the same CDC batch should not create incorrect changes or duplicate records.
-- MAGIC
-- MAGIC **D. Delete events**
-- MAGIC
-- MAGIC Deletes must be retained in the event stream long enough to process them. Otherwise, the target can retain records that should have been removed.