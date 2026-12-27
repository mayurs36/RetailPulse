-- Databricks notebook source
-- DBTITLE 1,Schema enforcement vs evolution concept
-- MAGIC %md
-- MAGIC # Delta Lake — Schema Enforcement vs Schema Evolution
-- MAGIC
-- MAGIC **Concept.** Delta Lake protects your tables with two opposite-sounding, complementary features:
-- MAGIC
-- MAGIC - **Schema enforcement** — Delta *rejects* writes whose columns don't match the table schema.
-- MAGIC   A malformed batch fails loudly instead of corrupting the table. This is the default, and it's a good thing:
-- MAGIC   "garbage writes fail, good data survives".
-- MAGIC - **Schema evolution** — when you *deliberately* want to add/rename columns (e.g. the source
-- MAGIC   CSV gains a `loyalty_points` column), you opt in per operation and Delta updates the schema safely.
-- MAGIC
-- MAGIC | | Enforcement (default) | Evolution (opt-in) |
-- MAGIC |---|---|---|
-- MAGIC | New column arrives in data | Write **fails** with a schema mismatch error | Column is **added**, old rows get NULL |
-- MAGIC | You use it when | You want protection from bad sources | The change is approved and intentional |
-- MAGIC
-- MAGIC ## In this notebook
-- MAGIC
-- MAGIC You'll trigger a real schema-mismatch failure, then fix it with evolution (`mergeSchema` /
-- MAGIC `overwriteSchema` patterns) and confirm old data survives the change.
-- MAGIC
-- MAGIC > 💡 **What you'll learn:** why "the load failed" can be a *feature* — and how to evolve a table
-- MAGIC > without ever losing or corrupting existing rows.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 1 — Create a demo table**
-- MAGIC
-- MAGIC A tiny two-column table (`product_id STRING`, `quantity INT`) is all we need. The
-- MAGIC point of the notebook: Delta enforces this declared schema on every future write —
-- MAGIC unlike plain Parquet, which accepts whatever columns arrive.

-- COMMAND ----------

CREATE OR REPLACE TABLE fmcg_catalog.gold.schema_demo (
    product_id STRING,
    quantity INT
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 2 — Insert initial data** — two clean rows matching the schema. This is
-- MAGIC what a schema-conformant write looks like: types align, INSERT succeeds.

-- COMMAND ----------

INSERT INTO fmcg_catalog.gold.schema_demo
VALUES
('P001', 10),
('P002', 20);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 3 — Verify the schema** — `DESCRIBE TABLE` confirms the two columns and
-- MAGIC their types. This is the contract the table will now defend.

-- COMMAND ----------

DESCRIBE TABLE fmcg_catalog.gold.schema_demo;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 4 — Attempt an incompatible write**
-- MAGIC
-- MAGIC Now try to insert `'twenty'` into the INT column. The write *fails* with a cast error
-- MAGIC — and that failure is the feature: schema enforcement rejects bad data at write time,
-- MAGIC before it can poison the table. (Bronze/Silver trade this off — silver enforces,
-- MAGIC bronze often rescues instead, as the Auto Loader notebooks show.)

-- COMMAND ----------

INSERT INTO fmcg_catalog.gold.schema_demo
VALUES ('P003', try_cast('twenty' AS INT));

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 5 — Add a new column**
-- MAGIC
-- MAGIC `ALTER TABLE ... ADD COLUMNS` evolves the schema without rewriting the table. Old rows
-- MAGIC simply read NULL for the new column — schema evolution is additive and cheap, while
-- MAGIC *type* enforcement stays strict.

-- COMMAND ----------

ALTER TABLE fmcg_catalog.gold.schema_demo
ADD COLUMNS (discount INT);

-- COMMAND ----------

DESCRIBE TABLE fmcg_catalog.gold.schema_demo;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Practical 6 — Insert records with the new schema** — the INSERT now names all three
-- MAGIC columns. The next SELECT shows the full picture: new rows carry `discount`, old rows
-- MAGIC read NULL — one table, two "generations" of schema, no rewrite needed.

-- COMMAND ----------

INSERT INTO fmcg_catalog.gold.schema_demo
(product_id, quantity, discount)
VALUES
('P003', 15, 10),
('P004', 25, 5);

-- COMMAND ----------

SELECT *
FROM fmcg_catalog.gold.schema_demo;