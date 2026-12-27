# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Gold: build a monthly stock summary
# MAGIC Use the same catalog, schema, and prefix as Silver. This notebook rebuilds a managed
# MAGIC Delta table from all current Silver rows, with one row per source, ticker, interval, and month.

# COMMAND ----------
# Cell 1 — widgets
# Reads the active catalog/schema so the widget defaults match the runtime, then creates one
# text widget per setting. Widgets are created only when missing, so re-running this cell keeps
# the value you entered and job-passed parameters stay authoritative.
active_catalog, active_schema = spark.sql("SELECT current_catalog(), current_schema()").first()
try:
    existing_widgets = set(dbutils.widgets.getAll().keys())
except Exception:
    existing_widgets = set()  # older runtime without getAll(); create the widgets
for name, default in {
    "catalog": active_catalog,   # default: the currently active catalog
    "schema": active_schema,     # default: the currently active schema
    "prefix": "stock_lab",       # default table prefix shared by all three layers
}.items():
    if name not in existing_widgets:
        dbutils.widgets.text(name, default)

# COMMAND ----------
# Cell 2 — validate widgets and build the table references
# Checks catalog/schema/prefix against valid identifiers and builds the Silver/Gold table
# references; fails fast if Silver does not exist.
import re

catalog, schema, prefix = (dbutils.widgets.get(k).strip() for k in ("catalog", "schema", "prefix"))
if not all(re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_-]*", x) for x in (catalog, schema, prefix)):
    raise ValueError("Use letters, digits, underscores, or hyphens for catalog, schema, and prefix.")
if catalog.lower() in {"hive_metastore", "spark_catalog"}:
    raise ValueError("Set the catalog widget to the Unity Catalog catalog used in Silver.")

def table(suffix):
    return f"`{catalog}`.`{schema}`.`{prefix}_{suffix}`"

silver, gold = table("silver"), table("gold_monthly")
if not spark.catalog.tableExists(silver):
    raise ValueError(f"Run Silver first with these settings: {silver}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Aggregate the available sessions
# MAGIC `close_change_pct` compares the first and last available closes in each month. It is
# MAGIC null when only one session is available. Months can be partial, and the change
# MAGIC does not include dividends.

# COMMAND ----------
# Cell 3 — rebuild Gold
# CREATE OR REPLACE: one row per source, ticker, interval, and month, then reconcile the
# session count against Silver and display the summary.
spark.sql(f"""
CREATE OR REPLACE TABLE {gold} USING DELTA AS
WITH monthly AS (
  SELECT
    source, symbol, bar_interval, trunc(bar_date, 'MONTH') AS bar_month,
    min(bar_date) AS first_session, max(bar_date) AS last_session,
    count(*) AS observed_sessions,
    min_by(open, bar_date) AS first_open,
    max(high) AS period_high,
    min(low) AS period_low,
    min_by(close, bar_date) AS first_close,
    max_by(close, bar_date) AS last_close,
    sum(volume) AS total_volume
  FROM {silver}
  GROUP BY source, symbol, bar_interval, trunc(bar_date, 'MONTH')
)
SELECT *,
  CASE WHEN observed_sessions > 1
    THEN 100.0 * (last_close / first_close - 1.0)
  END AS close_change_pct
FROM monthly
""")

summary = spark.table(gold)
covered = summary.agg({"observed_sessions": "sum"}).first()[0] or 0
assert covered == spark.table(silver).count(), "Gold session counts do not reconcile to Silver."
print(f"Gold contains {summary.count()} monthly rows covering {covered} Silver bars.")
display(summary.orderBy("source", "symbol", "bar_month"))
