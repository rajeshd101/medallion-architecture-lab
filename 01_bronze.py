# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# dependencies = [
#   "yfinance",
# ]
# ///
# MAGIC %md
# MAGIC # Bronze: ingest stock snapshots
# MAGIC Run on Databricks serverless compute to fetch daily bars from Yahoo Finance.
# MAGIC Add `yfinance==1.9.0` to the notebook environment and keep `fetch_yahoo.py` alongside
# MAGIC this notebook as a Python file. Copy the printed batch ID into Silver.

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
    "symbols": "AAPL,MSFT,NVDA", # default ticker list (comma-separated)
    "start": "",                 # default: blank means 90 days before the end date
    "end": "",                   # default: blank means today
}.items():
    if name not in existing_widgets:
        dbutils.widgets.text(name, default)

# COMMAND ----------
# Cell 2 — validate widgets and build the table reference
# Checks catalog/schema/prefix against valid identifiers, refuses the system catalogs, and
# builds the fully-qualified, backtick-quoted Bronze table reference.
import re
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from pyspark.sql import functions as F, types as T

catalog, schema, prefix = (dbutils.widgets.get(k).strip() for k in ("catalog", "schema", "prefix"))
if not all(re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_-]*", x) for x in (catalog, schema, prefix)):
    raise ValueError("Use letters, digits, underscores, or hyphens for catalog, schema, and prefix.")
if catalog.lower() in {"hive_metastore", "spark_catalog"}:
    raise ValueError("Set the catalog widget to a writable Unity Catalog catalog from Catalog Explorer.")
bronze = f"`{catalog}`.`{schema}`.`{prefix}_bronze`"

# COMMAND ----------

# MAGIC
# MAGIC %pip install yfinance==1.9.0
# MAGIC

# COMMAND ----------

# Cell 3 — fetch and validate
# Downloads one snapshot page per ticker, validates the response metadata, and confirms the
# batch shape (one batch ID, one page per ticker).
page_fields = ("batch_id", "source", "symbol", "bar_interval", "requested_from",
               "requested_to_exclusive", "fetched_at", "payload")
page_schema = T.StructType([T.StructField(name, T.StringType()) for name in page_fields])

symbols = sorted({value.strip().upper() for value in dbutils.widgets.get("symbols").split(",")
                  if value.strip()})
if not symbols or any(not re.fullmatch(r"[A-Z0-9.^=_-]+", symbol) or symbol == "__DQ_TEST__"
                      for symbol in symbols):
    raise ValueError("Set symbols to a comma-separated list of Yahoo tickers, e.g. AAPL,MSFT,NVDA.")

today = datetime.now(ZoneInfo("America/New_York")).date()
start_arg, end_arg = (dbutils.widgets.get(name).strip() for name in ("start", "end"))
try:
    end = date.fromisoformat(end_arg) if end_arg else today
    start = date.fromisoformat(start_arg) if start_arg else end - timedelta(days=90)
except ValueError as exc:
    raise ValueError("Use YYYY-MM-DD for start and end, or leave them blank.") from exc
if not start < end <= today:
    raise ValueError("Require start < end <= today's New York date. The end date is exclusive.")

try:
    import yfinance as yf
except ModuleNotFoundError as exc:
    raise RuntimeError("Add yfinance==1.9.0 in Bronze's Environment pane and click Apply.") from exc
try:
    from fetch_yahoo import fetch_pages
except ModuleNotFoundError as exc:
    raise RuntimeError("Keep fetch_yahoo.py next to Bronze as a Python workspace file.") from exc

try:
    snapshots = fetch_pages(yf, symbols, start, end)
except Exception as exc:
    raise RuntimeError(
        f"Yahoo Finance download failed ({type(exc).__name__}: {exc}). "
        "Check the tickers and dates and confirm that your workspace can reach Yahoo. "
        "If Yahoo throttles the request, retry later."
    ) from exc
pages = spark.createDataFrame([tuple(page[name] for name in page_fields) for page in snapshots],
                              page_schema)

# A page is invalid if any field is blank, the source/interval/symbol are wrong, or the
# requested date range is malformed.
invalid_page = F.lit(False)
for name in page_fields:
    invalid_page = invalid_page | F.col(name).isNull() | (F.trim(F.col(name)) == "")
invalid_page = (invalid_page | (F.col("source") != "yahoo") |
                (F.col("bar_interval") != "1d") |
                ~F.col("symbol").rlike(r"^[A-Z0-9.^=_-]+$") |
                (F.col("symbol") == "__DQ_TEST__") |
                F.expr("""try_cast(requested_from AS DATE) IS NULL
                    OR try_cast(requested_to_exclusive AS DATE) IS NULL
                    OR try_cast(requested_from AS DATE) >= try_cast(requested_to_exclusive AS DATE)"""))
if pages.where(invalid_page).take(1):
    raise ValueError("Invalid Yahoo Finance snapshot metadata.")
batches = pages.select("batch_id").distinct().take(2)
if len(batches) != 1 or pages.groupBy("symbol").count().where("count > 1").take(1):
    raise ValueError("Expected one batch ID and one snapshot per ticker.")
batch_id = batches[0]["batch_id"]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Save the snapshot
# MAGIC Identical downloads get the same batch ID. The insert-only `MERGE` keeps the first copy.

# COMMAND ----------
# Cell 4 — write the snapshot
# Creates the Bronze table if needed, inserts any new pages (insert-only MERGE), prints and
# publishes the batch ID, and shows the saved rows.
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {bronze} (
  batch_id STRING NOT NULL, source STRING NOT NULL, symbol STRING NOT NULL,
  bar_interval STRING NOT NULL, requested_from STRING NOT NULL, requested_to_exclusive STRING NOT NULL,
  fetched_at STRING NOT NULL, payload STRING NOT NULL
) USING DELTA
""")
pages.createOrReplaceTempView("lab_input_pages")
spark.sql(f"""
  MERGE INTO {bronze} t USING lab_input_pages s
  ON t.batch_id = s.batch_id AND t.source = s.source AND t.symbol = s.symbol
  WHEN NOT MATCHED THEN INSERT *
""")
print(f"Bronze batch ID for Silver: {batch_id}")
# Publish the batch ID to downstream tasks via the job task-value API (a no-op in interactive runs).
try:
    dbutils.jobs.taskValues.set("batch_id", batch_id)
except Exception as exc:
    print(f"batch_id not published (not running inside a job): {type(exc).__name__}")
display(spark.table(bronze).where(F.col("batch_id") == batch_id)
        .select("source", "symbol", "requested_from", "requested_to_exclusive").orderBy("symbol"))
