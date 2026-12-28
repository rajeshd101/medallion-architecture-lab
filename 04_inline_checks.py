# Databricks notebook source
# MAGIC %md
# MAGIC # Inline Spark checks — missing cases
# MAGIC Inline Spark checks against the same validation logic as the Silver notebook and the same
# MAGIC Gold crossover calculation, for the cases the live run did not exercise. All data is
# MAGIC constructed inline and kept separate from the live tables.

# COMMAND ----------
# Cell 1 — inline classification (same logic as the Silver notebook)
# Constructs three inline rows and applies the same classification chain.
from datetime import date, timedelta
from pyspark.sql import types as T
from pyspark.sql import functions as F

# Weekend bar with fractional volume: Saturday 2025-12-27, volume 1200.5
# Weekday bar with fractional volume: Wednesday 2025-12-24, volume 1200.5
# Accepted zero-volume bar: Thursday 2025-12-25, volume 0.0
inline_rows = [
    ("inline_check", "INLINE", "1d", "2025-12-01", "2025-12-28", False, "2025-12-27", date(2025, 12, 27), 100.0, 102.0, 99.0, 101.0, 1200.5),
    ("inline_check", "INLINE", "1d", "2025-12-01", "2025-12-28", False, "2025-12-24", date(2025, 12, 24), 100.0, 102.0, 99.0, 101.0, 1200.5),
    ("inline_check", "INLINE", "1d", "2025-12-01", "2025-12-28", False, "2025-12-25", date(2025, 12, 25), 100.0, 102.0, 99.0, 101.0, 0.0),
]
inline_schema = T.StructType([
    T.StructField("source", T.StringType()),
    T.StructField("symbol", T.StringType()),
    T.StructField("bar_interval", T.StringType()),
    T.StructField("requested_from", T.StringType()),
    T.StructField("requested_to_exclusive", T.StringType()),
    T.StructField("missing_record", T.BooleanType()),
    T.StructField("raw_date", T.StringType()),
    T.StructField("bar_date", T.DateType()),
    T.StructField("open", T.DoubleType()),
    T.StructField("high", T.DoubleType()),
    T.StructField("low", T.DoubleType()),
    T.StructField("close", T.DoubleType()),
    T.StructField("volume", T.DoubleType()),
])
inline = spark.createDataFrame(inline_rows, inline_schema)

prices = ("open", "high", "low", "close", "volume")
finite = " AND ".join(f"abs({name}) <= 1.7976931348623157E308D" for name in prices)
valid = f"""
  {finite}
  AND open > 0 AND high > 0 AND low > 0 AND close > 0 AND volume >= 0
  AND high >= greatest(open, close, low)
  AND low <= least(open, close, high)
"""
classified = inline.dropDuplicates().withColumn(
    "reject_reason",
    F.when(F.col("missing_record"), F.lit("missing_or_unparseable_record"))
     .when(~F.coalesce(F.expr("""
         raw_date = CAST(bar_date AS STRING)
         AND bar_date >= CAST(requested_from AS DATE)
         AND bar_date < CAST(requested_to_exclusive AS DATE)
     """), F.lit(False)), F.lit("invalid_session_date"))
     .when(~F.coalesce(F.expr(valid), F.lit(False)), F.lit("invalid_ohlcv"))
     .when(F.expr("dayofweek(bar_date) IN (1, 7)"), F.lit("weekend_session"))
     .when(F.expr("volume != floor(volume)"), F.lit("fractional_volume"))
)
print("Classification results:")
display(classified.select("raw_date", "volume", "reject_reason").orderBy("raw_date"))

# COMMAND ----------
# Cell 2 — zero-volume bar in the monthly rollup (same Gold logic)
# Constructs an inline Silver table with the single zero-volume bar and runs the Gold
# monthly rollup on it. The bar must contribute one session and zero volume.
inline_silver_schema = T.StructType([
    T.StructField("source", T.StringType()),
    T.StructField("symbol", T.StringType()),
    T.StructField("bar_interval", T.StringType()),
    T.StructField("bar_date", T.DateType()),
    T.StructField("open", T.DoubleType()),
    T.StructField("high", T.DoubleType()),
    T.StructField("low", T.DoubleType()),
    T.StructField("close", T.DoubleType()),
    T.StructField("volume", T.DoubleType()),
])
inline_silver = spark.createDataFrame([
    ("inline_check", "INLINE", "1d", date(2025, 12, 25), 100.0, 102.0, 99.0, 101.0, 0.0),
], inline_silver_schema)
inline_silver.createOrReplaceTempView("inline_silver_check")

rollup = spark.sql("""
WITH monthly AS (
  SELECT
    source, symbol, bar_interval, trunc(bar_date, 'MONTH') AS bar_month,
    count(*) AS observed_sessions,
    sum(volume) AS total_volume
  FROM inline_silver_check
  GROUP BY source, symbol, bar_interval, trunc(bar_date, 'MONTH')
)
SELECT * FROM monthly
""")
print("Zero-volume bar rollup (expect 1 session, 0 volume):")
display(rollup)

# COMMAND ----------
# Cell 3 — crossover warm-up and crossing behavior (same Gold logic)
# Constructs a 300-session synthetic series (200 to 50 to 300 to 30) and runs the same
# crossover calculation as the Gold notebook. No events may fire before session 201.
start = date(2025, 9, 1)
closes = [200.0] * 150 + [50.0] * 55 + [300.0] * 45 + [30.0] * 50
assert len(closes) == 300
rows = [
    ("inline_check", "INLINE", "1d", start + timedelta(days=i), close)
    for i, close in enumerate(closes)
]
synthetic = spark.createDataFrame(rows, "source string, symbol string, bar_interval string, bar_date date, close double")
synthetic.createOrReplaceTempView("inline_synthetic")

synthetic_crossovers = spark.sql("""
WITH series AS (
  SELECT
    source, symbol, bar_interval, bar_date, close,
    CASE WHEN COUNT(close) OVER (
        PARTITION BY source, symbol, bar_interval ORDER BY bar_date
        ROWS BETWEEN 49 PRECEDING AND CURRENT ROW
      ) = 50
      THEN AVG(close) OVER (
        PARTITION BY source, symbol, bar_interval ORDER BY bar_date
        ROWS BETWEEN 49 PRECEDING AND CURRENT ROW
      )
    END AS sma_50,
    CASE WHEN COUNT(close) OVER (
        PARTITION BY source, symbol, bar_interval ORDER BY bar_date
        ROWS BETWEEN 199 PRECEDING AND CURRENT ROW
      ) = 200
      THEN AVG(close) OVER (
        PARTITION BY source, symbol, bar_interval ORDER BY bar_date
        ROWS BETWEEN 199 PRECEDING AND CURRENT ROW
      )
    END AS sma_200
  FROM inline_synthetic
),
with_lag AS (
  SELECT
    source, symbol, bar_interval, bar_date, sma_50, sma_200,
    LAG(sma_50) OVER (PARTITION BY source, symbol, bar_interval ORDER BY bar_date) AS prev_sma_50,
    LAG(sma_200) OVER (PARTITION BY source, symbol, bar_interval ORDER BY bar_date) AS prev_sma_200
  FROM series
)
SELECT source, symbol, bar_interval, bar_date, sma_50, sma_200, signal_type
FROM (
  SELECT
    source, symbol, bar_interval, bar_date, sma_50, sma_200,
    CASE
      WHEN prev_sma_50 <= prev_sma_200 AND sma_50 > sma_200 THEN 'golden_cross'
      WHEN prev_sma_50 >= prev_sma_200 AND sma_50 < sma_200 THEN 'death_cross'
    END AS signal_type
  FROM with_lag
)
WHERE signal_type IS NOT NULL
""")
synthetic_crossovers.createOrReplaceTempView("inline_crossovers")

session_check = spark.sql("""
WITH series AS (
  SELECT source, symbol, bar_interval, bar_date, close,
    row_number() OVER (PARTITION BY source, symbol ORDER BY bar_date) AS session_index
  FROM inline_synthetic
)
SELECT s.session_index, s.bar_date, s.close, c.sma_50, c.sma_200, c.signal_type
FROM series s
JOIN inline_crossovers c
  ON s.source = c.source AND s.symbol = c.symbol AND s.bar_interval = c.bar_interval AND s.bar_date = c.bar_date
ORDER BY s.session_index
""")
print("Crossover events (expect golden_cross in the 220-240 range, death_cross in the 270-285 range):")
display(session_check)

warmup_check = spark.sql("""
WITH series AS (
  SELECT source, symbol, bar_interval, bar_date,
    row_number() OVER (PARTITION BY source, symbol ORDER BY bar_date) AS session_index
  FROM inline_synthetic
)
SELECT COUNT(*) AS events_before_session_201
FROM inline_crossovers c
JOIN series s
  ON c.source = s.source AND c.symbol = s.symbol AND c.bar_interval = s.bar_interval AND c.bar_date = s.bar_date
WHERE s.session_index < 201
""")
print("Events before session 201 (expect 0):")
display(warmup_check)
