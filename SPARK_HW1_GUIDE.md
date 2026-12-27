# Spark Homework 1: Data quality for Yahoo Finance bars
## Step-by-step guide

> **Scope:** this is a walkthrough guide only. Nothing in this repository has been changed by it — every edit below is something **you** will make while doing the homework. Where a snippet is shown, it is guidance, not an applied change.

**What you are building:** one Databricks pipeline (Bronze → Silver → Gold) that takes raw Yahoo Finance daily bars for AAPL, MSFT, and NVDA and produces monthly stock summaries and daily crossover events.

| Stage | Reads | Writes | Purpose |
| --- | --- | --- | --- |
| **Bronze** (`01_bronze.py`) | Yahoo Finance (via `fetch_yahoo.py`) | `<prefix>_bronze` | Fetch daily bars, store one snapshot per ticker |
| **Silver** (`02_silver.py`) | `<prefix>_bronze` | `<prefix>_silver`, `<prefix>_quarantine` | Validate bars; keep accepted bars, quarantine rejects |
| **Gold** (`03_gold.py`) | `<prefix>_silver` | `<prefix>_gold_monthly`, `<prefix>_gold_crossovers` | Monthly rollup + golden/death crossover events |

---

## Part 0 — Pre-flight (do this first)

1. Confirm the repo is clean and you understand the three notebooks and `fetch_yahoo.py`:
   - `01_bronze.py` — fetches via `yfinance` (pinned `1.9.0`), builds a content-hash `batch_id` (sha256 over source, interval, start, end, and the sorted per-symbol payloads), inserts into `<prefix>_bronze`. Batch IDs are stable: identical data → same ID, even at different fetch times.
   - `02_silver.py` — reads the batch, validates bars, quarantines rejects, merges accepted bars into `<prefix>_silver` (one row per `(source, symbol, bar_interval, bar_date)`).
   - `03_gold.py` — rebuilds `<prefix>_gold_monthly` from all Silver rows.
   - `fetch_yahoo.py` — the local dependency Bronze imports. Keep it next to the Bronze notebook as a Python workspace file.

2. Confirm your workspace prerequisites:
   - A writable **Unity Catalog** catalog/schema (not `hive_metastore` / `spark_catalog` — the notebooks reject those).
   - **Serverless** compute for Bronze (the notebooks read/write managed Delta tables).
   - `yfinance==1.9.0` under **Dependencies** in Bronze's Environment pane (Silver and Gold do not need it).
   - The `fetch_yahoo.py` file kept alongside `01_bronze.py` as a Python workspace file.

3. Pick a **fresh prefix** (e.g. `hw1_stock_lab`) so the homework never collides with the lab's default tables. Record it:

   ```text
   catalog = __________    schema = __________    prefix = __________
   symbols = AAPL,MSFT,NVDA    start = __________    end = __________ (exclusive)
   ```

4. **Choose the date range carefully.** Gold needs at least 201 *accepted* daily bars per ticker (see Part 3). Rough math: ~1.4–1.45 calendar days per trading day, so plan for **≥ 290 calendar days**. Example: `start = 2025-09-01`, `end = 2026-12-21` (exclusive). Verify the actual accepted count in Silver after the run — do not assume the date math.

5. Set the widgets for this run (keep them `no` for the demo flags):
   - Bronze: `catalog`, `schema`, `prefix`, `symbols`, `start`, `end`.
   - Silver: `catalog`, `schema`, `prefix`, `batch_id` (filled by the pipeline), `inject_bad_bar = no`, `run_storage_lab = no`.
   - Gold: `catalog`, `schema`, `prefix`.

6. Before wiring anything, note the current behavior you will preserve:
   - Bronze: insert-only MERGE on `(batch_id, source, symbol)`.
   - Silver: exact-duplicate collapse → baseline checks → conflict detection → quarantine `REPLACE WHERE batch_id = :batch` → MERGE into Silver → Delta `NOT NULL` + `CHECK (valid_ohlcv)` constraint.
   - Gold: monthly rollup + `CREATE OR REPLACE TABLE`, reconciles `observed_sessions` against the Silver count.

---

## Part 1 — Wire the pipeline (one runnable entry point)

You need **one entry point that runs Bronze → Silver → Gold in order**, using the same catalog/schema/prefix throughout, passing Bronze's `batch_id` to Silver automatically, and **not running downstream stages if an upstream stage fails**.

### Recommended: a Databricks Job with three notebook tasks

1. In the Databricks UI, create a **Job**. Add three tasks, each pointing at a notebook task:
   - Task 1: `01_bronze.py`
   - Task 2: `02_silver.py` (depends on Task 1)
   - Task 3: `03_gold.py` (depends on Task 2)
2. Draw the dependency arrows **Bronze → Silver → Gold** (task dependencies). With dependency-based execution, **a downstream task only runs if all of its upstream tasks succeed** — that is exactly the "no downstream on upstream failure" behavior. Do not use `run_if` overrides that would skip dependencies.
3. Pass the shared configuration as **job parameters** (e.g. `catalog`, `schema`, `prefix`, `symbols`, `start`, `end`) and map them onto each task's notebook parameters. The same values feed all three tasks, which satisfies "same catalog, schema, and prefix throughout".
4. **Pass `batch_id` automatically.** In Bronze, after the snapshot is written, publish it with the job task-value API:

   ```python
   # at the end of Bronze (inside the job context)
   dbutils.jobs.taskValues.set("batch_id", batch_id)
   ```

   In Silver, read it automatically instead of typing it:

   ```python
   # at the top of Silver, with a fallback to the widget for interactive runs
   batch_id = dbutils.jobs.taskValues.get("batch_id") or dbutils.widgets.get("batch_id").strip()
   ```

   This removes the manual copy-paste of the printed batch ID. If you run Silver interactively instead of via the job, the widget fallback keeps the lab workflow intact.
5. Verify the wiring by running the job: Bronze must write snapshots, Silver must process the same batch, Gold must rebuild both outputs.

> **Widget caveat (verify on your workspace):** the first cell of each notebook re-creates widgets with `dbutils.widgets.text(name, default)`. Confirm that re-running that cell does not reset a value you already entered (e.g. in an interactive run). If it does, make the widget creation conditional, e.g. create the widget only when it does not exist, before creating parameters from job values. Keep the job-passed values authoritative in the job context.

### Alternative: a driver notebook

If you prefer a driver notebook over a job, create one (e.g. `00_pipeline.py`) that:
- `%run`s `01_bronze.py` with the shared widgets (`catalog`, `schema`, `prefix`, `symbols`, `start`, `end`).
- Resolves the `batch_id` by reading the Bronze table for this run's `(symbols, start, end)` — e.g. the latest `fetched_at` among rows with matching `requested_from` / `requested_to_exclusive` — and passes it to Silver via a `batch_id` parameter on `%run` (or via a small shared cell).
- `%run`s `03_gold.py` with the same widgets.

Caveat: `%run` does not return a value, so the batch handoff cannot be done by return value — the driver must derive it from the published Bronze table (or you accept a manual paste). For a clean job-style result, prefer the job above.

### Why not "a list of notebooks to run by hand"
The homework explicitly rejects it. Use the job or the driver notebook; hand-running is fine for the replay step (Part 4) but not as the entry point.

---

## Part 2 — Extend Silver (the three new rules)

**Preserve exactly:** exact-duplicate collapse, the baseline row checks and their reasons, conflict handling, Delta constraints (`NOT NULL` + `CHECK valid_ohlcv`), the merge key, and per-batch quarantine replacement.

**Apply the checks in this order:** baseline checks → weekend check → fractional-volume check → conflict detection.

| Order | Check | Reject reason | Details |
| --- | --- | --- | --- |
| 1 | Baseline | `missing_or_unparseable_record`, `invalid_session_date`, `invalid_ohlcv` | Unchanged — malformed record, date outside `[requested_from, requested_to_exclusive)` or unparsable, or finite/OHLCV/sanity violation. |
| 2 | Weekend | `weekend_session` | An **otherwise valid** Yahoo 1d bar falling on a **Saturday or Sunday**. |
| 3 | Fractional volume | `fractional_volume` | An otherwise valid bar whose volume is nonnegative and finite (already required by baseline) **with a fractional part** — e.g. `1200.5`. Zero and whole-valued doubles like `1200.0` pass. Do **not** round. |
| 4 | Conflicts | `conflicting_bar_key` | Among the bars that survived steps 1–3: same `(source, symbol, bar_interval, bar_date)` with more than one valid version → every such row gets `conflicting_bar_key`. |

Rules that follow from the order:
- **One reason per rejected row** — the `.when` chain assigns the *first* matching reason; never a second. A weekend bar that was already invalid on a baseline reason gets the baseline reason, not `weekend_session`.
- **Zero-volume warning count is counted after conflict handling** — i.e. count the accepted rows (no reject reason) with `volume == 0`, then report the count. Report it even when it is zero.

### How to implement it (sketch, not applied)

Keep the existing `valid` expression for baseline. Then add, in the same `.when` chain, after the baseline conditions:

```python
# same .when chain, after the baseline conditions:
# .when(F.expr("dayofweek(bar_date) IN (1, 7)"), F.lit("weekend_session"))
# .when(F.expr("volume != floor(volume)"), F.lit("fractional_volume"))
```

- Weekend: `dayofweek(bar_date) IN (1, 7)` (Sunday, Saturday). The `__DQ_TEST__` probe is gone for this run (`inject_bad_bar = no`), so do not worry about its interactions.
- Fractional volume: `volume != floor(volume)`. Whole values (`0.0`, `1200.0`) pass; `1200.5` is rejected. Baseline already guarantees `volume >= 0` and finite.
- Then the **existing** conflict block: `valid_versions` = count of rows with no reject reason per key; any row with `reject_reason IS NULL AND valid_versions > 1` becomes `conflicting_bar_key`.
- Then the **new warning count**, printed for the selected batch:

```python
accepted = classified.where("reject_reason IS NULL")
zero_volume_count = accepted.where("volume = 0").count()
print(f"zero_volume warnings: {zero_volume_count}")
```

Zero-volume bars stay in `<prefix>_silver` and count as sessions in Gold (no Gold change needed — Gold counts accepted bars).

### What to verify in Silver
- Accepted rows per ticker (from `accepted`).
- Quarantine counts by reason for the batch (`rejected.groupBy("reject_reason").count()`).
- The printed zero-volume warning count.
- No `__DQ_TEST__` rows in Silver (because `inject_bad_bar = no`).

---

## Part 3 — Extend Gold (monthly rollup + crossovers)

**Keep** the monthly rollup exactly as-is (same columns, same `CREATE OR REPLACE TABLE`, same reconciliation assertion).

**Add** the crossover table `<prefix>_gold_crossovers`, published even when it is empty.

### Crossover definition (exactly as graded)

- Partition by `(source, symbol, bar_interval)`, order by `bar_date`.
- `sma_50` = arithmetic mean of `close` over the last **50 accepted daily bars including the current bar** (observed sessions, not calendar days).
- `sma_200` = the same over **200** bars.
- Do **not** fill missing dates or use a partial window — first 49 bars have no `sma_50`, first 199 bars have no `sma_200`.
- Compare each session with the **previous observed session** in the same series. Both sessions must have both averages (the 200th bar is the first with a full `sma_200`; the 201st is the first that can signal).
- `golden_cross`: previous `sma_50 <=` previous `sma_200` **and** current `sma_50 >` current `sma_200`.
- `death_cross`: previous `sma_50 >=` previous `sma_200` **and** current `sma_50 <` current `sma_200`.
- Equality on the current session never signals (strict `>` / `<`). Staying strictly on the same side does not emit another event (the comparison is against the immediately previous session).

### Implementation sketch (guidance, not applied)

```sql
WITH series AS (
  SELECT
    source, symbol, bar_interval, bar_date, close,
    AVG(close) OVER (
      PARTITION BY source, symbol, bar_interval
      ORDER BY bar_date
      ROWS BETWEEN 49 PRECEDING AND CURRENT ROW
    ) AS sma_50,
    AVG(close) OVER (
      PARTITION BY source, symbol, bar_interval
      ORDER BY bar_date
      ROWS BETWEEN 199 PRECEDING AND CURRENT ROW
    ) AS sma_200
  FROM <prefix>_silver
),
with_lag AS (
  SELECT
    *,
    LAG(sma_50)  OVER w AS prev_sma_50,
    LAG(sma_200) OVER w AS prev_sma_200
  FROM series
  WINDOW w AS (PARTITION BY source, symbol, bar_interval ORDER BY bar_date)
)
SELECT
  source, symbol, bar_interval, bar_date, sma_50, sma_200,
  CASE
    WHEN prev_sma_50 <= prev_sma_200 AND sma_50 >  sma_200 THEN 'golden_cross'
    WHEN prev_sma_50 >= prev_sma_200 AND sma_50 <  sma_200 THEN 'death_cross'
  END AS signal_type
FROM with_lag
WHERE signal_type IS NOT NULL
```

Notes:
- Use `ROWS BETWEEN 49 PRECEDING AND CURRENT ROW` / `ROWS BETWEEN 199 PRECEDING AND CURRENT ROW` (not `RANGE`) — you need *bar counts*, not day ranges.
- NULL averages on either session make the comparison NULL, so no event fires — which is exactly the "require both averages on both sessions" rule. The first full `sma_200` is bar 200; the first possible signal is bar 201.
- `CREATE OR REPLACE TABLE <prefix>_gold_crossovers USING DELTA AS (...)` publishes one row per event even when zero rows are produced (the table is still created with the schema).
- Reruns with unchanged Silver produce identical rows (`CREATE OR REPLACE` + deterministic SQL).
- Publish schema: `source STRING, symbol STRING, bar_interval STRING, bar_date DATE, sma_50 DOUBLE, sma_200 DOUBLE, signal_type STRING`.

---

## Part 4 — Run and verify

### 4.1 Run the pipeline entry point

1. Use a **fresh prefix** in a writable Unity Catalog schema. Run the job (or the driver notebook).
2. Record everything for `evidence.md`:
   - symbols, start, exclusive end, catalog, schema, prefix, Bronze `batch_id`, compute, yfinance version, and any other run parameters.
   - Confirm `inject_bad_bar = no` and `run_storage_lab = no` for this run.

### 4.2 Verify Bronze
- Show the snapshots written for the batch: `SELECT symbol, requested_from, requested_to_exclusive FROM <prefix>_bronze WHERE batch_id = '<batch_id>'`.
- Confirm the `batch_id` printed by Bronze is the same ID Silver processed.

### 4.3 Verify Silver
From the published `<prefix>_silver` table:
- Accepted daily bar count per ticker.
- Sample dates and volumes (`ORDER BY symbol, bar_date LIMIT 10` or similar).
- Quarantine counts by reason for the batch: `SELECT reject_reason, COUNT(*) FROM <prefix>_quarantine WHERE batch_id = '<batch_id>' GROUP BY reject_reason` (or "no rejects").
- The zero-volume warning count printed by Silver.

### 4.4 Verify Gold monthly rollup
Pick one ticker and month. Compare the published monthly row (`observed_sessions`, `total_volume`) against the count and sum of the matching rows in `<prefix>_silver`:

```sql
SELECT symbol, date_trunc('month', bar_date) AS m,
       COUNT(*) AS silver_sessions, SUM(volume) AS silver_volume
FROM <prefix>_silver
WHERE symbol = '<ticker>'
GROUP BY symbol, m;
```

### 4.5 Verify crossovers
- Query `<prefix>_gold_crossovers` — show the events or an empty result.
- For each signal type present, show a reproducible example with previous and current SMA values (query the series with `sma_50`, `sma_200`, `prev_sma_50`, `prev_sma_200` for the event row).
- Show that **warm-up rows** (bars 1–200) and **consecutive sessions strictly on the same side** do not emit events — filter the series by signal presence and by side (`sma_50 - sma_200 > 0` vs `< 0`) and show the expected zero rows.
- **If the live run does not cover a case, exercise the same Gold calculation with inline Spark data** (separate from the live tables): build a small DataFrame of ~210 rows, run the same windowed SQL, and show golden/death/warm-up behavior on that data.

### 4.6 Replay
- Rerun Silver with the **saved** `batch_id` (widget) — this replays Bronze's snapshot **without** refetching Yahoo.
- Rerun Gold.
- Compare before/after: Silver and batch quarantine row counts, monthly Gold metrics, crossover rows.
- Confirm **no duplicate bar keys** in Silver after replay (`GROUP BY key HAVING COUNT(*) > 1` returns nothing).

### 4.7 Inline Spark checks (keep separate from live tables)
If the live run does not exercise the new rules, demonstrate them with rows you construct inline and the **same validation logic**:
- A weekend bar with fractional volume → only `weekend_session` (not `fractional_volume`).
- A weekday bar with fractional volume → `fractional_volume`.
- An accepted zero-volume bar → contributes one session and zero volume to the rollup (and the zero-volume warning count includes it).

Do these in a scratch notebook/cell, not in `<prefix>_silver`.

---

## Part 5 — Draw the lake flow

The diagram must show:
- Yahoo Finance → the published Bronze table (snapshots) → the published Silver table.
- The **batch_id handoff** (Bronze → Silver), plus Gold reading Silver.
- The **three Silver checks in the order they run** (baseline → weekend → fractional), with conflict handling after them.
- Where the **warning** is reported (zero-volume count), and that a warned bar still reaches Gold.
- Where **rejected bars go**, with their reason and batch_id (→ Quarantine).
- A trace of a **rejected weekend bar** and an **accepted zero-volume bar**, with inline-check examples labeled as such.

A Mermaid sketch you can adapt (renderable on GitHub / in Markdown; `prefix` stands for your lab prefix):

```mermaid
flowchart LR
    YF["Yahoo Finance<br/>yfinance daily 1d bars"] -->|"batch_id + payloads"| B[("Bronze<br/>prefix_bronze")]
    B -->|"batch_id handoff<br/>taskValues / %run parameter"| S["Silver"]
    S -->|"accepted bars<br/>zero_volume warning reported"| SV[("Silver<br/>prefix_silver")]
    S -->|"rejects: reason + batch_id"| Q[("Quarantine<br/>prefix_quarantine")]
    SV -->|"monthly rollup"| GM[("Gold monthly<br/>prefix_gold_monthly")]
    SV -->|"SMA 50 / 200 per series"| GC[("Gold crossovers<br/>prefix_gold_crossovers")]
```

And the Silver detail (three checks in order, then conflict, then routing):

```mermaid
flowchart TD
    R["Raw snapshot bars"] --> D["Collapse exact duplicates"]
    D --> B1["Baseline: missing record / invalid date / invalid OHLCV"]
    B1 --> W["Weekend check<br/>Sat/Sun → weekend_session"]
    W --> F["Fractional-volume check<br/>non-integer volume → fractional_volume"]
    F --> C["Conflict check<br/>same key, >1 valid version → conflicting_bar_key"]
    C -->|"accepted"| A["Accepted bars"]
    C -->|"rejected"| Q["Quarantine<br/>reason + batch_id"]
    A --> W2["Zero-volume warning count"]
    W2 --> SV[("Silver")]
```

Trace both example bars explicitly in the diagram:
- **Rejected weekend bar** (inline-check example, labeled as such): enters Bronze → fails baseline? (no) → weekend check → `weekend_session` → quarantine with `batch_id` → Gold never sees it.
- **Accepted zero-volume bar**: enters Bronze → passes baseline → weekend/fractional pass → not in a conflict → Silver → counts as one session in the monthly rollup → warning count includes it → Gold monthly and Gold crossovers both see it.

Export the diagram as `lake-flow.md` / `.png` / `.svg` / `.pdf` (Mermaid → PNG/SVG via your renderer of choice). If you submit a Markdown file, include the renderable Mermaid.

---

## Submit checklist

- [ ] `01_bronze.py`, `02_silver.py`, `03_gold.py` — full Databricks source notebooks, including local dependencies (`fetch_yahoo.py`).
- [ ] A runnable Databricks job definition **or** driver notebook, with setup and launch instructions.
- [ ] `evidence.md` — run settings, job/task or notebook output, published table checks, replay comparison, and inline-check results (plus any files needed to rerun the checks and any screenshots you link to).
- [ ] `lake-flow.md` (with renderable Mermaid) or `.png` / `.svg` / `.pdf`.

### Evidence template (for `evidence.md`)

```text
Run settings:  catalog, schema, prefix, symbols, start, end (exclusive), compute, yfinance version, inject_bad_bar/run_storage_lab
Bronze:        batch_id, snapshot count, table output
Silver:        batch_id processed, accepted count per ticker, sample rows, quarantine counts by reason, zero-volume warning count
Gold monthly:  one ticker+month: observed_sessions / total_volume vs Silver rows
Crossovers:    events (or empty), one reproducible example per signal type with prev/current SMA, warm-up/same-side behavior
Replay:        Silver/quarantine counts before/after, monthly metrics before/after, crossover rows before/after, no duplicate bar keys
Inline checks: weekend+fractional → weekend_session; weekday+fractional → fractional_volume; zero-volume bar → 1 session + 0 volume
```

---

## Quick reference — expected table names

| Stage | Table |
| --- | --- |
| Bronze | `<prefix>_bronze` |
| Silver | `<prefix>_silver` |
| Quarantine | `<prefix>_quarantine` |
| Gold | `<prefix>_gold_monthly` |
| Gold | `<prefix>_gold_crossovers` |

*Guide only — no repository files were modified to create this.*
