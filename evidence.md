# Spark Homework 1 — Run evidence

## Run settings

| Setting | Value |
| --- | --- |
| Job | `Medallion_architecture_stock_lab` (job ID `500809132909087`) |
| Run ID | `934195279101566` |
| Workspace | `dbc-b0f60221-4781.cloud.databricks.com` |
| Catalog | `workspace` |
| Schema | `default` |
| Prefix | `hw1_stock_lab` |
| Symbols | `AAPL,MSFT,NVDA` |
| Start (inclusive) | `2025-09-01` |
| End (exclusive) | `2026-12-28` |
| inject_bad_bar | `no` |
| run_storage_lab | `no` |
| Bronze batch_id | `b20d54a7993c3d27638c68c5f316a312fbad84f61ba9d6fccf86c2425d6a8fdc` |

Date range: 2025-09-01 → 2026-12-28 (exclusive), ≈ 16 months ≈ 340 trading days — comfortably more than the required 201 accepted daily bars per ticker.

## Pipeline wiring

One entry point — the job — with three notebook tasks and task dependencies
(`Task_1_Bronze` → `Task_2_Silver` → `Task_3_Gold`), all with `run_if = ALL_SUCCESS` so no
downstream stage runs if an upstream stage fails. Bronze publishes the batch_id via
`dbutils.jobs.taskValues.set("batch_id", ...)`; Silver receives it automatically as the
`batch_id` notebook parameter via the dynamic value reference `{{tasks.Task_1_Bronze.values.batch_id}}`.

Shared parameters (catalog, schema, prefix, symbols, start, end) are job-level parameters mapped onto
each task's `base_parameters` via `{{job.parameters.<name>}}`.

## Bronze

Wrote one snapshot per ticker for the batch (verified in `workspace.default.hw1_stock_lab_bronze`):

| Symbol | requested_from | requested_to_exclusive |
| --- | --- | --- |
| AAPL | 2025-09-01 | 2026-12-28 |
| MSFT | 2025-09-01 | 2026-12-28 |
| NVDA | 2025-09-01 | 2026-12-28 |

All three rows carry the same batch_id `b20d54a7993c3d27638c68c5f316a312fbad84f61ba9d6fccf86c2425d6a8fdc`.

## Silver

Silver processed the same batch_id (the job passed it via the dynamic value reference — no manual paste).
Accepted daily bars per ticker:

| Symbol | Accepted bars | First bar | Last bar | Total volume |
| --- | --- | --- | --- | --- |
| AAPL | 332 | 2025-09-02 | 2026-12-24 | 1.60459473E10 |
| MSFT | 332 | 2025-09-02 | 2026-12-24 | 9.9499945E9 |
| NVDA | 332 | 2025-09-02 | 2026-12-24 | 5.88501656E10 |

- Quarantine for this batch: **0 rejects** (empty result — the live run did not produce weekend,
  fractional-volume, or baseline rejects).
- zero_volume warnings: **0** (no accepted bar has volume = 0).
- No duplicate bar keys (`(source, symbol, bar_interval, bar_date)` count > 1 → empty result).

## Gold monthly rollup vs Silver

Picked ticker/month: **AAPL / 2026-12**

| Metric | Gold (published) | Silver (published) |
| --- | --- | --- |
| observed_sessions | 18 | 18 |
| total_volume | 7.784661E8 | 7.784661E8 |

The published monthly rollup reconciles exactly with the published Silver rows.

## Gold crossover events

The crossover table is published even when it has events — here it has **2 events**
(after the partial-window fix, only full-window SMAs produce events):

| Symbol | Signal | Date | Session # | prev sma_50 | prev sma_200 | sma_50 | sma_200 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| MSFT | golden_cross | 2026-08-31 | 251 | 430.6526 | 431.1756 | 433.2104 | 431.1687 |
| NVDA | death_cross | 2026-11-27 | 313 | 203.6544 | 202.8741 | 202.2774 | 202.6763 |

Reproducible examples (both use the full 50- and 200-session windows):

- **MSFT golden_cross** (2026-08-31): prev sma_50 (430.6526) ≤ prev sma_200 (431.1756) ✓, current
  sma_50 (433.2104) > current sma_200 (431.1687) ✓.
- **NVDA death_cross** (2026-11-27): prev sma_50 (203.6544) ≥ prev sma_200 (202.8741) ✓, current
  sma_50 (202.2774) < current sma_200 (202.6763) ✓.

No AAPL events — the full-window SMAs never flip the side for AAPL in this range.

Warm-up behavior: the first 49 bars have no sma_50 and the first 199 bars have no sma_200, so the
first possible event is session 201. The earliest events in this run are at sessions 251 and 313,
both well past the warm-up.

## Replay comparison (Silver + Gold re-run, no Yahoo refetch)

Re-ran Silver with the saved batch_id (`repair-run` on the `Task_2_Silver` task with
`rerun_dependent_tasks: true`), which re-ran Gold as well. Compared before/after:

| Metric | Before replay | After replay |
| --- | --- | --- |
| Silver rows | 996 | 996 |
| Quarantine rows (this batch) | 0 | 0 |
| Duplicate bar keys | 0 | 0 |
| Monthly rollup (AAPL 2026-12): sessions / volume | 18 / 7.784661E8 | 18 / 7.784661E8 |
| Crossover rows | 2 (MSFT golden_cross, NVDA death_cross) | 2 (same events) |

Replay is idempotent: Silver keeps one row per bar key, quarantine is replaced per batch, and
both Gold tables are rebuilt from the same Silver rows.

## Inline Spark checks (cases missing from the live run)

The live run produced no weekend, fractional-volume, or zero-volume bars, so the cases are
exercised with inline rows constructed in `04_inline_checks.py`, kept separate from the live
tables. The notebook ran successfully (job run `736916006698517`). The equivalent SQL checks:

**1. Weekend bar with fractional volume → `weekend_session` (only)**

| raw_date | day | volume | reject_reason |
| --- | --- | --- | --- |
| 2025-12-27 | Saturday | 1200.5 | `weekend_session` |

The weekend check fires before the fractional-volume check in the classification chain, so the
row gets exactly one reason — `weekend_session`, not `fractional_volume`.

**2. Weekday bar with fractional volume → `fractional_volume`**

| raw_date | day | volume | reject_reason |
| --- | --- | --- | --- |
| 2025-12-24 | Wednesday | 1200.5 | `fractional_volume` |

**3. Accepted zero-volume bar → 1 session, 0 volume in the rollup**

| raw_date | day | volume | reject_reason | observed_sessions | total_volume |
| --- | --- | --- | --- | --- | --- |
| 2025-12-25 | Thursday | 0.0 | (accepted) | 1 | 0.0 |

**4. Crossover warm-up / crossing behavior (synthetic 300-session series: 200 → 50 → 300 → 30)**

- Events before session 201: **0** (warm-up respected)
- Golden cross at session 230 (2026-04-18): prev sma_50 (170.00) ≤ prev sma_200 (170.75) ✓, current sma_50 (175.00) > current sma_200 (171.25) ✓
- Death cross at session 277 (2026-06-04): prev sma_50 (159.60) ≥ prev sma_200 (159.15) ✓, current sma_50 (154.20) < current sma_200 (158.30) ✓
- Consecutive sessions strictly on the same side (e.g. sessions 231–276, all on the golden side) emit no events.

## Re-run instructions

- **Job (recommended):** open the `Medallion_architecture_stock_lab` job and run it, or use
  `databricks jobs run-now 500809132909087`.
- **Replay:** `databricks jobs repair-run 934195279101566 --json @repair.json` with
  `{"rerun_tasks": ["Task_2_Silver"], "rerun_dependent_tasks": true, "latest_repair_id": <latest>}`.
- **Inline checks:** run `04_inline_checks.py` (see the notebook itself).

Files needed to rerun: `01_bronze.py`, `02_silver.py`, `03_gold.py`, `04_inline_checks.py`,
`fetch_yahoo.py`, `stock_lab_databricks.py`.
