# Lake flow — Spark Homework 1

End-to-end flow from Yahoo Finance through Bronze, Silver, and Gold for the `hw1_stock_lab` prefix.

## Flow diagram

```mermaid
flowchart LR
  Y[Yahoo Finance<br/>AAPL, MSFT, NVDA<br/>daily bars] -->|fetch_yahoo.py<br/>one page per ticker| B[Bronze<br/><code>hw1_stock_lab_bronze</code>]
  B -->|batch_id published by Bronze<br/>taskValues.set&nbsp;→&nbsp;Silver job parameter<br/>{{tasks.Task_1_Bronze.values.batch_id}}| S[Silver<br/><code>hw1_stock_lab_silver</code><br/><code>hw1_stock_lab_quarantine</code>]
  S -->|accepted bars<br/>one row per key| GO[Gold<br/><code>hw1_stock_lab_gold_monthly</code>]
  S -->|rejected bars<br/>+ reject_reason + batch_id| Q[Quarantine<br/><code>hw1_stock_lab_quarantine</code>]
  S -->|accepted bars| X[Crossover events<br/><code>hw1_stock_lab_gold_crossovers</code>]
  GO -->|monthly rollup| G1[Gold monthly<br/>observed_sessions, total_volume,<br/>close_change_pct]
  X -->|SMA crossings| G2[Gold crossovers<br/>golden_cross / death_cross]
```

## Silver checks (applied in order)

```mermaid
flowchart TD
  R[Raw bars from Bronze batch] --> D[Collapse exact duplicates]
  D --> C1[1 · Baseline checks<br/>missing_or_unparseable_record<br/>invalid_session_date<br/>invalid_ohlcv]
  C1 --> C2[2 · Weekend check<br/>weekend_session]
  C2 --> C3[3 · Fractional-volume check<br/>fractional_volume]
  C3 --> C4[4 · Conflict handling<br/>conflicting_bar_key]
  C4 --> A[Accepted bars<br/>→ Gold]
  C4 --> Q[Rejected bars<br/>→ Quarantine<br/>reason + batch_id]
```

## Warning path

Zero-volume accepted bars are kept in Silver and count as sessions in Gold. Silver reports a
`zero_volume warnings: N` count for the selected batch, even when N is 0.

```mermaid
flowchart LR
  A[Accepted bar<br/>volume = 0] -->|kept| S[Silver]
  S -->|count as session| M[Gold monthly<br/>observed_sessions + 1, total_volume + 0]
  S -->|reported| W[zero_volume warnings: N]
```

## Rejected bar path

Rejected bars keep their original columns plus `raw_date`, `reject_reason`, and `batch_id`, and
replace this batch's rows in the quarantine table (`INSERT ... REPLACE WHERE batch_id = :batch`).
Quarantine does not feed either Gold output.

## Traced examples

**Rejected weekend bar** (inline check, 2025-12-27, Saturday, fractional volume 1200.5):
classified as `weekend_session` (the weekend check fires before the fractional-volume check, so
the row gets exactly one reason — `weekend_session`, not `fractional_volume`). It lands in
quarantine with `reject_reason = weekend_session` and the batch_id of the run.

**Accepted zero-volume bar** (inline check, 2025-12-25, Thursday, volume 0.0):
classified as accepted (no reject reason). It is kept in Silver and contributes one session and
zero volume to the Gold monthly rollup — verified with a small inline Spark check against the
same Gold logic (`observed_sessions = 1`, `total_volume = 0.0`).

Warm-up rows (first 49 bars have no `sma_50`, first 199 bars have no `sma_200`) and consecutive
sessions strictly on the same side emit no events — verified with an inline 300-session series
(golden cross at session 230, death cross at session 277, 0 events before session 201).
