# Incident inc_835dd8b21c86fa58 — delivery_performance, 2026-11-11

## What happened
In `crm/sales_orders_2026-11-11.csv`, order `SO-20261111-0053` has its three lines (L1–L3) twice
(rows 128–130 repeated as 131–133). The copies match the originals in every field: same
order_line_id, quantities, prices and line totals. That points to a re-emitted block in the CRM
export, not a second order.

## Impact on the unpatched pipeline
- `line_count_reconciles` FAILED: line_count uses nunique(order_line_id), so it gave 3 lines
  while the raw row count gave 6.
- `order_total_reconciles` still passed only because both sides counted the duplicate twice.
  The order total and quantity for SO-20261111-0053 were silently doubled in the warehouse
  (≈ 350,733 PKR too much).
- `event_orders_exist_in_crm` and `all_events_accounted` also fail in the control run. They
  are scope artifacts of the partial data slice, so they are not part of this incident.

## Classification: FIX
This is a data-plumbing defect: exact duplicate records. The data still means the same thing,
and dropping identical copies loses no information. No business judgement is needed.

## Change
In `dags/delivery_performance/pipeline.py`, `extract_orders` now drops **exact full-row
duplicates** (every column except `source_file`) before staging. It logs how many rows it
dropped and records that count in `orders_stats` (`exact_duplicate_rows_dropped`). Rows that
share a key but differ in content are deliberately kept, so the existing reconciliation checks
still catch real conflicts. No validation checks were changed. The manifest did not change.

## Self-test
`line_count_reconciles` and all other checks pass. The only failures are the two known scope
artifacts above.
