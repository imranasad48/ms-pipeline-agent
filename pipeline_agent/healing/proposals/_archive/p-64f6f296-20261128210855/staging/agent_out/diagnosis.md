# Incident inc_64f6f296be84c506 — crm_sales_orders, 2026-11-10

## Root cause
`crm/sales_orders_2026-11-10.csv` has 123 data rows. The last 3 (file lines 122–124) are
**exact, byte-identical copies** of order SO-20261110-0051, lines L1–L3 (file lines 119–121).
Every column matches, including order_datetime, prices and totals. That's a re-emitted
batch (the same order lines written twice by the upstream export), not three new order lines.

## Evidence
- Detection: `duplicates.key:order_id+line_no` and `duplicates.key:order_line_id` each report 3 duplicate keys, all for SO-20261110-0051.
- Baseline: load failed with `UNIQUE constraint failed: sales_orders__new.order_line_id`.
- Raw file: lines 122–124 are identical to lines 119–121.

## Classification: FIX
The data's meaning doesn't change. Dropping an exact copy loses no information, and no
business decision is needed. The copies are a delivery/plumbing defect.

## Change (dags/crm_sales_orders/pipeline.py, `extract`)
- Within each file, drop rows that are exact full-row duplicates (keep the first copy) before staging.
- Log each drop and record it in extract stats as `exact_duplicates_dropped`, so it can be audited.
- Rows that share order_line_id or (order_id, line_no) but **differ** in any field are NOT
  deduplicated. They still fail the load PK and the `pk_unique_order_line_id` /
  `unique_order_id_line_no` checks and need a human.
- No validation checks were changed. The manifest didn't change because the contract is the same.

## Self-test
Passed on attempt 1: all 4 steps and all 15 validate checks (120 rows loaded).
