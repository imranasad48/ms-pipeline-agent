# inc_d77dad72f25bf554 — delivery_performance, 2026-11-10 — duplicates.key:order_line_id

## Root cause
In `crm/sales_orders_2026-11-10.csv`, rows 122–124 repeat rows 119–121 exactly: order
SO-20261110-0051, lines L1–L3, with every field identical (same timestamp, quantities, prices,
line totals). This is a re-emitted or double-written export, not three new sales lines. The
related incident inc_21f996a0f4dc709b (order_id+line_no duplicates) has the same cause.

## Impact on the unpatched pipeline
- `line_count_reconciles` FAILED: the table's line_count uses nunique(order_line_id) = 3, but the
  raw row count includes the 3 extra copies.
- Silent error: SO-20261110-0051's `order_total` and `total_quantity` were **doubled**.
  `order_total_reconciles` still passed only because the CRM-side sum double-counted in the same way.

## Classification: FIX
The meaning of the data is unchanged: these are exact copies, so there is no conflicting
business information to choose between. This is a standard plumbing duplicate.

## Change (dags/delivery_performance/pipeline.py, `extract_orders`)
- After the column check for each CRM file, drop rows that are exact duplicates across all
  columns, and log how many were dropped.
- Safeguard: if an `order_line_id` still repeats after that (same key, different content), raise
  a ValueError instead of guessing which copy is right. That case needs a human.
- The manifest is unchanged and no validation checks were touched. Files with no duplicates
  behave exactly as before.

## Self-test (attempt 1)
All steps pass up to validate. `line_count_reconciles` now passes. The only failures left are
`event_orders_exist_in_crm` and `all_events_accounted`. Both fail the same way in the control
run, so they come from the partial data slice (scope_artifacts), not from this incident or the patch.
