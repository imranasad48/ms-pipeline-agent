# inc_4fc2d1869edb08ba — delivery_performance — duplicates.key:order_line_id (2026-11-11)

## Root cause
`crm/sales_orders_2026-11-11.csv` has the 3 lines of order SO-20261111-0053 (L1, L2, L3)
twice. Lines 128-130 appear again, byte-for-byte, as lines 131-133 at the end of the file.
Every field is the same, including price, quantity and timestamps. That looks like an
export or append glitch (a block written twice), not a new or changed order.

## Evidence
- Incident: 3 duplicate order_line_id keys with 3 extra copies, all in SO-20261111-0053. The
  same-day incident on order_id+line_no shows the same thing.
- Baseline: `line_count_reconciles` FAILED. The CRM row count includes the copies, but
  line_count counts distinct order_line_id values. The control run without this file
  passes this check.
- Hidden damage: `order_total_reconciles` passed only because both sides were inflated by
  the duplicated line totals. Without the fix, the warehouse order_total for SO-20261111-0053
  would be doubled (~350,733 PKR overstated).

## Classification: FIX
Duplicate rows are a plumbing defect. The meaning of the data is unchanged and no business
decision is needed to throw away an identical copy.

## Change (dags/delivery_performance/pipeline.py, extract_orders)
- After concatenating the CRM files, drop rows that are exact duplicates across all CRM
  columns (source_file is ignored), keeping the first. The number dropped is logged and
  saved in orders_stats as `exact_duplicate_lines_dropped`.
- Safety guard: if an order_line_id still repeats with DIFFERENT content, the step raises
  instead of guessing. Conflicting versions of a line still need a human.
- No validation checks were changed. Manifest unchanged (the contract is the same).

## Self-test (attempt 1)
All steps through load pass. line_count_reconciles now passes. The only remaining failures
are `event_orders_exist_in_crm`, `all_events_accounted` and therefore `step:validate`.
These are the declared scope artifacts (partial data slice) and match the control run.
