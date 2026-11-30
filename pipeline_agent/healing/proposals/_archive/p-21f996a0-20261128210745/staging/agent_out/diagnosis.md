# inc_21f996a0f4dc709b — delivery_performance, 2026-11-10 — duplicates.key:order_id+line_no

## Root cause
`crm/sales_orders_2026-11-10.csv` has the three lines of order **SO-20261110-0051** twice.
Rows 122-124 match rows 119-121 exactly in every column (same order_line_id, line_no,
product, quantity, price, line_total and so on). The CRM export emitted the same lines
again. No new sales happened.

## Impact on the unpatched pipeline
- `line_count` uses `nunique(order_line_id)`, so it stays 3, but `total_quantity` and
  `order_total` are **summed over 6 rows and come out doubled** for that order
  (total is 540,069.22 when it should be 270,034.61).
- `order_total_reconciles` still passed because the raw-side sum was doubled as well, so
  the bad number got past that check.
- `line_count_reconciles` failed (sum of line_count is 3 lower than the raw row count).

## Classification: FIX
The repeated rows are exact copies. Nothing differs between the two versions, so this is
a duplicate delivery and dropping one copy does not change what the data means. It is
not a business event.

## Change (dags/delivery_performance/pipeline.py, extract_orders)
- After the CRM files are concatenated, drop **exact** duplicate rows (all source
  columns compared, `source_file` ignored).
- If any row still shares `order_line_id` or `(order_id, line_no)` with another row but
  has different content, the step **raises**. Picking one version would need a human.
- The count of dropped rows goes into the stats as `exact_duplicate_rows_dropped`.
- No validation check was changed. The manifest is unchanged because the contract is
  unchanged.

## Self-test (attempt 1)
All steps up to load pass, and line_count_reconciles now passes. The checks still failing
are `event_orders_exist_in_crm` and `all_events_accounted` (and therefore step:validate).
They fail the same way in the control run and are listed as scope artifacts of the
partial data slice, so they are not caused by this incident.
