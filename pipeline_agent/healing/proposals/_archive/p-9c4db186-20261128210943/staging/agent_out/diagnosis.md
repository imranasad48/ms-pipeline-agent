# inc_9c4db186a19bcdd8 — crm_sales_orders, 2026-11-10 — duplicates.key:order_line_id

## Root cause
`crm/sales_orders_2026-11-10.csv` has 123 data rows. The last 3 (lines 122-124) are byte-for-byte copies of
lines 119-121: order SO-20261110-0051, lines L1-L3. Every column matches, including timestamps, quantities,
prices and totals. The export emitted that order twice. The load step builds the table with
`order_line_id` as PRIMARY KEY, so the copies made it fail with
`IntegrityError: UNIQUE constraint failed`. This one defect also raised the sibling incident
`duplicates.key:order_id+line_no` (inc_64f6f296be84c506).

## Classification: FIX
This is a plumbing defect (duplicate rows), not a business event. The copies are identical in every field,
so they carry no new information. Dropping them does not change what the data means and does not hide a
signal. If a key had appeared with different content (a real conflict), that would be ambiguous and need a
human; this case has no such rows.

## Change
- `dags/crm_sales_orders/pipeline.py` `extract()`: for each file, drops exact full-row duplicates
  (`drop_duplicates(keep="first")`) before lineage tagging. The number dropped is logged and recorded in
  extract stats (`exact_duplicates_dropped`). Rows that share a key but differ in content are NOT dropped.
  They still fail the PK constraint and the `pk_unique_order_line_id` / `unique_order_id_line_no` checks.
  No validation checks were changed. Clean files behave exactly as before.
- `manifests/crm_sales_orders.yaml`: the extract step description now mentions the de-duplication.
  version 1 -> 2, plus a `change_log` entry. Row counts now count distinct rows.

## Self-test
Attempt 1: all steps and all 15 validate checks pass, with 120 distinct rows loaded.
(The control's row_count scope artifacts also pass here.)
