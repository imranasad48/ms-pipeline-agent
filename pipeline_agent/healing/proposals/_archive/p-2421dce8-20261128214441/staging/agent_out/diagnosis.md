# Incident inc_2421dce86a13d3f9 — crm_sales_orders, 2026-11-11

## Root cause
`crm/sales_orders_2026-11-11.csv` contains the 3 lines of order **SO-20261111-0053** twice
(file lines 128–130 repeated verbatim as 131–133). Every column is byte-identical, which points to
a batch being re-sent or appended twice upstream. The unpatched `load` step crashed with
`UNIQUE constraint failed: sales_orders__new.order_line_id`. This also accounts for the same-day
incident `duplicates.key:order_line_id`.

## Classification: FIX
The copies are exact, so the data means the same thing with or without them. This is not a
conflicting record (no different quantity, price or status) and not a business event. Removing
the extra copies loses no information.

## Change (dags/crm_sales_orders/pipeline.py, `extract`)
- Within each file, drop rows that are exact duplicates across **all** source columns, keeping
  the first copy.
- Log how many rows were dropped per file, and store the counts in extract stats
  (`exact_duplicates_dropped`).
- Rows that share a key but differ in any column are **not** dropped. They still fail the
  PRIMARY KEY constraint and the `pk_unique_order_line_id` / `unique_order_id_line_no` checks,
  so real conflicts still reach a human.
- No validation checks were changed. The manifest is unchanged because the contract is the same.

## Self-test
extract, transform, load and validate all pass, as do all 15 validate checks (attempt 1).

## Recommendation
Ask the CRM export owner why the order was emitted twice, in case it happens again.
