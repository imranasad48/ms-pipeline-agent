# Incident inc_1db672d8278b6823 — crm_sales_orders, 2026-11-11 — duplicates.key:order_line_id

## Root cause
`crm/sales_orders_2026-11-11.csv` has 132 data rows. The last 3 rows (file lines 131–133) are
exact, field-by-field copies of lines 128–130: order SO-20261111-0053, lines L1–L3, with the same
customer, timestamp, prices, totals and status. The order was re-sent or exported twice. The
unpatched `load` step hit `UNIQUE constraint failed: sales_orders__new.order_line_id`, so the
whole load failed. The same-day incident inc_2421dce86a13d3f9 (order_id+line_no) has the same cause.

## Classification: FIX
The copies are byte-identical and were appended in a block, so they carry no new business
meaning. A real second order would have its own order_id and line IDs. This is a plumbing
defect (duplicate delivery). Keeping the copies would overstate revenue for this order.

## Change
- `dags/crm_sales_orders/pipeline.py` `extract()`: drops exact full-row duplicates within each
  source file before tagging and counting. It logs how many rows were dropped and records the
  count in extract stats as `exact_duplicates_dropped`.
  Rows that share a key but differ in any field are **not** dropped. They still fail the PK, which
  is correct because a human needs to decide which version is right.
- `manifests/crm_sales_orders.yaml`: the version goes from 1 to 2, the change_log entry is added
  and the extract step description is updated. The row_count checks now compare against the
  de-duplicated row counts.
- No validation checks were weakened or removed.

## Self-test (attempt 1)
All 4 steps and all 15 validate checks pass: 129 rows loaded, 3 exact duplicates dropped.
