# Proposal p-d77dad72-20261128211035

**Verdict: READY_FOR_APPROVAL**

- Incident: `inc_d77dad72f25bf554`  (critical)  `duplicates.key:order_line_id`
- Pipeline: `delivery_performance`   Source: `crm_sales_orders_csv`   Business date: 2026-11-10
- Affected files: crm/sales_orders_2026-11-10.csv
- Agent decision: FIX  (attempts: 1)


## Diagnosis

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

## Proposed change

```diff
--- live/dags/delivery_performance/pipeline.py
+++ staged/dags/delivery_performance/pipeline.py
@@ -137,6 +137,17 @@
         missing = set(CRM_SCHEMA) - set(df.columns)
         if missing:
             raise ValueError(f"{os.path.basename(f)} missing columns: {sorted(missing)}")
+        # duplicates: drop exact re-emitted copies of a line (every field identical);
+        # a repeated order_line_id with DIFFERENT content is ambiguous -> fail loudly.
+        n_before = len(df)
+        df = df.drop_duplicates(keep="first").reset_index(drop=True)
+        if len(df) != n_before:
+            print(f"[extract_orders] {os.path.basename(f)}: dropped "
+                  f"{n_before - len(df)} exact duplicate line(s)")
+        conflicting = df["order_line_id"][df["order_line_id"].duplicated()].unique()
+        if len(conflicting):
+            raise ValueError(f"{os.path.basename(f)}: order_line_id repeated with differing "
+                             f"content: {sorted(conflicting)[:5]}")
         df["source_file"] = os.path.basename(f)
         per_file[os.path.basename(f)] = len(df)
         frames.append(df)
```

## Validation (deterministic, same case data, before vs after)

| check | before | after | note |
|---|---|---|---|
| detect:crm_sales_orders_csv:duplicates.row | fail | fail | source file still dirty (expected: code-only fix) |
| step:validate | fail | fail | scope artifact (also fails without the incident's files) |
| validate:all_events_accounted | fail | fail | scope artifact (also fails without the incident's files) |
| validate:event_orders_exist_in_crm | fail | fail | scope artifact (also fails without the incident's files) |
| validate:line_count_reconciles | fail | pass | TARGET |
| _20 other checks_ | | pass | _unchanged or newly passing; full list in validation.json_ |

Targets: validate:line_count_reconciles  |  regressions: none  |  unmasked failures: none

_Scope note: the case runs on one business date's files with other incidents' files removed. Checks that also fail on a control run without this incident's files are marked 'scope artifact' and do not block approval._

## Decision

Approve:  `python -m healing apply p-d77dad72-20261128211035`
Decline:  `python -m healing reject p-d77dad72-20261128211035 --reason "..."`
