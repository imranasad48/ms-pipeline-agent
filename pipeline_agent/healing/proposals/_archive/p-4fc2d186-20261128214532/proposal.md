# Proposal p-4fc2d186-20261128214532

**Verdict: READY_FOR_APPROVAL**

- Incident: `inc_4fc2d1869edb08ba`  (critical)  `duplicates.key:order_line_id`
- Pipeline: `delivery_performance`   Source: `crm_sales_orders_csv`   Business date: 2026-11-11
- Affected files: crm/sales_orders_2026-11-11.csv
- Agent decision: FIX  (attempts: 1)


## Diagnosis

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

## Proposed change

```diff
--- live/dags/delivery_performance/pipeline.py
+++ staged/dags/delivery_performance/pipeline.py
@@ -141,8 +141,22 @@
         per_file[os.path.basename(f)] = len(df)
         frames.append(df)
     raw = pd.concat(frames, ignore_index=True)
+    # duplicates: drop rows that are exact copies of another line (all CRM fields
+    # identical, e.g. a re-exported/appended block). A key that still repeats with
+    # DIFFERENT content is ambiguous -> fail loudly rather than guess.
+    content_cols = [c for c in raw.columns if c != "source_file"]
+    n_before = len(raw)
+    raw = raw.drop_duplicates(subset=content_cols, keep="first").reset_index(drop=True)
+    exact_dups = n_before - len(raw)
+    if exact_dups:
+        print(f"[extract_orders] dropped {exact_dups} exact duplicate order line(s)")
+    conflicting = raw.loc[raw["order_line_id"].duplicated(keep=False), "order_line_id"]
+    if not conflicting.empty:
+        raise ValueError(f"order_line_id repeated with conflicting content: "
+                         f"{sorted(conflicting.unique())[:10]}")
     raw.to_pickle(_stage("orders_raw"))
-    stats = {"files": len(per_file), "rows": len(raw), "orders": raw["order_id"].nunique()}
+    stats = {"files": len(per_file), "rows": len(raw), "orders": raw["order_id"].nunique(),
+             "exact_duplicate_lines_dropped": exact_dups}
     pd.to_pickle(stats, _stage("orders_stats"))
     print(f"[extract_orders] {stats}")
     return stats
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

Approve:  `python -m healing apply p-4fc2d186-20261128214532`
Decline:  `python -m healing reject p-4fc2d186-20261128214532 --reason "..."`
