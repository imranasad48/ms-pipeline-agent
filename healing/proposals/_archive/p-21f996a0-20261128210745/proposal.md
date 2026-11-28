# Proposal p-21f996a0-20261128210745

**Verdict: READY_FOR_APPROVAL**

- Incident: `inc_21f996a0f4dc709b`  (critical)  `duplicates.key:order_id+line_no`
- Pipeline: `delivery_performance`   Source: `crm_sales_orders_csv`   Business date: 2026-11-10
- Affected files: crm/sales_orders_2026-11-10.csv
- Agent decision: FIX  (attempts: 1)


## Diagnosis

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

## Proposed change

```diff
--- live/dags/delivery_performance/pipeline.py
+++ staged/dags/delivery_performance/pipeline.py
@@ -141,8 +141,21 @@
         per_file[os.path.basename(f)] = len(df)
         frames.append(df)
     raw = pd.concat(frames, ignore_index=True)
+    # duplicates: the CRM export can re-emit identical line rows. Drop only EXACT
+    # copies (all source columns equal); a key repeated with different content is
+    # a genuine conflict and must fail loudly rather than be guessed at.
+    data_cols = [c for c in raw.columns if c != "source_file"]
+    n_before = len(raw)
+    raw = raw.drop_duplicates(subset=data_cols, keep="first").reset_index(drop=True)
+    exact_dupes_dropped = n_before - len(raw)
+    for key in (["order_line_id"], ["order_id", "line_no"]):
+        conflict = raw[raw.duplicated(subset=key, keep=False)]
+        if not conflict.empty:
+            raise ValueError(f"conflicting CRM rows share key {key} with different content: "
+                             f"{conflict[key].drop_duplicates().head(5).values.tolist()}")
     raw.to_pickle(_stage("orders_raw"))
-    stats = {"files": len(per_file), "rows": len(raw), "orders": raw["order_id"].nunique()}
+    stats = {"files": len(per_file), "rows": len(raw), "orders": raw["order_id"].nunique(),
+             "exact_duplicate_rows_dropped": exact_dupes_dropped}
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

Approve:  `python -m healing apply p-21f996a0-20261128210745`
Decline:  `python -m healing reject p-21f996a0-20261128210745 --reason "..."`
