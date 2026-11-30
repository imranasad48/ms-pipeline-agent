# Proposal p-835dd8b2-20261128214630

**Verdict: READY_FOR_APPROVAL**

- Incident: `inc_835dd8b21c86fa58`  (critical)  `duplicates.key:order_id+line_no`
- Pipeline: `delivery_performance`   Source: `crm_sales_orders_csv`   Business date: 2026-11-11
- Affected files: crm/sales_orders_2026-11-11.csv
- Agent decision: FIX  (attempts: 1)


## Diagnosis

# Incident inc_835dd8b21c86fa58 — delivery_performance, 2026-11-11

## What happened
In `crm/sales_orders_2026-11-11.csv`, order `SO-20261111-0053` has its three lines (L1–L3) twice
(rows 128–130 repeated as 131–133). The copies match the originals in every field: same
order_line_id, quantities, prices and line totals. That points to a re-emitted block in the CRM
export, not a second order.

## Impact on the unpatched pipeline
- `line_count_reconciles` FAILED: line_count uses nunique(order_line_id), so it gave 3 lines
  while the raw row count gave 6.
- `order_total_reconciles` still passed only because both sides counted the duplicate twice.
  The order total and quantity for SO-20261111-0053 were silently doubled in the warehouse
  (≈ 350,733 PKR too much).
- `event_orders_exist_in_crm` and `all_events_accounted` also fail in the control run. They
  are scope artifacts of the partial data slice, so they are not part of this incident.

## Classification: FIX
This is a data-plumbing defect: exact duplicate records. The data still means the same thing,
and dropping identical copies loses no information. No business judgement is needed.

## Change
In `dags/delivery_performance/pipeline.py`, `extract_orders` now drops **exact full-row
duplicates** (every column except `source_file`) before staging. It logs how many rows it
dropped and records that count in `orders_stats` (`exact_duplicate_rows_dropped`). Rows that
share a key but differ in content are deliberately kept, so the existing reconciliation checks
still catch real conflicts. No validation checks were changed. The manifest did not change.

## Self-test
`line_count_reconciles` and all other checks pass. The only failures are the two known scope
artifacts above.

## Proposed change

```diff
--- live/dags/delivery_performance/pipeline.py
+++ staged/dags/delivery_performance/pipeline.py
@@ -141,8 +141,19 @@
         per_file[os.path.basename(f)] = len(df)
         frames.append(df)
     raw = pd.concat(frames, ignore_index=True)
+    # CRM exports occasionally re-emit identical line rows (same order_line_id and
+    # every field equal). Drop ONLY exact full-row duplicates (ignoring which file
+    # they came from); lines sharing a key but differing in content are kept so the
+    # downstream reconciliation checks still flag them.
+    n_before = len(raw)
+    content_cols = [c for c in raw.columns if c != "source_file"]
+    raw = raw.drop_duplicates(subset=content_cols, keep="first").reset_index(drop=True)
+    exact_dupes_dropped = n_before - len(raw)
+    if exact_dupes_dropped:
+        print(f"[extract_orders] dropped {exact_dupes_dropped} exact duplicate line rows")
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

Approve:  `python -m healing apply p-835dd8b2-20261128214630`
Decline:  `python -m healing reject p-835dd8b2-20261128214630 --reason "..."`
