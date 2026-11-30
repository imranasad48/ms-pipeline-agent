# Proposal p-64f6f296-20261128210855

**Verdict: READY_FOR_APPROVAL**

- Incident: `inc_64f6f296be84c506`  (critical)  `duplicates.key:order_id+line_no`
- Pipeline: `crm_sales_orders`   Source: `crm_sales_orders_csv`   Business date: 2026-11-10
- Affected files: crm/sales_orders_2026-11-10.csv
- Agent decision: FIX  (attempts: 1)


## Diagnosis

# Incident inc_64f6f296be84c506 — crm_sales_orders, 2026-11-10

## Root cause
`crm/sales_orders_2026-11-10.csv` has 123 data rows. The last 3 (file lines 122–124) are
**exact, byte-identical copies** of order SO-20261110-0051, lines L1–L3 (file lines 119–121).
Every column matches, including order_datetime, prices and totals. That's a re-emitted
batch (the same order lines written twice by the upstream export), not three new order lines.

## Evidence
- Detection: `duplicates.key:order_id+line_no` and `duplicates.key:order_line_id` each report 3 duplicate keys, all for SO-20261110-0051.
- Baseline: load failed with `UNIQUE constraint failed: sales_orders__new.order_line_id`.
- Raw file: lines 122–124 are identical to lines 119–121.

## Classification: FIX
The data's meaning doesn't change. Dropping an exact copy loses no information, and no
business decision is needed. The copies are a delivery/plumbing defect.

## Change (dags/crm_sales_orders/pipeline.py, `extract`)
- Within each file, drop rows that are exact full-row duplicates (keep the first copy) before staging.
- Log each drop and record it in extract stats as `exact_duplicates_dropped`, so it can be audited.
- Rows that share order_line_id or (order_id, line_no) but **differ** in any field are NOT
  deduplicated. They still fail the load PK and the `pk_unique_order_line_id` /
  `unique_order_id_line_no` checks and need a human.
- No validation checks were changed. The manifest didn't change because the contract is the same.

## Self-test
Passed on attempt 1: all 4 steps and all 15 validate checks (120 rows loaded).

## Proposed change

```diff
--- live/dags/crm_sales_orders/pipeline.py
+++ staged/dags/crm_sales_orders/pipeline.py
@@ -86,18 +86,28 @@
     files = source_files()
     if not files:
         raise FileNotFoundError(f"No files match {FILE_PATTERN} under {data_root()}")
-    frames, per_file = [], {}
+    frames, per_file, dupes_dropped = [], {}, {}
     for f in files:
         df = pd.read_csv(f, dtype=str, keep_default_na=False, na_values=[""])
         missing = set(EXPECTED_SCHEMA) - set(df.columns)
         if missing:
             raise ValueError(f"{os.path.basename(f)} missing columns: {sorted(missing)}")
+        # Drop exact, full-row re-emissions within a file (e.g. a batch of order
+        # lines written twice). Rows that share a key but differ in content are
+        # NOT dropped here: they still fail the PK / uniqueness checks downstream.
+        n_before = len(df)
+        df = df.drop_duplicates(keep="first").reset_index(drop=True)
+        n_dupes = n_before - len(df)
+        if n_dupes:
+            print(f"[extract] {os.path.basename(f)}: dropped {n_dupes} exact duplicate rows")
+            dupes_dropped[os.path.basename(f)] = n_dupes
         df["source_file"] = os.path.basename(f)
         per_file[os.path.basename(f)] = len(df)
         frames.append(df)
     raw = pd.concat(frames, ignore_index=True)
     raw.to_pickle(_stage_path("extracted"))
-    stats = {"files": len(files), "rows": len(raw), "per_file": per_file}
+    stats = {"files": len(files), "rows": len(raw), "per_file": per_file,
+             "exact_duplicates_dropped": dupes_dropped}
     pd.to_pickle(stats, _stage_path("extract_stats"))
     print(f"[extract] {stats['files']} files, {stats['rows']} rows")
     return {"files": stats["files"], "rows": stats["rows"]}
```

## Validation (deterministic, same case data, before vs after)

| check | before | after | note |
|---|---|---|---|
| detect:crm_sales_orders_csv:duplicates.key:order_id+line_no | fail | fail | source file still dirty (expected: code-only fix) |
| detect:crm_sales_orders_csv:duplicates.key:order_line_id | fail | fail | source file still dirty (expected: code-only fix) |
| step:load | fail | pass | TARGET |
| _19 other checks_ | | pass | _unchanged or newly passing; full list in validation.json_ |

Targets: step:load  |  regressions: none  |  unmasked failures: none

_Scope note: the case runs on one business date's files with other incidents' files removed. Checks that also fail on a control run without this incident's files are marked 'scope artifact' and do not block approval._

## Decision

Approve:  `python -m healing apply p-64f6f296-20261128210855`
Decline:  `python -m healing reject p-64f6f296-20261128210855 --reason "..."`
