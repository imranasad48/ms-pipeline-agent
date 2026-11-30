# Proposal p-1db672d8-20261128214353

**Verdict: READY_FOR_APPROVAL**

- Incident: `inc_1db672d8278b6823`  (critical)  `duplicates.key:order_line_id`
- Pipeline: `crm_sales_orders`   Source: `crm_sales_orders_csv`   Business date: 2026-11-11
- Affected files: crm/sales_orders_2026-11-11.csv
- Agent decision: FIX  (attempts: 1)


## Diagnosis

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

## Proposed change

```diff
--- live/dags/crm_sales_orders/pipeline.py
+++ staged/dags/crm_sales_orders/pipeline.py
@@ -86,18 +86,26 @@
     files = source_files()
     if not files:
         raise FileNotFoundError(f"No files match {FILE_PATTERN} under {data_root()}")
-    frames, per_file = [], {}
+    frames, per_file, dup_dropped = [], {}, {}
     for f in files:
         df = pd.read_csv(f, dtype=str, keep_default_na=False, na_values=[""])
         missing = set(EXPECTED_SCHEMA) - set(df.columns)
         if missing:
             raise ValueError(f"{os.path.basename(f)} missing columns: {sorted(missing)}")
+        # Drop exact full-row duplicates (re-sent/double-exported lines). Rows that
+        # share a key but differ in content are NOT dropped and still fail the PK.
+        before = len(df)
+        df = df.drop_duplicates(keep="first").reset_index(drop=True)
+        if len(df) != before:
+            dup_dropped[os.path.basename(f)] = before - len(df)
+            print(f"[extract] {os.path.basename(f)}: dropped {before - len(df)} exact duplicate rows")
         df["source_file"] = os.path.basename(f)
         per_file[os.path.basename(f)] = len(df)
         frames.append(df)
     raw = pd.concat(frames, ignore_index=True)
     raw.to_pickle(_stage_path("extracted"))
-    stats = {"files": len(files), "rows": len(raw), "per_file": per_file}
+    stats = {"files": len(files), "rows": len(raw), "per_file": per_file,
+             "exact_duplicates_dropped": dup_dropped}
     pd.to_pickle(stats, _stage_path("extract_stats"))
     print(f"[extract] {stats['files']} files, {stats['rows']} rows")
     return {"files": stats["files"], "rows": stats["rows"]}
--- live/manifests/crm_sales_orders.yaml
+++ staged/manifests/crm_sales_orders.yaml
@@ -61,7 +61,7 @@
   - id: extract
     file: dags/crm_sales_orders/pipeline.py
     function: extract
-    description: "Read all crm/sales_orders_*.csv files as raw strings, verify required columns, tag each row with source_file, stage to pickle."
+    description: "Read all crm/sales_orders_*.csv files as raw strings, verify required columns, drop exact full-row duplicates within a file, tag each row with source_file, stage to pickle."
   - id: transform
     file: dags/crm_sales_orders/pipeline.py
     function: transform
@@ -143,4 +143,6 @@
   test_db: ./warehouse/test_build.db
   attempts_used: 1
   status: success
-version: 1
+version: 2
+change_log:
+  - "v2: extract drops exact full-row duplicate lines within a source file (re-sent order lines, inc_1db672d8278b6823); row_count checks compare against de-duplicated counts. Same-key rows with differing content still fail the PK."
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

Approve:  `python -m healing apply p-1db672d8-20261128214353`
Decline:  `python -m healing reject p-1db672d8-20261128214353 --reason "..."`
