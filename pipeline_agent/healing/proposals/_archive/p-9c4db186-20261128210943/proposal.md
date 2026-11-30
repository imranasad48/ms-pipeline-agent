# Proposal p-9c4db186-20261128210943

**Verdict: READY_FOR_APPROVAL**

- Incident: `inc_9c4db186a19bcdd8`  (critical)  `duplicates.key:order_line_id`
- Pipeline: `crm_sales_orders`   Source: `crm_sales_orders_csv`   Business date: 2026-11-10
- Affected files: crm/sales_orders_2026-11-10.csv
- Agent decision: FIX  (attempts: 1)


## Diagnosis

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

## Proposed change

```diff
--- live/dags/crm_sales_orders/pipeline.py
+++ staged/dags/crm_sales_orders/pipeline.py
@@ -86,18 +86,28 @@
     files = source_files()
     if not files:
         raise FileNotFoundError(f"No files match {FILE_PATTERN} under {data_root()}")
-    frames, per_file = [], {}
+    frames, per_file, dropped = [], {}, {}
     for f in files:
         df = pd.read_csv(f, dtype=str, keep_default_na=False, na_values=[""])
         missing = set(EXPECTED_SCHEMA) - set(df.columns)
         if missing:
             raise ValueError(f"{os.path.basename(f)} missing columns: {sorted(missing)}")
+        # Drop exact full-row duplicates (a re-emitted/double-exported line is the
+        # same fact, not a new one). Rows that share a key but differ in content are
+        # NOT dropped here; they still fail the PK constraint / unique checks.
+        n_raw = len(df)
+        df = df.drop_duplicates(keep="first").reset_index(drop=True)
+        dup_dropped = n_raw - len(df)
+        if dup_dropped:
+            print(f"[extract] {os.path.basename(f)}: dropped {dup_dropped} exact duplicate rows")
+        dropped[os.path.basename(f)] = dup_dropped
         df["source_file"] = os.path.basename(f)
         per_file[os.path.basename(f)] = len(df)
         frames.append(df)
     raw = pd.concat(frames, ignore_index=True)
     raw.to_pickle(_stage_path("extracted"))
-    stats = {"files": len(files), "rows": len(raw), "per_file": per_file}
+    stats = {"files": len(files), "rows": len(raw), "per_file": per_file,
+             "exact_duplicates_dropped": dropped}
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
+    description: "Read all crm/sales_orders_*.csv files as raw strings, verify required columns, drop exact full-row duplicates within each file, tag each row with source_file, stage to pickle."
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
+  - "v2: extract drops exact full-row duplicate lines within a source file (re-emitted export rows); row counts are of distinct rows. Same-key rows with differing content still fail the PK/unique checks."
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

Approve:  `python -m healing apply p-9c4db186-20261128210943`
Decline:  `python -m healing reject p-9c4db186-20261128210943 --reason "..."`
