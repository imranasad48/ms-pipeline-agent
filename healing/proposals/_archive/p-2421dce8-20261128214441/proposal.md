# Proposal p-2421dce8-20261128214441

**Verdict: READY_FOR_APPROVAL**

- Incident: `inc_2421dce86a13d3f9`  (critical)  `duplicates.key:order_id+line_no`
- Pipeline: `crm_sales_orders`   Source: `crm_sales_orders_csv`   Business date: 2026-11-11
- Affected files: crm/sales_orders_2026-11-11.csv
- Agent decision: FIX  (attempts: 1)


## Diagnosis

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

## Proposed change

```diff
--- live/dags/crm_sales_orders/pipeline.py
+++ staged/dags/crm_sales_orders/pipeline.py
@@ -86,18 +86,27 @@
     files = source_files()
     if not files:
         raise FileNotFoundError(f"No files match {FILE_PATTERN} under {data_root()}")
-    frames, per_file = [], {}
+    frames, per_file, exact_dupes = [], {}, {}
     for f in files:
         df = pd.read_csv(f, dtype=str, keep_default_na=False, na_values=[""])
         missing = set(EXPECTED_SCHEMA) - set(df.columns)
         if missing:
             raise ValueError(f"{os.path.basename(f)} missing columns: {sorted(missing)}")
+        # Drop byte-identical re-sent rows (exact duplicates across ALL source
+        # columns) within a file. Rows sharing a key but differing in content are
+        # NOT dropped; they still fail the PK constraint / uniqueness checks.
+        before = len(df)
+        df = df.drop_duplicates(keep="first").reset_index(drop=True)
+        if len(df) != before:
+            exact_dupes[os.path.basename(f)] = before - len(df)
+            print(f"[extract] {os.path.basename(f)}: dropped {before - len(df)} exact duplicate rows")
         df["source_file"] = os.path.basename(f)
         per_file[os.path.basename(f)] = len(df)
         frames.append(df)
     raw = pd.concat(frames, ignore_index=True)
     raw.to_pickle(_stage_path("extracted"))
-    stats = {"files": len(files), "rows": len(raw), "per_file": per_file}
+    stats = {"files": len(files), "rows": len(raw), "per_file": per_file,
+             "exact_duplicates_dropped": exact_dupes}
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

Approve:  `python -m healing apply p-2421dce8-20261128214441`
Decline:  `python -m healing reject p-2421dce8-20261128214441 --reason "..."`
