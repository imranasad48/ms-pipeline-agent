# Pipeline runtime

Every generated pipeline is built on `pipeline_agent.runtime`. The runtime owns the conventions a
pipeline used to implement for itself, so they hold by construction:

| concern | owned by |
|---|---|
| where the data root, warehouse and scratch space are | `runtime/context.py` |
| reading a source (format, reader options, every file of every period) | `runtime/sources.py`, through **the same readers detection uses** (`detection/readers.py`) |
| running every declared validation check, recording each result | `runtime/checks.py` |
| loading the table (atomic, with the load-time column in UTC) | `runtime/load.py` |
| recording what each run read, built, checked and wrote | `runtime/metadata.py` |
| the Airflow DAG (schedule and settings from the contract) | `runtime/dag.py` |

A pipeline consists of three files in the workspace:

```
contracts/<id>.yaml            the contract (docs/contract.md) with `orchestration` and typed `validation_checks`
pipelines/<id>/pipeline.py     the transform and any custom checks (below)
pipelines/<id>_dag.py          always exactly: dag = make_dag("<id>")   (written by the generation job)
```

## The pipeline module

```python
"""Rides, one row per ride, with the capacity of the start dock observed that day."""
from pipeline_agent.runtime import Pipeline

pipeline = Pipeline("trips")                       # contracts/trips.yaml


@pipeline.transform
def build(sources):
    rides = sources.read("rides", with_file=True)  # a DataFrame typed by the contract
    docks = sources.read("dock_feed", with_file=True)
    ...
    return table                                   # the destination table, without the load-time column


@pipeline.check("capacity_known_when_dock_observed_that_day")   # a validation check of type custom
def capacity_known(table, sources):
    return table[...]                               # the offending rows; an empty frame passes
```

Rules for generated code (the generation job enforces them): no file paths, no container paths, no
environment variables, no database connections; standard library and pandas only; exactly one
`Pipeline("<id>")` and one `@pipeline.transform`; a `@pipeline.check` function for every check of
type `custom` and for nothing else.

### `sources.read(source_id, *, aliases=None, with_file=False, typed=True, skip_unreadable=False)`

Returns every row of every file of the source (full refresh) as one DataFrame:

* **typed by `expected_schema`**: `string` → pandas string, `int64` → Int64, `float64` → Float64,
  `bool` → boolean, `date` → ISO text `YYYY-MM-DD`, `datetime` → ISO 8601 text. The reader's null
  tokens (`""`, `NULL`, `N/A`, ...) become nulls. A value that does not fit its declared type fails
  the read with the file, column and value named: a type change is healed, never hidden;
* a file without a declared column fails the read, unless `aliases` names the column's other
  spelling: `aliases={"fare_eur": ["fare"]}`;
* undeclared columns are kept as text (detection reports them as schema drift);
* `with_file=True` adds `_source_file` (data-root-relative path) and `_period` (the period the file
  name states: `YYYY-MM-DD`, `YYYY-MM-DDTHH` or `YYYY-Www`; null for an undated source);
* a truncated or unreadable file fails the read; `skip_unreadable=True` skips it instead (it is still
  recorded in the run metadata with its status).

`sources.ids`, `sources.schema(id)` and `sources.files(id)` (path, period, status, rows) describe
what was read. Only the sources of the pipeline's own contract can be read.

## The run

Airflow runs four tasks per run, `extract >> transform >> validate >> load`:

| phase | what the runtime does |
|---|---|
| extract | lists every file of every source (restricted names skipped, never opened), parses each with the shared reader, records rows per source and per file |
| transform | calls the transform; adds `destination.load_time_column` (one UTC ISO 8601 value per run) |
| validate | runs **every** declared check (a check that raises is a failed check; the others still run), prints one line per check, records each result; fails the run if any check failed. The live table is untouched |
| load | writes `<table>__pa_build`, then swaps it in with one transaction (drop old, rename new). Readers see the old table or the new one, never a half-loaded one. Records rows written |

Phases hand over through files in the run's scratch folder (`<workspace>/state/runtime/<id>/<run>/`,
removed after a successful load).

The line printed per check is the one format healing reads:

```
[validate] PASS ride_ref_unique rows=2107 failing=0
[validate] FAIL ride_ref_unique rows=2110 failing=6: 6 rows share a value of (ride_ref) sample=[{...}, ...]
```

### Locations

Generated code never names a path. The runtime resolves them (`runtime/context.py`): in Airflow
and on the host from the active workspace (data root, `contracts/`, warehouse, `state/runtime/`); in
a test run from the arguments of the runner:

```
python -m pipeline_agent.runtime run --pipelines DIR --pid ID --contracts DIR --data-root DIR \
       --warehouse SCRATCH.db --scratch DIR [--restricted GLOB ...] [--out results.json]
```

Generation jobs and healing use the runner for every test run; its `--out` file lists
`step:<phase>` and `validate:<check id>` results (every declared check, `skipped` when the run
failed before validation) with each check's details.

## Contract additions for runtime pipelines

```yaml
orchestration:
  schedule: "@daily"          # an Airflow preset (@hourly, @daily, @weekly, ...) or a 5-field cron
  start_date: "2026-11-01"    # a past date; catch-up is always off
  retries: 1                  # optional, default 1
  retry_delay_minutes: 2      # optional, default 2
destination: {type: sqlite, table: trips, path: "${WAREHOUSE_DB}", load_time_column: loaded_at, mode: full_refresh}
validation_checks:
  - {id: ride_ref_unique, type: unique, description: one row per ride, params: {columns: [ride_ref]}}
```

A contract with `orchestration` is a runtime contract: it has no `steps`, declares at least one
validation check, and each check must be one of these types (`contracts/checktypes.py`), with
exactly these parameters:

| type | params | passes when |
|---|---|---|
| `row_count` | `min` (default 1), `max`, `equals_rows_of: <source>`, `equals_distinct_of: {source, columns}` | the row count is within bounds and equals the named source's rows / distinct keys |
| `unique` | `columns` | no two rows share the combination |
| `not_null` | `columns` | no null and no empty text in any of them |
| `columns` | `columns`, `ordered` | the table has exactly these columns (the load-time column is implied), in this order if `ordered` |
| `accepted_values` | `column`, `values` | every non-null value is listed |
| `range` | `column`, `min` / `max` / `min_exclusive` / `max_exclusive` | every non-null value is numeric and within bounds |
| `format` | `column`, `kind: date \| datetime \| regex`, `pattern` | every non-null value is an ISO date / ISO datetime / matches |
| `foreign_key` | `column`, `source`, `source_column` | every non-null value occurs in that column of a source of this contract |
| `custom` | anything | the pipeline's `@pipeline.check("<id>")` function returns no rows |

Checks that read a source (`equals_distinct_of`, `foreign_key`) read it as the transform last did: with the same `aliases` and `skip_unreadable`, so a column the transform reads through an alias is read the same way by the check.

Checks are assertions about the destination table. Relationships between sources belong under
`references` in the contract, where detection checks them on every file.

## Quarantine

Declared in the contract ([docs/contract.md](contract.md#quarantine)); carried out by the runtime
alone, so a pipeline module needs no change to gain it.

* **Extract** evaluates every rule on the records of each file as read and takes the selected rows
  out of what the transform, the checks and every later read see. Each row set aside is kept with
  `rule_id`, `rule`, `reason`, `source_id`, `source_file`, `period`, `row` (the record's index in
  the file as read; the line number for an unparseable line) and `original` (the record as JSON,
  or the raw line). Every rule is evaluated on the records as read: one rule never changes what
  another selects.
* **Validate** adds one check per rule, `quarantine_bound:<rule id>`: it fails when the rule set
  aside more than `max_fraction` of any one file. Unparseable lines without a rule fail
  `unparseable_lines:<source id>`. A failed run loads nothing and sets nothing aside.
* **Load** replaces the pipeline's rows in `_pa_quarantine` with those of this run (full refresh:
  when the file is corrected, its rows leave the quarantine).
* `row_count` with `equals_rows_of` counts the rows the transform can see, so it still holds.

The same row rules (`pipeline_agent/contracts/rowrules.py`) are what detection attaches to its
findings (`observed.row_rule`), so "the rows the finding points at" and "the rows the runtime sets
aside" are computed by the same function.

## Held loads

The incident life cycle holds the load of a pipeline while an open incident says a period of one
of its sources is missing, incomplete or stale (workspace policy, `autonomy.hold_prefixes`). The
runtime reads the held pipelines from `<workspace>/state/internal/holds.json` (the folder the Airflow
containers mount read-only) at the start of the extract
phase. A held run reads nothing and writes nothing: its `_pa_runs` row has status `held` and the
reason in `error`, its Airflow tasks are skipped, and the destination keeps its last good state.
The hold ends when the incident resolves or a person chooses "load anyway" (dashboard, or
`pa heal load-anyway <incident id>`); the next run loads.

## Test runs with a counterfactual read

`python -m pipeline_agent.runtime run ... --rewrite plan.json` applies a plan to the files as read,
before anything else (`runtime/rewrite.py`). Triage and healing validation use it to ask what the
pipeline builds without a deviation (a finding's row rule undone, some rows removed, a column
removed or filled). A scheduled run never has a plan.

## Run metadata

Seven tables in the warehouse, written only by the runtime (`runtime/metadata.py`). "The latest
run" of a pipeline is its `_pa_runs` row with the greatest `started_at`; the other tables join on
`(pipeline_id, run_id)`.

**`_pa_runs`**, one row per run

| column | meaning |
|---|---|
| `pipeline_id`, `run_id` | the pipeline; the Airflow run id (or the runner's `runner__...`) |
| `contract_version` | the contract's `version` the run used |
| `origin` | `airflow`, or `runner` (a test run of a generation job or healing, in a scratch warehouse) |
| `status` | `running`, `succeeded`, `failed`, `held` (the load was held before anything was read; `error` says why) |
| `phase` | the phase running, or the one that failed; `done` after a successful load |
| `started_at`, `finished_at` | UTC ISO 8601 |
| `destination_table`, `load_mode` | the table built; `full_refresh` |
| `load_time` | the value written to the load-time column |
| `rows_read`, `rows_built`, `rows_written` | rows over all files read; rows the transform produced; rows in the table after the swap |
| `checks_total`, `checks_failed` | validation outcome |
| `error` | the failure, shortened |

**`_pa_run_sources`**: `pipeline_id, run_id, source_id, files, rows, bad_files` (files not ok/empty).

**`_pa_run_files`**: `pipeline_id, run_id, source_id, file` (data-root-relative, `#table` for
SQLite), `period` (from the file name; null when undated), `status` (`ok`, `empty`, `truncated`,
`unreadable`, `missing`), `rows`, `bytes`.

A file that is not ready to be read (`docs/contract.md`, "Ready") is never opened: it is listed in
`_pa_run_files` with status `arriving` (or `incomplete`, past its tolerance), 0 rows, and no read of
the source sees it. The next run after it becomes ready loads it.

**`_pa_check_results`**: `pipeline_id, run_id, check_id, check_type, passed` (0/1),
`rows_checked, failing_rows, sample_json` (up to 5 offending rows), `message, description`.

**`_pa_run_quarantine`**: one row per run and quarantine rule: `rule_id, rule, source_id, rows`
(set aside), `files`, `worst_fraction` (largest share of one file), `max_fraction` (the bound; null
for unparseable lines no rule contains), `within_bound` (0/1).

**`_pa_quarantine`**: the rows set aside now, per pipeline: `pipeline_id, run_id, rule_id, rule,
reason, source_id, source_file, period, row, original, quarantined_at`.

The dashboard's pipeline page shows the latest run and the quarantine from these tables.

**`_pa_table_states`**: one row per successful load: `pipeline_id, run_id, table_name, recorded_at,
contract_version, columns_json` (the loaded table's columns and declared types, in order),
`schema_hash`, `warehouse_bytes` (the warehouse file after the load). It is what the dashboard's
Storage page reads for the history of a table's schema and of the warehouse's size; both
histories begin with the first load after this table existed.

## Load modes

Full refresh is the only mode: every run reads every file and replaces the table. Nothing in the
design prevents an incremental mode per pipeline later. It would be added as `destination.mode:
incremental` with a `merge_key`:

* extract would read only the files whose `(source, file, bytes)` is not in `_pa_run_files` of the
  pipeline's last successful run (the per-file record already exists for that reason),
* the load phase would copy the live table into the build table and upsert the new rows by
  `merge_key` there before the same atomic swap, so readers keep the all-or-nothing guarantee,
* validation would run on the merged build table, exactly as now.

The contract validator accepts only `full_refresh` today, so a contract cannot silently ask for a
mode the runtime does not implement.
