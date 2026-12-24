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

`sources.today` is the workspace's day (ISO text). The code never asks the computer's own clock
(`date.today()`, `datetime.now()`): the workspace may replay a history. A table that reads
`sources.today` is built again when the day changes.

Repeated rows: remove a repeat only when it is identical in every delivered column
(`drop_duplicates()` of all of them). Rows that share an identifier and differ elsewhere are different
records; keeping one loses the other. Only a source with `delivery: snapshot` keeps the latest.

`sources.ids`, `sources.schema(id)` and `sources.files(id)` (path, period, status, rows) describe
what was read. Only the sources of the pipeline's own contract can be read.

## The run

Airflow runs four tasks per run, `extract >> transform >> validate >> load`:

| phase | what the runtime does |
|---|---|
| extract | lists and fingerprints every file of every source (restricted names skipped, never opened); decides from the load state what is new (see "Loading what arrived"); parses the files this run needs with the shared reader, or takes them from the parse cache; records rows per source and per file |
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
       --warehouse SCRATCH.db --scratch DIR [--restricted GLOB ...] [--cache DIR] [--out results.json]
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
destination: {table: trips, load_time_column: loaded_at, mode: full_refresh}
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

A run is held in the same way while the pipeline is **on trial**: a new or replaced pipeline's
first run through Airflow loads the test area, and Airflow runs a DAG on its schedule from the
moment it is told to run it at all. Until that first run has succeeded, every other run of the
pipeline is held (`state/internal/trials.json`, written by the generation job with the time after
which it no longer counts), so live is loaded only by a pipeline that was proven.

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
| `destination_table`, `load_mode` | the table built; `full_refresh` or `incremental` |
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

**Load state and plans** (`runtime/incremental.py`)

| table | one row per | holds |
|---|---|---|
| `_pa_load_state` | pipeline | load mode, fingerprint of code and contract, `proof` (`ok` or what differed), the table's columns and identity as loaded, the last backfill request answered, the last full rebuild |
| `_pa_load_files` | file the table is loaded from | source, file, period, content digest, status, rows, when it was ready |
| `_pa_load_periods` | loaded period (incremental) | rowid range, rows, the run that loaded it, its load time |
| `_pa_run_plans` | run | `kind` (`full`, `periods`, `none`, `together`), the reason, periods processed and left, new files, files not ready, files parsed and taken from the cache, seconds from the newest new file being ready to its rows being loaded |
| `_pa_run_periods` | period a run processed | rows, why (`<file> is new`, `changed`, `backfill requested`), when its newest file was ready |

In `_pa_run_files` a file an incremental run left alone is listed with the status and rows of its
last load; `removed` marks a loaded file that is gone from the data root.

## Loading what arrived

### The parse cache

Parsing is the expensive part of reading a source, and almost every file a run lists was parsed by
an earlier run. The extract phase lists and fingerprints every file (sha1 of its bytes) and keeps
what the shared reader returned for it (`runtime/cache.py`) under the file's content fingerprint
plus everything that decides how the bytes are parsed: the source's format, reader options, sheet,
table and declared schema, the null tokens, and the reader's own code. A file whose bytes were
parsed before with the same settings is not parsed again, whatever its name or time; a changed
file, reader option or reader is. The cache holds the reader's result before quarantine rules and
counterfactual rewrites, so it changes no result; an entry that cannot be loaded is a miss. It
lives in `<workspace>/state/runtime/_cache/` (the one state folder Airflow may write), entries
unused for `loads.parse_cache_days` (default 30) are removed. Healing's test runs keep their own
cache (`state/test_run_cache/`): they execute proposed code, so nothing they write is ever read by
a real run. Every run records how many files it parsed and how many came from the cache
(`_pa_run_plans`).

### The load state

With every successful load the runtime records, in the same transaction as the table, the files
the table was built from (`_pa_load_files`: content digest, status, rows). The next run compares
what it lists with that record, so every run, in either mode, knows which files are new or changed
since the last successful load. A failed or held run records nothing: the next run sees the same
files as new.

### Load modes

`destination.mode` is `full_refresh` (the default: every run builds the table from every file and
swaps it in) or `incremental` (by source period). A period is the label a dated source's file name
states (a day, an hour, an ISO week). In incremental mode the table is the union of what each
period produces when its files are processed alone, with every undated source read whole:

* a run builds only the periods with a ready file that is new or changed, replaces exactly those
  periods' rows in the destination in **one transaction** (each period's rows are one range of
  rowids, `_pa_load_periods`), and records what it processed and how many periods it left
  (`_pa_run_plans`, `_pa_run_periods`). With nothing new it reads nothing and changes nothing;
* a corrected file reprocesses its period. A file that was loaded and is not ready any more is left
  out, and its period is rebuilt without it, exactly as a full rebuild leaves it out;
* a **removed** file deletes nothing by itself: its rows stay until its period is reprocessed
  (`pa pipelines backfill <id> --periods <period>`) or the table is rebuilt in full;
* the table is **rebuilt in full** on the first load, when the pipeline's code or its contract
  changed (so every applied proposal and every replaced pipeline), when a source that is not
  dated changed, when the destination is not as the last load left it (rows and rowids are
  checked), when a period's frame does not fit the table as loaded (other columns or types), and
  on request (`pa pipelines backfill <id>`).

**Incremental is granted by proof, never declared.** `pa pipelines load-mode <id> incremental` runs
the independence test on the workspace's whole history: the table built from all files together
must be, row for row, the union of the tables built period by period (`Pipeline.prove`,
`incremental.compare`). Only if it passes is the contract's mode changed; otherwise the command
refuses and names periods that differ. A pipeline that joins across periods, deduplicates across
periods or keeps the latest state fails, and stays on full rebuilds: that is the intended result.
Two contract features rule the mode out before any data is read: no dated source, and an `orphan`
quarantine rule (it judges a row by the rows of other files). `pa pipelines load-mode --all` shows
the test's verdict for every pipeline and changes nothing.

The proof is repeated, on the data of the moment, by **every full rebuild** of an incremental
pipeline: the run builds the table both ways and compares. If they differ, the table built from all
files together is loaded (the result of a full rebuild), the difference is recorded
(`_pa_load_state.proof`, shown on the ingestion page), and every later run builds from all files
together until the code or contract changes or a backfill of everything proves independence again.
A load with all files together records no period's rows, so a period is never loaded alone into a
table whose record does not hold that period's rows: the run rebuilds in full instead.
And an incremental run whose table check fails rebuilds in full before it gives up, to rule out
that the new files made periods depend on each other. Incremental loading is never trusted further
than it was proven.

### Validation in an incremental run

| check | evaluated on | why |
|---|---|---|
| `not_null`, `accepted_values`, `range`, `format` | the processed periods | each judges a row by itself; the rows left alone passed the same check under the same contract and code when they were loaded (a change to either forces a full rebuild) |
| `columns` | the processed periods | every period has the same columns as the table, or the run rebuilds in full |
| `foreign_key` | the processed periods' rows, against the **whole** parent source | the rule is per row; the keys it looks up may be in any file |
| `quarantine_bound:*`, `unparseable_lines:*` | the processed files | the bound is a share of one file's rows |
| `unique` | the whole table | a key can collide with a row of a period left alone |
| `row_count` | the whole table (rows of every file the table is loaded from; `equals_distinct_of` reads the whole source) | it states a property of the table |
| `custom` | the whole table and whole sources | the runtime cannot know that a hand-written check is row-wise |

"The whole table" is the table as it will be after the load: the frames built for the periods left
alone (kept beside the parse cache; built again from the same files when absent; read back from
the destination as a last resort) plus the new ones. In a full rebuild every check runs on the
whole table, as in `full_refresh`.

Quarantine, held loads, optional columns and files that are not ready behave the same in both
modes: rules are applied per file at extract; a held load stops the run before anything is read,
and when it is released the next run processes every period that arrived meanwhile; rows in
`_pa_quarantine` are replaced per processed period.

### Healing and incremental pipelines

| step | what runs | in incremental mode |
|---|---|---|
| baseline, control, validation and the agent's self-test | the runner, into a throw-away warehouse | no load state exists there, so every test run is a full rebuild of all periods, built both ways and compared: a proposed change that makes periods depend on each other is visible in the run's log and the run loads the full-rebuild table |
| triage | the runner with a counterfactual read (`--rewrite`) | always a full rebuild (a rewritten read is never incremental) |
| containment (a quarantine rule) | a contract change | the changed contract forces a full rebuild: the rule is applied to every period, not only the newest |
| applying an approved proposal | files installed in the workspace | the pipeline's code or contract changed, so its next run, the verification run, rebuilds **every** period with the fix and proves independence again |
| verification after approval | the pipeline's run in Airflow, then detection | as above; a fix that fails verification leaves the previous table in place (the swap never happened) |
| a held load released | the next run | every period that arrived while held is processed |

### Load on arrival

When a detection pass has evaluated new or changed files that are ready, the service runs every
pipeline that consumes those sources at once, through Airflow (`service.load_arrivals`): one run
per pipeline per pass, however many files arrived together. No run is started while the pipeline's
load is held, while it is being generated or replaced, while it is not enabled in Airflow, while a
queued run will read the same files, or when its table was already loaded from exactly these files.
The pipeline's own schedule stays as the safety net (`loads.on_arrival: false` leaves only that).
Airflow is asked through its REST API with the session a login gives (`dashboard/airflow.py`
`AirflowREST`; nothing in Airflow's configuration changes); the command line is the fallback.
What was started and what was not, and why, is in `pa status`, the service log and
`state/internal/loads.json`; the ingestion page shows per pipeline the load mode, the last periods
processed and how long after the newest new file was ready its rows were in the table.

## Warehouse checks

Detection watches what arrives; the warehouse checks (`runtime/storage/watch.py`) watch what the
live tables hold afterwards. They are deterministic, use no LLM and send no query: a table's
metadata comes from one metadata call (BigQuery `tables.get`) or a local read, and its rows from the
row-listing API, which is not counted as a query.

**What a load records.** In the same transaction as the table, every load of a live or test table
writes what the table should now hold (`_pa_table_expect`): its columns with their stored types, its
row count, the identity the warehouse gave it, an order-independent fingerprint of its content, and
when; per source period, the multiset of its rows' content keys (`_pa_period_rows`). Whatever made
the load (a schedule, an arrival, a backfill, an approved proposal's load, a rebuild) the record is
the one the load itself wrote.

A table loaded before the checks began has the record of its periods but no expectation. The first
look reads it back in full: when it holds exactly the rows its loads wrote, that becomes what it is
expected to be; when it does not, the difference is a finding (content differs) and nothing is
adopted until a load writes it again.

A reload a person asked for (a rebuild, `pa pipelines backfill`) while Airflow or the service was
down is started by the service at its next check pass, once, unless a run of the pipeline has
begun since it was asked. A run whose task was killed (it never writes its end) stops counting as
a load in flight once Airflow, asked a minute or more after it began, shows no run under way.

**Two tiers.**

* *Cheap*, every `warehouse_checks.every_minutes` (default 5) and right before every load of the
  table: that the table is there, its columns, its row count, and its identity (when it last
  changed) against the identity its last load recorded. BigQuery: one metadata call per table.
* *Full*, every `warehouse_checks.full_every_hours` (default 24), and at once when the cheap tier is
  suspicious: every row is read back and compared, by content, with what each period's load wrote;
  where there is a read copy, the copy is compared with the warehouse too.

**Findings** (check ids `warehouse.*`, source `table.<table>`, one group per table):

| finding | seen by | evidence |
|---|---|---|
| a table changed outside a load | cheap | the identity now and the one the last load left |
| content differs from what its loads recorded | full | rows missing per period, rows no load wrote, rows changed (same count), a sample |
| columns changed | cheap | columns added, removed, retyped |
| a table is missing | cheap | removed before its expiry (a table that expired is loaded again by `storage/keep.py`) |
| the read copy differs from the warehouse | full | rows only in the copy, rows only in the warehouse |

They are ordinary incidents on the Incidents page and in the Storage card, in the treatment policy
(per table: `source: table.<name>`), and never sent to the healing agent. The default treatment is
**ask**: the person is emailed at once, and the pipeline's loads are held (a load never builds on a
table known to be wrong) until a person chooses

* **rebuild this table from its sources**: a full load is requested (`backfill`, recorded with who
  chose it) and started in Airflow; the incident resolves when the checks see the table hold what
  its loads wrote; or
* **I made this change on purpose**: recorded with the person's name; the incident closes, the same
  change is not raised again, and the next full load of the pipeline replaces the change.

A workspace may set **rebuild** (`pa policy set warehouse.content_differs rebuild`, or per table with `--source <table>`): the
table is rebuilt at once and the finding is shown under "Handled automatically".

**Not findings:** a load in flight (its run is `running`: the table is looked at next time); the test
area (only live tables are watched); a load of any kind, an approved proposal's included (it writes
the record it is compared with).

**Prevention is reported, not enforced.** `pa storage test` and the Storage card say who besides the
system can write the live area, where the storage lets that be read: the BigQuery dataset's access
list (project owners and editors, named users and groups), or the local file's owner and permissions.
