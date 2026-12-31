# dbt pipelines: raw, cleaned, ready

A second kind of pipeline beside the Python kind ([runtime.md](runtime.md)). Python lands each source
**as delivered** in the raw layer; dbt models turn raw into **cleaned** tables (one per source: typed,
nothing dropped) and **ready** tables (what people use), with dbt tests. Both kinds live in one
workspace and one Airflow; nothing about the Python kind changes.

## What BigQuery allows without billing (measured 2026-12-12, project in sandbox mode)

Measured in a scratch dataset by `evaluation/results/live_t1/part0/probe.py`; the full list with
bytes and seconds is `probe.json` beside it.

| allowed | refused |
|---|---|
| a table built from a query (`CREATE TABLE AS`, `CREATE OR REPLACE TABLE AS`, a query with a destination table, partitioned and clustered tables) | every row-level statement: `INSERT`, `UPDATE`, `DELETE`, `MERGE`, `TRUNCATE` (so dbt's incremental merge is out) |
| views and materialized views; a query on a view | streaming inserts |
| the queries dbt's tests run (unique, not_null, accepted_values, relationships), and a table of failing rows | a table that expires later than 60 days after it was made (every table gets a 60-day expiry) |
| copy jobs: to a new table, replacing a table, into another dataset (no bytes counted) | `DROP TABLE` as a statement (the API call that deletes a table works) |
| `CREATE SCHEMA`/`DROP SCHEMA`, `ALTER TABLE` (rename, options, add column), clone, snapshot, `CREATE TABLE LIKE/COPY` | a transaction around statements that build tables |
| scripts of several statements, temporary tables and functions | listing the rows of a view (only tables can be listed without a query) |
| `INFORMATION_SCHEMA` and `__TABLES__`, dry runs, job labels | a cap below 10 MiB on what one query may be billed |

Three facts decide the design:

1. **A failed replacement leaves the old table.** `CREATE OR REPLACE TABLE AS` whose query fails
   changed nothing (measured). A copy job that replaces a table is atomic in the same way.
2. **Nothing spans two tables.** There is no transaction over table-building statements, so "all
   tables or none" cannot be had from BigQuery itself; it has to come from the order of work.
3. **Every query that reads a table is counted as at least 10 MiB**, however small the table (bytes
   *processed* were 52 bytes for the toy model, bytes *billed* 10,485,760). A dbt model is one
   query, every dbt test is one more. The system records both numbers per run and shows the
   billed one against the monthly allowance of 1 TiB, because that is the larger.

## Layers (storage)

A workspace's storage has three layers, each with a live and a test area
(`runtime/storage/workspace.py`):

| layer | holds | local storage | BigQuery |
|---|---|---|---|
| `raw` | one table per source, as delivered | `warehouse/warehouse.raw.db` | dataset `pa_<workspace>_raw_live` / `_raw_test` |
| `cleaned` | one typed table per source | `warehouse/warehouse.cleaned.db` | `pa_<workspace>_cleaned_live` / `_cleaned_test` |
| `ready` | the tables people use; the tables of Python pipelines; the run record | `warehouse/warehouse.db` (as before) | the existing `live_dataset` / `test_dataset` |

Each layer area is a `Storage` of its own with its own record file, so everything the storage layer
does (one writer, row identity by content, the read copy, expiry, the warehouse checks) covers a
layer without knowing it is one. The run record of a pipeline (`_pa_runs`, checks, files) stays in
the ready layer, where every page reads it. A layer is made when it is first used: a workspace
without dbt pipelines has no raw or cleaned area.

## The dbt project and how a run goes

A dbt pipeline is a second kind of pipeline beside the Python kind (`kind: dbt` in its contract,
`docs/contract.md`). What a person or the generation agent writes for it is small and lives in the
pipeline's own folder:

| file | what it is |
|---|---|
| `pipelines/<id>/pipeline.py` | one fixed line: `pipeline = DbtPipeline("<id>", __file__)` |
| `pipelines/<id>/models/*.sql` | the models of the ready layer; the one named as the destination table is the pipeline's table. A helper is named `<id>__<name>` and is not kept unless the contract lists it under `models` |
| `pipelines/<id>/tests/<check id>.sql` | one query per `custom` check: the rows it returns are the offending rows |

Everything else is written by the system from the contract (`pipeline_agent/dbt/project.py`): the
raw tables as dbt sources, one cleaned model per source (`pa_cleaned`: every declared column cast to
its declared type, a value that does not fit becomes empty and is counted), the tests of the
contract's checks, the macros and the profile. **The workspace's one dbt project** is `<workspace>/dbt/`
, written from all its dbt pipelines by `pa dbt sync` (and when a dbt pipeline is installed or
removed); `pa dbt show` lists each pipeline's raw, cleaned and ready tables. It is never edited by
hand: it is written again, byte for byte the same for the same contracts and models. A run builds
from a copy of its own pipeline's part of that project, so a model of one pipeline that does not
compile cannot stop another pipeline's load.

A run goes through the four tasks every pipeline has (one DAG factory, the same run record, load on
arrival and the daily safety net as before):

| task | what happens | where |
|---|---|---|
| extract | each source is landed in raw as delivered (every column as text, plus the file, the period, the row number and the delivery), only the files that are new or changed. A file without a declared column is refused here. Nothing new and nothing changed: the run ends here, recorded as "nothing to load" | raw (live) |
| transform | `dbt run`: the cleaned tables this run must build (below) and the pipeline's ready models, as whole tables (no merge, no row-level statement), into a **build area** that nothing reads; a cleaned table that is up to date is read where it is kept | build area |
| validate | the tests of what was built, **in one query** (below); every result becomes a check result in the run record with the count of offending rows and up to 8 sample rows | build area |
| load | only if every model built and every test passed: each built table replaces its live table (cleaned first, the pipeline's table last), each replacement atomic; the runtime adds the load-time column and records the load | cleaned and ready (live) |

**All or nothing.** dbt never writes a live table. It writes the build area: on BigQuery, tables
named `build__<pipeline>__<table>` in each layer's test dataset (created with `CREATE TABLE AS`,
which the project allows without billing; removed when the run ends); on storage that runs no SQL, a
DuckDB file in the run's scratch folder. A model that fails or a test that fails ends the run before
`load`: every cleaned and ready table is as its last good load left it, the run is recorded as
failed with the checks that failed, and the incident says so in words ("The load of trips stopped
at its checks: 1 of 12 failed (ride_ref_unique (2 offending row(s))). Nothing was loaded ...").
`load` replaces table after table with an operation that cannot half-happen (BigQuery: one load job
that replaces the table; local: the storage's swap). The one window left is a crash between two
replacements inside `load` of one run: the run is then recorded as failed and the next run builds
and replaces all of them again. Raw is not part of the promise: it is the record of what was
delivered, so a spoiled delivery is in raw even though nothing was built from it.

**The books on values (brief AC2, stage 2; `dbt/values.py`).** Reading the delivered text as numbers, days and words changes
it, and every kind of change is counted per column with the load that makes it, from the first load on: a word or a blank
read as "no value", blanks cut from a value, digits a number cannot hold, leading zeros, a clock time a day does not keep, a
unit made into another, and a value written another way that means the same. They are kept in the cleaned layer
(`_pa_cleaned_values`), new rows add to them, and they are shown on the page of the table and of the source ("How the values
were read"). There the owner answers that a word is a value, or that another word stands for none: it is written into the
source's declaration (`read_as_values`, `missing_values`), tried on all the files and shown for approval, so it holds in
every table. For that reason a model may not empty a word on its own (`generation/dbt_rules.py`).

**A cleaned table is built once (brief T2).** Several pipelines read one source; its cleaned table
is the same for all of them, so it is built by the first run that finds it out of date, and every
other run reads it where it is kept (dbt is told its place, `pa_places`, and does not build it).
*How a run knows a cleaned table changed:* the cleaned layer keeps, per table, the key it was built
from (`_pa_cleaned_state.built_from`): a hash of the raw table's periods (their row counts and
fingerprints, which landing keeps), of the generated cleaned model and of the macros. After landing,
a run computes the key from what raw holds now; equal to the kept key, the table is up to date and is
read as kept; different (a file landed, a file changed, the declaration or the macros changed), this
run builds it. Two runs that find it out of date at once do not both build it: the first takes a
claim (`_pa_cleaned_claim`, one row per table, written by the storage's single writer), the other
waits for that run to publish ("cleaned.X is being built by run Y; waiting for it") and then reads it
as kept; a claim older than 45 minutes, or one for an older key, is taken over, and a run that fails
gives its claims back. *Tests on an unchanged table do not run again:* the raw and cleaned tests of
a source run in the run that builds its cleaned table, and their results are kept with the table
(`tests_json`); a run that reads the table as kept reports those results (marked "found when
cleaned.X was built") and asks nothing.

**The tests of a run are one query (brief T2).** dbt compiles every test of the run; the system puts
the compiled queries together with `UNION ALL`, one branch per test, each branch answering for its
own test: its name, its count of offending rows and up to 8 of them as JSON
(`pipeline_agent/dbt/checking.py`). One query is asked of the warehouse (`dbt show`), and each check
gets its own result, count and sample exactly as before. If the combined query cannot run (one test
does not compile against the tables, for instance), each test is then asked alone, so a check that
could not run is reported apart from one that failed: the run says "2 of 10 check(s) failed: a, b;
1 could not run: c (the reason)".
A warehouse takes a query of a certain length only (BigQuery: 1 MB of text), and the checks of a very wide source can be
longer: they are then asked in as many queries as they need, each at most half of that. What dbt is started with goes
through a file (`dbt/start.py`), because an operating system limits an argument too (Linux: 128 KB).

**Rows set aside by rule (brief T2).** A dbt pipeline's contract may have `quarantine:` rules like a
Python one, under the same rules and bounds (`docs/contract.md`). They are evaluated by the same code
(`runtime/quarantine.py`) on the rows of the source as delivered (the raw table), after the cleaned
table is built and before the pipeline's models: the rows a rule selects are left out of a
system-written view of the source's kept rows (`<pipeline>__kept__<source>`), which the pipeline's
models and its row-count and foreign-key checks read in place of the cleaned table; the cleaned table
itself, shared with other pipelines, keeps every row. The rows set aside are kept in `_pa_quarantine`
with their reason and original values when the run loads, the bound is the check
`quarantine_bound:<rule>`, and lines that cannot be parsed are contained only by a rule that says so.

Which rows a rule sets aside is decided once per delivery and kept (`dbt/aside.py`, `_pa_aside_files`), so a
load judges its new deliveries and no others. Everything is judged again when the rules changed, and, for
repeated rows, when an earlier delivery came late, was changed or was removed. A rule about unknown keys
judges every delivery again when the table with the known keys changed.

**A run with nothing new (brief T2).** When no delivered file is new or changed, nothing is built and
no test is asked; the run records the checks of the load that built the table it serves, each
marked "carried: nothing new since run X, which validated this table". Both kinds of pipeline do
this. A verification run that only carries says so; it is never the proof that a fix worked (that is
the re-evaluation of the periods).

**Killed tasks and failed loads (brief T2).** A task that is killed (out of memory, a stopped
container) cannot write its own failure. The service's poller asks Airflow about every run still
recorded as running for more than two minutes; when Airflow says that run ended, the run is closed
as failed with what Airflow says ("the transform step never finished its record: the task ended as
'failed' without saying why"), and its cleaned-table claims are given back. A load that failed raises
its own incident (`run_health.airflow_run_failed`) even when a data incident of the same run exists.

**Environments.** A try (a new pipeline's test run, a conversion's comparison, a proposal's proof)
is a scope of the test area, as for Python pipelines: raw is landed into the scope, models are built
and loaded into the scope (dbt's target is then the scope, not live). A test run through Airflow is
told by its run id, as today.

**Credentials.** `profiles.yml` holds no secret and no place. For BigQuery the runtime gives the dbt
process a short-lived access token in its environment (`PA_DBT_TOKEN`), obtained by the existing
route (Keychain on the host; in a container the service's `/internal/storage/token`). dbt's output
is scrubbed of the token before it is logged. No key file is ever given to dbt.

**Airflow image.** The stock image has no dbt. A workspace with at least one dbt pipeline runs
Airflow from an image derived from the one its settings name, with one addition: dbt-core,
dbt-bigquery and dbt-duckdb (the versions of `requirements-dbt.txt`) in an environment of their own
at `/opt/pa-dbt`, so nothing Airflow imports changes. `pa up` builds it the first time. A workspace
without a dbt pipeline keeps the stock image and its compose file is byte for byte what it was.

**Cost.** Every model and test reports the bytes it read and was billed (BigQuery bills at least
10 MiB per query that reads a table). The run records them (`_pa_run_cost`; the pipeline's page shows
the last build's), the storage counts them per day (`_pa_storage_use`, kind `query`), and the Storage
card shows the month against the free 1 TiB with the workspace's warning level
(`storage.query_warn_fraction`, default 50%). The service also asks BigQuery's own list of jobs every
quarter of an hour, so the card shows what the whole project was billed, whoever ran the query.

**What depends on what.** After each build the runtime keeps dbt's own description (from
`manifest.json`) in `_pa_dbt_lineage`; the pipeline's page lists its raw, cleaned and ready tables
with their rows at the last load, and what each is built from.

### Only the new rows (brief X9)

A load does work for the rows a delivery brings, not for all that came before them.

| layer | what a load does |
|---|---|
| raw | appends the new deliveries; history is not read |
| cleaned | runs the cleaned model on the new raw rows alone and appends what it gives |
| ready | what a fixed rule says, read from the structure of the model's own SQL (`dbt/rule.py`; no agent, no name, no data): **append** (each row comes from one new row), **keys** (only the values of a key that the new rows touch are worked out again), or **rebuild** (the rule cannot prove that less is enough) |

A rebuild runs inside the engine that builds: only rows that differ leave it. The rule, its reason and
what the last load read, added and removed are on the table's page and in `_pa_table_rule` and
`_pa_load_work` of the run record.

**A full rebuild happens** on the first load; when the model, the contract, a declaration or the day the
table counts from changed; when a delivery was changed, replaced or removed; when a table is not as its
last load left it; when a person asks (`pa pipelines backfill ID`); and whenever the rule is unsure.
**These always build everything**, and their page says so: a pipeline that keeps several ready tables, and
every try in the test area. A pipeline with rules that set rows aside does not: its earlier rows are read
again only when what was decided about them changed.

**How much is held at a time.** Data moves in files and in pieces, not as whole tables: a delivery is read
from its file, a table goes to the warehouse from a file of rows, two tables are compared row mark by row
mark, and the engine of this computer spills to disk above `loading.engine_memory_mb`. What has to fit in
memory: one delivered file, 16 bytes per row for the keys of a table, and, for the proof of a repair, the
rows of the case. Pipelines of the older kind (Python) build their table in memory.

**The proof.** Before publishing, the counts and sums per period of the table as it will be are compared
with those of the whole query over the cleaned layer. A difference is a finding (`run_health.sums_differ`)
and the same load builds the table whole. It compares counts and sums, not every value: `pa pipelines
compare ID` builds the whole table in the test area and compares row by row; a difference asks for a full
rebuild.

**A step that is killed.** Each step runs in a program of its own, watched by the task that started it
(`runtime/child.py`). How every try ended, its seconds and the memory its largest program held are in
`_pa_phase_use`; a return code of -9 is written as the reason of the failed try. The table is the old one
or the new one, never a part, and the page says which.

On BigQuery new rows go in by a load job that appends (not billed) or a query with a destination table;
`INSERT`, `UPDATE`, `DELETE` and `MERGE` are not used. Every query counts at least 10 MiB.

### Before the build, where the warehouse builds

An agent tries its SQL on this computer's own engine. A warehouse that builds the tables itself may
refuse what the other took, so the platform first asks it to check every model and every check
without running them (`pipeline_agent/dbt/dryrun.py`): each query stands alone, with empty stand-ins
for the cleaned tables, so no table has to be there, nothing is read and nothing is billed. What it
refuses is the job's error, and nothing is built. In the setup conversation a table that fails is
tried once more by itself, told what stopped the first try; the page then gives the recorded reason.

## Checks: where each kind lives now

Every check a Python pipeline ran still runs, as a dbt test on the layer it belongs to; its result
is a check result in the run record exactly as before, so incidents, the Quality page and the run
card read it unchanged. Checks on files and deliveries stay in detection, which reads the files and
never the warehouse.

| check | in a Python pipeline | in a dbt pipeline | layer | test that it fires |
|---|---|---|---|---|
| `row_count` (min, max, equals a source's rows, equals a source's distinct keys) | runtime check on the built table | test `pa_row_count` | ready | `tests/dbt/test_check_kinds.py::test_a_check_fires_as_a_dbt_test_where_the_python_check_fires[k_row_count*]` |
| `unique` | runtime check | test `pa_unique` | ready | same test, `[k_unique]` |
| `not_null` | runtime check | test `pa_not_null` | ready | `[k_not_null]` |
| `columns` (present; in order) | runtime check | test `pa_columns` | ready | `[k_columns]`, `[k_columns_order]` |
| `accepted_values` | runtime check | test `pa_accepted_values` | ready | `[k_accepted_values]` |
| `range` | runtime check | test `pa_range` | ready | `[k_range]` |
| `format` (regex, date, datetime) | runtime check | test `pa_format` | ready | `[k_format_regex]`, `[k_format_date]` |
| `foreign_key` (against a source) | runtime check | test `pa_foreign_key`, against the source's cleaned table | ready | `[k_foreign_key]` |
| `custom` | a Python function in `pipeline.py` | a query in `tests/<check id>.sql` | ready | `[k_custom]` |
| a line that cannot be parsed | the reader fails the run | test `pa_lines_parsed` on the raw table (`raw.<source>.lines_parsed`) | raw | `test_a_line_that_cannot_be_parsed_fails_a_test_on_raw` |
| a value that does not fit its declared type | the reader fails the run | test `pa_types_hold` on the cleaned table (`cleaned.<source>.types_hold`). It counts such rows and stops no load: the value is empty in the cleaned table, the rest of the row is loaded, and a finding tells it (`schema.type_change` from the file, or `run_health.values_unfit` when only the engine saw it) | cleaned | `test_a_value_of_the_wrong_type_fails_a_test_on_cleaned` |
| a file without a declared column | the reader fails the run | refused when it is landed, before anything is built | (extract) | `tests/dbt/test_dbt_pipeline.py::test_a_file_without_a_declared_column_is_refused_before_anything_is_built` |
| missing, late, empty, cut-off, unreadable file; silence; repeated data; header, sheet, column order; volume, empty values, duplicates, ordering, ranges, references, series, hygiene | detection, on the files | unchanged: detection, on the files | (files) | the detection suite (`tests/detection/`), unchanged |
| a table changed, or went missing, outside a load | warehouse checks and the expiry watch | unchanged, and now over the raw and cleaned tables too | all three | `tests/dbt/test_dbt_service.py::test_airflow_runs_it_and_every_layer_is_watched` |

The first test in the table runs both kinds of pipeline on the same spoiled files and requires the
same verdict and the same count of offending rows from each. Two differences from the Python reader
are known and deliberate: a date written without separators (`20270301`) is counted as not fitting
its type, and a whole number beyond 64 bits does not fit `int`.

## Making a dbt pipeline, and converting a Python one

`pa pipelines generate --id <id> --kind dbt --sources ... --prompt "..."` makes a dbt pipeline the
way a Python one is made: the generation agent works in the job's staging folder, where it writes
the contract (`kind: dbt`), the models and one query per custom check
([docs/dbt-models.md](dbt-models.md) is what it is told); the platform has already put the one fixed
`pipeline.py` there. The staged files must pass the file rules, the contract rules, the rules for
models (one select; only `ref` to the pipeline's own cleaned tables and helpers; only the
platform's macros; no engine-only SQL, no place named, no statement that changes anything), and a
full run in the test area (landing, build, every test). Only then is anything installed; the first
run through Airflow is in the test area too, and then live is loaded. The workspace's Airflow must
run the image with dbt: `pa dbt enable` records that, and the next `pa up` builds and uses it.

`pa pipelines convert <pipeline>` rewrites a Python pipeline as a dbt pipeline:

1. **The contract is not written by anybody.** It is the old contract with `kind: dbt` and without
   a load mode (`pipeline_agent/dbt/convert.py`), so every source declaration and every check stays
   word for word; the validator refuses a conversion whose contract differs from that.
2. The agent reads the Python pipeline (read-only) and writes the models and a query for every
   custom check. Its self-test runs both pipelines on the same files and tells it what differs.
3. The platform validates in the test area and accepts the conversion only if
   **the table is the live table** (the same columns in the same order, the same kinds of type
   under each storage's mapping, the same number of rows, and the same rows whatever their order;
   floats compared to 12 significant digits), **every check of the old contract ran and passed**,
   and **the two pipelines agree on messy data** (below).
4. The job ends there with the workspace unchanged. **A person approves the switch**:
   `pa pipelines convert <pipeline> --approve <job>`. The approved files are exactly the validated
   ones (their fingerprint is checked, and so is that the pipeline did not change meanwhile); they
   are validated against live once more, installed in place of the Python pipeline (which is kept in
   the job's backup and put back if the first runs fail), run once in the test area through
   Airflow, and then load live.

`pa pipelines convert <pipeline> --reuse <job folder>` converts without running the agent: it takes
the models and tests an earlier conversion's agent wrote (on a copy of the workspace, say), only
when that conversion started from the same Python pipeline and contract byte for byte (the job's
`context/previous`); otherwise the job fails and says which file differs. Steps 3 and 4 are the
same: the files are proven equal to this workspace's live table and wait for a person's approval.

### A conversion on messy data

Equal on the files that are there is not equal. Real files are tidy in ways two pipelines can treat
differently without anybody noticing: `trim` in one engine leaves a tab that Python's `strip()`
removes, `\s` in SQL does not take a non-breaking space that `\s` in Python takes, an empty text is
null in one place and `''` in another. So a conversion that equals live is compared once more, on
**messy variants of the real deliveries** (`pipeline_agent/dbt/messy.py`), and is accepted only if
on every variant both pipelines **load the same table or both refuse the files**.

A variant is the last 14 days of every source of the pipeline (an undated source: its file), copied
with every second row changed in one way; the first row of each file stays as delivered, so both
spellings meet in one file. They are made from the files and the contract's column types and from
nothing else, and the same files always give the same variants:

| variant | what changes in a row |
|---|---|
| `spaces`, `tabs`, `nbsp` | a space, a tab, a non-breaking space before and after every text value |
| `upper`, `lower` | every text value of a text column in capital, in small letters |
| `empty` | one value emptied (a different column from row to row) |
| `missing` | one value absent: the key left out of a JSON record, a null cell in a sheet or a database table (a CSV row cannot omit a cell: skipped there, and the result says so) |
| `repeated` | the row delivered twice |
| `reordered` | the columns in the opposite order (the whole file) |
| `numbers` | every number spelled another way the reader accepts, the same number: in text `+5`, `05`, `5.50`, `5.5e0`; where values are typed, a whole number as a float (`5` as `5.0`) and back |
| `dates` | every date and time spelled another way the reader accepts, the same moment: a space for the `T`, a fraction of a second, no seconds, a day as its midnight |

Both pipelines run on each variant with the local engine, each into a file of its own, beside each
other. Many variants are refused by both (a repeated row breaks a uniqueness check, an emptied key a
not-null check): that is agreement, and the result says where each stopped. In the
platform's validation the dbt pipeline is then built once **on the warehouse it will run on**, in
the test area, from one set of files that mixes every variant both pipelines loaded, and compared
with the Python pipeline's table: the engines differ exactly in this kind of thing.

A disagreement fails the conversion. The error names the variant and carries the rows that differ;
the agent's self-test prints the same and keeps the variant's files under
`scratch/messy/<variant>/data` to look at. `pa pipelines messy [ID ...]` runs the comparison for
pipelines already converted, against the Python pipeline each switch kept in its backup
(`--local`: without the build on the warehouse); it changes nothing.

Two rules came out of the first run of this on a workspace: `{{ pa_strip('x') }}` removes exactly
what Python's `strip()` removes on every engine (it used the engines' own idea of white space
before, and typing a number with a non-breaking space beside it failed in one engine only), and a
model may not call `trim` (the model rules refuse it and name the macro).

### The way back

`pa pipelines convert <pipeline> --back` goes back from a dbt pipeline to the Python pipeline its
switch replaced. No agent runs: the files are the switch job's backup (the Python pipeline and its
contract exactly as they were), and the platform writes the DAG file. It is a conversion like any
other, the other way round:

1. Refused unless the pipeline is a dbt pipeline that a switch installed and that switch kept its
   backup; and refused when the dbt pipeline changed since that switch installed it.
2. The contract must be the one the dbt contract was made from: converted, it gives the dbt contract
   exactly (so every source and every check stays).
3. The Python pipeline is validated, run in the test area and proven equal to the live table; every
   check of the dbt pipeline has a passing counterpart. The workspace is unchanged.
4. A person approves: `pa pipelines convert <pipeline> --approve <job>`, which installs it, runs it once in
   the test area through Airflow and then loads live. The dbt pipeline is kept in that job's backup.

To take a whole workspace back, run it for each pipeline (`for p in ...; do pa pipelines convert $p
--back; done`, then approve each). The raw and cleaned tables the dbt pipelines kept stay where they
are; nothing reads them once no dbt pipeline does (`pa pipelines remove` of a dbt pipeline drops them).

### What running it for real showed (2026-12-12, bike-share fixture, real agent, real Airflow)

Each of these was seen by a person as a failed or empty job, and is now a test:

| What a person saw | Cause | Now |
|---|---|---|
| The first run "succeeded" and loaded nothing | The contract's start date is in the data's time, ahead of the real clock; Airflow creates no task for a run before its start date and calls it successful | Airflow is given yesterday when the contract's date is ahead of the real clock (`runtime/dag.py`), and a first run that loads no table is a failure with a plain reason |
| "Dag id not found" when a pipeline was made again after a failed job | Airflow's record of the removed DAG file (inactive) was counted as registered | Only an active record counts |
| "No module named ..." in the task | A pipeline folder made after the process started was not seen | The import caches are cleared before a pipeline is imported |
| A dbt pipeline's first run built tables with 0 rows | A test run is redirected to its scope of the test area; the raw landing was redirected to the scope's ready storage instead of its raw storage | The redirect keeps the layer (`runtime/context.py: for_run`) |
| On BigQuery a try failed with "dataset not found" | The test area's ready dataset is made on first use; a dbt load wrote it before anything had made it | The load makes sure of it, as it does for cleaned |
| A run failed with "No such file ... -journal" | The safe reader of a local file copied a journal that the writer removed in between | That is contention: the reader looks again (`sqlite_read.py`) |
| The agent reported failure for a second pipeline over the same sources | Its self-test did not do what the platform's validation does first: reference a source that is declared already | The self-test does the same reuse step |
| A load failed once ("network is unreachable"), and Airflow's second try failed with "the build is missing" | The build area was removed after any load, also a failed one, so the second try had nothing to publish | The build area is removed only after a load that worked; the next run's start clears an old one |
| The first task of the largest pipeline was killed in the Airflow container (out of memory) | Landing kept the parsed files and the combined table in memory at the same time | Landing lets go of the parsed files before it writes (peak 1,096 MiB down to 826 MiB for 232,625 rows) |

## The local engine

dbt needs a SQL engine. The local storage is a SQLite file written by one process; the adapter for
SQLite is a community project without real column types, and its dialect is far from BigQuery's.
The local engine is therefore **DuckDB** (`dbt-duckdb`, maintained, typed, in-process, no network):
for a run the runtime copies the raw tables the models read into a DuckDB build file, dbt builds
there, and the built tables are published into the SQLite layers through the storage interface.
The local storage itself, its interface and its contract suite are unchanged.

dbt and its adapters live in their own environment (`../.venv-dbt`, `requirements-dbt.txt`); the
runtime starts dbt as a program and reads its result files (`run_results.json`, `manifest.json`).
