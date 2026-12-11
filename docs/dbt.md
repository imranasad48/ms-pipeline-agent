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
| `raw` | one table per source, as delivered | `warehouse/raw.db` | dataset `pa_<workspace>_raw_live` / `_raw_test` |
| `cleaned` | one typed table per source | `warehouse/cleaned.db` | `pa_<workspace>_cleaned_live` / `_cleaned_test` |
| `ready` | the tables people use; the tables of Python pipelines; the run record | `warehouse/warehouse.db` (as before) | the existing `live_dataset` / `test_dataset` |

Each layer area is a `Storage` of its own with its own record file, so everything the storage layer
does (one writer, row identity by content, the read copy, expiry, the warehouse checks) covers a
layer without knowing it is one. The run record of a pipeline (`_pa_runs`, checks, files) stays in
the ready layer, where every page reads it. A layer is made when it is first used: a workspace
without dbt pipelines has no raw or cleaned area.

## The dbt project and how a run goes

One dbt project per workspace, in `<workspace>/dbt/` (generated, never in this repository):
`models/raw/sources.yml` (the raw tables as dbt sources), `models/cleaned/<source>.sql`,
`models/ready/<table>.sql`, `models/**/*.yml` (tests and descriptions), `tests/` (singular tests),
`macros/pa/` (the system's macros, copied in by the system).

A run of a dbt pipeline, in Airflow, is `land >> build >> test >> publish`:

| task | what happens | where |
|---|---|---|
| land | each source of the pipeline is landed in raw with the existing machinery (readiness, held loads, load by period, one writer, row identity). Nothing new and nothing changed: the run ends here, recorded | raw (live) |
| build | `dbt run` of the pipeline's models that depend on what arrived, as whole tables, into a **build area** that nothing reads | build area |
| test | `dbt test` on what was built; every result is recorded as a check result with the same line format as today | build area |
| publish | only if every model built and every test passed: each built table replaces its live table (cleaned, then ready), each replacement atomic; then the run is recorded as succeeded | cleaned and ready (live) |

**All or nothing.** dbt never writes a live table. It writes the build area (BigQuery: a scope of
the layer's test dataset; local: a DuckDB file in the run's scratch folder). A failed model or test
ends the run before `publish`: every live table is as it was, and the incident says which test
failed. `publish` replaces table after table with operations that cannot half-happen (BigQuery: a
copy job per table; local: the storage's swap). The one window left is a crash between two
replacements inside `publish` of one run: the run is then recorded as failed with the tables
already replaced named, and the next run publishes all of them again.

**Environments.** dbt's `dev` target is a scope of the test area (raw landed into the scope, models
built and published into the scope); `prod` is live. A test run through Airflow is told by its run
id, as today (`test~<scope>~...`).

**Credentials.** `profiles.yml` holds no secret. For BigQuery it reads the access token from an
environment variable the runtime sets for the dbt process only, obtained by the existing route
(Keychain on the host; in a container the service's `/internal/storage/token`).

**Cost.** Every model and test reports bytes processed and billed; the run records them
(`_pa_run_cost`), the storage counts them per day (`_pa_storage_use`, kind `query`), and the Storage
card shows the month against the allowance with the workspace's warning level
(`storage.query_warn_fraction`).

## The local engine

dbt needs a SQL engine. The local storage is a SQLite file written by one process; the adapter for
SQLite is a community project without real column types, and its dialect is far from BigQuery's.
The local engine is therefore **DuckDB** (`dbt-duckdb`, maintained, typed, in-process, no network):
for a run the runtime copies the raw tables the models read into a DuckDB build file, dbt builds
there, and the built tables are published into the SQLite layers through the storage interface.
The local storage itself, its interface and its contract suite are unchanged.

dbt and its adapters live in their own environment (`../.venv-dbt`, `requirements-dbt.txt`); the
runtime starts dbt as a program and reads its result files (`run_results.json`, `manifest.json`).
