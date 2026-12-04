# detection/: the pipeline watcher

This is a plain, rule-based Python package. It watches the data feeding the pipelines and writes a
row to `incidents.db` whenever something looks wrong. **There are no LLM calls anywhere**, and the
same inputs always give the same incidents.

Detection reads three things and nothing else:

1. **The contracts** (`<workspace>/contracts/*.yaml`, format v2: [docs/contract.md](../../docs/contract.md)).
   They declare everything about each source: format and reader options, schedule and period,
   delivery, keys, ranges, closed sets, ordering, series and references.
2. **Learned values** (`<workspace>/learned/<source>.yaml`), written by `pa learn` from the
   workspace's own data history using robust estimators (`learn.py` documents how much
   contamination each one tolerates).
3. **Generic thresholds**: the defaults are in `config.yaml` here; `<workspace>/thresholds.yaml` may
   override them globally (`defaults:`) or per source (`sources: {<id>: ...}`). Unknown keys are
   errors.

The package knows nothing about any particular dataset.

> Research rule: this code never opens a file matching the workspace's `restricted_files`
> (the evaluation answer key).

## The idea in one paragraph

For one **business date**, the contracts' schedules say which files *should* exist (the calendar).
Detection reads those files with the declared reader options and compares them with the contract
and with the learned values. Anything that does not match becomes an **incident**. A check whose
learned value is missing, or was learned from fewer than `learning.min_periods` periods, is
**warming up** and stays silent. `pa detect status` shows, for each source and family, whether the
family is active, warming up or not applicable, and why.

## Check families

| Family | Looks at | Incident ids |
|---|---|---|
| `schema` | header/keys/types vs `expected_schema` (+ `formats`) | `schema.missing_column:<c>`, `.new_column:<c>`, `.renamed:<old>-><new>`, `.type_change:<c>`, `.column_order`, `.corrupt_line` (JSONL), `.sheet_renamed`, `.header_row_shift` (XLSX) |
| `volume_nulls` | rows per file vs learned band; null rate vs learned baseline | `volume.row_count`, `nulls.spike:<c>` |
| `freshness` | the calendar says a file is due | `freshness.missing_file`, `.empty_file`, `.truncated_file`, `.unreadable_file`, `.late_file`, `.silence` (irregular sources) |
| `run_health` | warehouse table; Airflow run-state snapshot | `run_health.table_missing`, `.table_empty`, `.load_stale`, `.airflow_run_failed` (critical), `.dag_paused` / `.dag_never_run` (info) |
| `duplicates` | repeated `unique` keys within a date's data | `duplicates.key:<col+col>`, `duplicates.row` |
| `stale_data` | a period's records equal the previous period's records (snapshot: unchanged for more than `max_unchanged_periods`) | `stale.identical_to_previous` |
| `out_of_order` | contract `ordering`: timestamps inside the period / window, non-decreasing | `ordering.out_of_window:<col>`, `ordering.non_monotonic:<col>` |
| `value_range` | contract `ranges`: learned envelope and/or declared bounds | `value_range.out_of_bounds:<col>` |
| `referential` | contract `references` (child key in the parents' history); `closed_sets` | `referential.orphan:<col>-><source.col>[\|...]`, `referential.unknown_value:<col>` |
| `series` | contract `series`: per entity, gaps vs the learned interval; flatlines | `series.cadence_gap`, `series.flatline:<col>` |
| `hygiene` | every text column of `expected_schema`: how its values are written, against the values the column is known to hold (the parents' keys of a reference, a declared closed set, else the vocabulary learned for it) | `hygiene.padding:<col>` (whitespace around a value, any text column), `hygiene.format_drift:<col>` (a known value in another case, spacing or separators), `hygiene.near_miss:<col>` (reference or closed set only: an unknown value one edit from exactly one known value) |

## Formats

The parsers handle CSV, JSON, **JSONL**, **XLSX** and SQLite.
- **CSV**: the declared delimiter, quote character and encoding. A UTF-8 BOM is tolerated.
  `header: false` reads columns in schema order.
- **JSON**: records come from `reader.records_path`, or the document itself when it is a list. The
  declared record count, generation time and window are read through their paths. A document with
  **fewer** records than declared is truncated. One with **more** is still readable, so the content
  checks can see appended rows.
- **JSONL**: each line is parsed on its own. Unparsable lines are counted with their line numbers
  (`schema.corrupt_line`), never silently skipped. A cut-off last line without a trailing newline
  means the file is truncated.
- **XLSX**: the worksheet is `reader.sheet`, otherwise the first one. The **header row is found by
  content**: the first row whose cells match at least min(3, number of columns) expected column
  names after case/space/punctuation folding, so `Item Code` == `item_code`. Its position is
  compared with `reader.header_row`.

Details worth knowing:
- **Renames**: a missing column and a new column in the same file, paired by header position or name
  similarity (the values must still fit the old type). The pair is reported once, as `renamed`.
- **Type change**: every value is parsed against the declared type. In CSV every value is text, so
  only values that do not parse are visible. In **native-typed formats (JSON, JSONL, XLSX, SQLite),
  a string in a numeric or bool column is a type change even if it would parse**. A `string` column
  can get a regex under `formats`.
- **Null spike**: a file trips when its null rate exceeds the learned baseline by `abs_delta` *or* by
  `z` binomial standard errors, whichever is larger, so tiny files don't cause false alarms. The
  contract's `null_tolerance` replaces `abs_delta` for one column.
- **Freshness** is driven by the calendar, not by the files that arrived, so a missing file is
  visible. "Late" means the file's mtime, or its declared generation time, is more than
  `lateness_tolerance_hours` after it was due. An unreadable file skips the other checks, so one
  broken file yields one incident, not five.
- **Run health**: the table exists and has rows, and `MAX(<destination.load_time_column>)` is not
  more than 36h before the end of the checked day. A table without a declared load-time column only
  gets the first two checks. Reads are safe while a pipeline is loading the warehouse
  (`pipeline_agent/sqlite_read.py`). **Airflow run state** comes from a JSON snapshot
  (`<workspace>/state/airflow_runs.json`); detection never calls docker or Airflow.
- **Stale**: compares a hash of the parsed *records*, not the bytes, with the previous period in
  the cadence (previous hour / day / week / listed file). Empty files are never stale.
- **Referential**: the parent set is the parents' *whole history* up to the date, because a child
  may reference a parent record delivered long ago. The date is skipped when a parent file due in
  the last `required_days` is missing, unreadable or a stale re-send of an incremental source.
- **Series**: the gap check fires on consecutive readings further apart than `gap_multiple` ×
  the learned interval. Entities learned as *always-on* are also checked at the start and end of
  the period and for being absent. Flatline means at least `flatline_min_run` identical
  consecutive values in a declared value column.

A source used by two contracts is checked once and reported under each `pipeline_id`.

## Incidents

In the running system, a detection pass (`watch.py`) evaluates the (source, period) units that
changed and reports its findings to the service, which owns `<workspace>/state/incidents.db`
(`pipeline_agent/state.py`): one incident is one check on one source for one period and one
pipeline, with an evidence fingerprint, a state, an occurrence number and a group. See the
top-level README for the life cycle. The offline tools below (`run`, `replay`, `calibrate`,
`incidents`) evaluate whole days and write to their own `state/replay.db`, never to the live
store. Severity comes from
`config.yaml → severity`. A schema change, null spike or orphan on one of a source's
`critical_columns` is `critical`.

## Commands (inside a workspace, or with `pa --workspace <ws>`)

```bash
pa contracts validate --all               # contracts vs schema and data
pa learn                                  # (re)learn <workspace>/learned/ from the data history
pa detect status                          # active / warming up / not applicable, per source and family
pa detect pass [--dry-run]                # one pass over what changed (what the system DAG runs)
pa detect run       --business-date D     # offline: one whole day into state/replay.db
pa check calibration                      # = pa detect calibrate: replay the history, must print 0 incidents
pa detect replay    --from D1 --to D2
pa detect incidents --date D
```

`calibrate` replays every date for which all dated sources have a file, never writes to the DB,
exits non-zero if anything fires, and prints how close each threshold came to tripping
(utilisation 1.00 means exactly at the trip point).

## Known limits

- Only sources named by a contract are checked.
- A text-typed CSV cannot reveal that a number was re-encoded as text.
- Out-of-order rows whose timestamps tie cannot be detected from timestamps alone.
- Whitespace-padded cells and hand-keyed near-miss codes are not inspected.
- Row-count bands are per file. An hourly file can legitimately have 0 rows, so low-volume hours
  are not caught by volume (missing or truncated ones are, by freshness).
- File mtimes are naive local time. Detection interprets them in the workspace's timezone.
- Airflow run state is only as current as its snapshot.
