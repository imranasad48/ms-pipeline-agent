# Data contract, version 2

A contract describes one pipeline: the sources it reads, how each source arrives and what its data
must look like, the references between sources, the pipeline's steps and its destination table.
Detection, `pa learn`, the dashboard and healing all read contracts through one validator
(`pipeline_agent/contracts/schema.py`). **Unknown fields are errors everywhere.**

Everything dataset-specific that detection needs is declared here or learned from the data
(`pa learn`, see [Learned values](#learned-values)). The package itself holds only generic
thresholds (`pipeline_agent/detection/config.yaml`), which a workspace may override globally or
per source in `<workspace>/thresholds.yaml`.

```
pa contracts validate --all        # every contract: schema + against the data root
pa contracts validate <id>         # one contract (pipeline id) or one source (source id)
pa learn [--source <id> ...]       # learn the values detection needs from the history
pa detect status                   # per source, per check family: active / warming up / n/a
pa check calibration               # replay the history; reports every incident that fires
```

## Example

```yaml
contract_version: 2
pipeline_id: rentals
version: 3
sources:
  - id: rentals_ledger
    format: csv
    path_pattern: ${DATA_ROOT}/ledger/rentals_{YYYY}{MM}{DD}.csv
    reader: {delimiter: ";", encoding: utf-8}
    schedule: {cadence: daily, period: filename, available_after_hours: 6, lateness_tolerance_hours: 2}
    expected_schema: {rental_ref: string, bike_ref: string, started: datetime, minutes: int64, fare: float64}
    unique: [[rental_ref]]
    critical_columns: [rental_ref, bike_ref]
    ranges:
      minutes: {learn: true, min: 0}
      fare: {learn: true, min_exclusive: 0}
    ordering: {time_column: started, within_period: true, sorted: false}
  - id: bike_fleet
    format: json
    path_pattern: ${DATA_ROOT}/register/bikes.json
    reader: {records_path: payload.bikes, generated_at_path: meta.exported}
    schedule: {cadence: static, period: none}
    expected_schema: {bike_ref: string, model: string}
references:
  - child: {source: rentals_ledger, column: bike_ref}
    parent: [{source: bike_fleet, column: bike_ref}]
    description: every rental names a known bike
destination: {table: rentals, load_time_column: loaded_at}
```

## Top level

| field | required | meaning |
|---|---|---|
| `contract_version` | yes | `2` |
| `pipeline_id` | yes | identifier; the contract file is `<pipeline_id>.yaml` |
| `sources` | yes | list of sources (below) |
| `destination` | yes | `{table, load_time_column?, mode?}`: the table this pipeline loads. Where the table is kept (a local file, a cloud warehouse) is NOT in the contract: the workspace's storage setting decides (`pa storage show`), so the same contract loads either. Contracts written before this (with `type` and `path`) are rewritten by `pa contracts migrate`. `load_time_column`: the column holding each row's load time, which run-health uses to judge whether the table is fresh; without it that check does not apply. `mode` (runtime contracts only): `full_refresh` (the default) or `incremental` (by source period). `incremental` is written by `pa pipelines load-mode <id> incremental` after the independence test passed, not by hand (docs/runtime.md, "Load modes") |
| `orchestration` | runtime pipelines | `{schedule, start_date, retries?, retry_delay_minutes?}`: makes this a **runtime contract** ([docs/runtime.md](runtime.md)): the DAG is built from it, `steps` are not allowed and `validation_checks` must use the typed check types |
| `references` | no | referential pairs (below) |
| `brief`, `created`, `version`, `change_log` | no | provenance. Healing requires that a changed contract raises `version` and adds a `change_log` entry |
| `steps` | no | `[{id, file, function, description}]`: the functions of a pipeline written before the runtime. Not allowed in a runtime contract |
| `validation_checks` | runtime: yes | `[{id, type, description, params}]`: assertions about the **destination table**, run before the table is swapped in. They are never source checks. In a runtime contract each `type` is one of the [runtime check types](runtime.md#contract-additions-for-runtime-pipelines) with exactly its parameters. A `referential_integrity` entry is an error: write it under `references` An entry may also hold `stated` (the owner's words for a limit, which have to stand in `brief`), `confirmed` (who confirmed it, when) and `assumed` (`true` or `false`, for a `custom` check): see [Rules that were assumed](#rules-that-were-assumed) |
| `build` | no | `{test_db, attempts_used, status}` from the generation run |
| `quarantine` | no (runtime contracts) | row rules that **contain** instead of block, per source ([Quarantine](#quarantine)). Absent by default: a new pipeline blocks |
| `optional_columns` | no (runtime contracts) | `{source id: [column, ...]}`: columns of that source's `expected_schema` a file may lack ([Optional columns](#optional-columns)) |
| `kind` | no (runtime contracts) | which kind of pipeline builds the table: `python` (the default: one Python program, [docs/runtime.md](runtime.md)) or `dbt` ([A dbt pipeline](#a-dbt-pipeline)) |
| `models` | no (`kind: dbt`) | `{cleaned: [table, ...], ready: [table, ...]}`: the tables the pipeline keeps in the cleaned and the ready layer. Left out: one cleaned table per source, and the destination table |
| `zones` | no | `stated`: every source of this contract whose moments carry no offset says whose clock they are (`time_zone`). A new contract has it; one from before is read as it was, and the page of the source says that its clock is not known |
| `ignored_columns` | no (runtime contracts) | `{source id: [column, ...]}`: columns the source delivers that a person decided this pipeline does not load ([A new column](#a-new-column)) |

## Quarantine

By default a bad row blocks the load: a validation check fails and the table keeps its last good
state. A contract may instead declare that the rows a rule selects are **set aside**: they never
reach the transform, the good rows load, and the rows set aside are kept in the warehouse table
`_pa_quarantine` with the reason, source file, period and original values
([docs/runtime.md](runtime.md#quarantine)).

```yaml
quarantine:
  - id: temperature_impossible        # identifier, unique in the contract
    source: readings                  # a source of this contract
    rule: out_of_range                # out_of_range | null | orphan | frozen_run | unparseable | padded | repeated | named
    column: temp_c
    min: -40                          # out_of_range: min, max, min_exclusive, max_exclusive (at least one)
    max: 60
    max_fraction: 0.02                # required: the largest share of ONE file's rows this rule may set aside
    description: sensor glitches      # optional
```

| rule | parameters | selects |
|---|---|---|
| `out_of_range` | `column`, bounds | rows whose numeric value is outside the bounds |
| `null` | `column` | rows where the column is null (or a null token) |
| `orphan` | `column`, `parent: [{source, column}, ...]` (sources of this contract) | rows whose value is in none of the parent columns as read by the same run |
| `frozen_run` | `columns`, `min_run` (the source needs `series`) | per entity in time order, `min_run` or more identical readings in a row: every reading of the run **after its first** (the first is the last value that was measured) |
| `unparseable` | none (format `jsonl`) | lines the reader cannot parse, kept with their raw text |
| `padded` | `column` | rows whose text value has whitespace before or after it |
| `repeated` | none | rows identical to an earlier row of the source in every delivered column (the first is kept) |
| `named` | `file`, `rows`, `same` | the rows of one file a person chose to leave out (the first row is 1), each only while its content is what the person saw (`same`: one mark per row). Written by "Leave out rows" (`healing/leave_out.py`), never by hand |

Rules:

* `max_fraction` is part of what a person approves. When a rule would set aside a larger share of
  any one file, the check `quarantine_bound:<rule id>` fails and the run stops: nothing loads and
  nothing is set aside. A flood of bad rows is a broken file, not a few bad rows.
* Lines a reader cannot parse are never skipped silently. Without an `unparseable` rule for the
  source, the check `unparseable_lines:<source id>` fails the run.
* A rule is added by a healing proposal of kind CONTAIN, which a person approves. Its validation
  proves that exactly the rows the incident's findings select are set aside and that the rest of
  the table is unchanged.
* `quarantine` and `optional_columns` are declared per pipeline, at the top level: two pipelines
  reading the same source may treat its rows differently, and the source declaration they share
  stays identical.

## Optional columns

```yaml
optional_columns:
  shipments: [hub_code]
```

A column listed here stays in the source's `expected_schema` (type and all) but a file may lack
it: the runtime reads it as null there, and detection does not raise `schema.missing_column` for
this pipeline. Marking a column optional is a contract change a person approves; healing accepts
it only when **nothing uses the column**: the pipeline is run with the column removed from every
file and with the column filled in every record, and both runs must pass every check and build the
same table. If a destination column or a check depends on it, the incident is escalated instead.
A column a proposal itself adds to `expected_schema` (see below) may be optional without that
proof: files from before it appeared do not have it.

A source's declaration may name **other names a file may give a declared column**:

```yaml
    aliases:
      fare_eur: [fare]          # a file that calls it `fare` is read as fare_eur
```

Every reader honours it: the Python runtime's reader (as if the module passed `aliases=`), a dbt
pipeline's landing and its cleaned table (the declared column is read from whichever name the file
has), and detection (a declared other name is not a missing, new or renamed column). It is how a
renamed column is fixed in the declaration, which is the only fix a dbt pipeline has for it: a
file without a declared column is refused when it is landed. When the values under the other name are in
another unit, the entry says how they become the column's own: `fare_eur: [{name: fare_cents, divide_by: 100}]`
(or `multiply_by`). A pair a proposal adds is compared with what the column held before; where the content
differs, the proposal states why, or that is an objection to it.

A column's key in `expected_schema` is its permanent identity ([columns.md](columns.md)): a rename adds a
name under `aliases` and never changes the key. The name the raw and cleaned layer keep a column in
follows from it by a rule. `stored_names: {column: name}` settles it where the rule would give another
one, for example because a column it was told apart from is gone.

A source's own declaration may also list `optional_columns: [column, ...]` (a list, beside its
`expected_schema`). That says it once for every pipeline that reads the source, which is what a
shared declaration (`contracts/shared/sources.yaml`) needs: a column added to a shared source is
absent from the files before it appeared for every reader, not only for the pipeline that asked
for it. Both lists count; a pipeline's own list may add columns, never take one away.

## A new column

When a file carries a column the contract does not know, a person decides (the treatment policy's
default for this kind of finding is "ask me first"); until then the pipeline loads as before.

* **Ignore it**: the column is recorded under `ignored_columns` (never a column of
  `expected_schema`), the contract's version is raised and its change_log names the person. The
  pipeline module is unchanged; the staged contract is validated on the full data before it is
  installed. Detection does not raise the column again for this pipeline.
* **Load it**: the healing agent proposes the change (the column in `expected_schema` and
  `optional_columns`, carried through the pipeline into the destination). Validation proves that
  every column the table had is unchanged, row for row, and that the added column holds exactly
  the delivered values. A person approves the proposal like any other.

```yaml
ignored_columns:
  shipments: [driver_note]
```

## Source

| field | required | meaning |
|---|---|---|
| `id` | yes | identifier, unique in the workspace. A source is declared once; one that several pipelines read is a [shared source](#shared-sources) |
| `format` | yes | `csv`, `jsonl`, `json`, `xlsx` or `sqlite` |
| `path_pattern` | yes | `${DATA_ROOT}/...`, with [date tokens](#path-patterns-and-periods) for a dated source. No glob characters and no `#` |
| `reader` | sqlite: yes | [reader options](#reader-options) for the format |
| `schedule` | yes | [schedule](#schedule) |
| `expected_schema` | yes | `{column: type}`; type is one of `string int64 float64 bool date datetime`. It describes the **source** values, so a Yes/No column is `string` |
| `delivery` | no | `incremental` (default): each period brings new records, so a period identical to the previous one is stale. `snapshot`: each period re-delivers the full current state |
| `max_unchanged_periods` | snapshot: yes | how many consecutive previous periods a snapshot may stay identical: an integer, or `learned` (the longest run in the history) |
| `unique` | no | list of key column lists; each list must be unique within one date's data (every file of a calendar date together: hourly files of one day count as one) |
| `critical_columns` | no | columns whose problems are critical (renamed, null spike, orphan, ...) |
| `formats` | no | `{column: regex}`: a string column's values must match (a date-format drift shows as a type change) |
| `null_tolerance` | no | `{column: 0..1}`: allowed absolute rise of the null rate over its learned baseline, replacing the generic threshold. `1.0` exempts a free-text column |
| `ranges` | no | `{column: {learn, min, max, min_exclusive, max_exclusive}}` for numeric columns. `learn: true` checks against the envelope learned from the history. Declared bounds are hard limits and are intersected with the learned envelope. A column absent here is not range-checked |
| `missing_values` | no | `{column: [texts]}`: what stands for "no value" in a column (e.g. `NA`), of text too. The raw layer keeps the text; the cleaned layer, so every table, and every check read it as empty |
| `read_as_values` | no | `{column: [texts]}`: in a column of text, a word usually taken for "no value" (`nulls.null_tokens` in `detection/config.yaml`) that is a value there. Not together with `missing_values` for the same word |
| `roles` | no | `{column: role}`: what a column is, when the values alone do not say it ([columns.md](columns.md#roles)). It counts before what was learned |
| `parts` | when the pattern names parts | `{part: [values]}`: the known values of each [part of the path](#a-part-of-the-path-is-a-column); a file with another value has no place until a person accepts it |
| `earlier` | no | how the source was delivered until a day ([How a source was delivered changes](#how-a-source-was-delivered-changes)) |
| `time_zone` | when a moment is written without an offset | whose clock it is: the name of a zone (`Europe/Paris`, `UTC`), or `unknown` when the owner cannot say ([columns.md](columns.md#moments)) |
| `written_as` | no | `{column: [patterns]}`: how the dates of a `date` or `datetime` column are written when the year does not come first ([columns.md](columns.md#moments)) |
| `closed_sets` | no | columns whose values must come from the set learned from the history (closed value sets) |
| `ordering` | no | `{time_column, within_period, sorted}`. `within_period`: every timestamp falls inside the file's period (or the JSON document's declared window). `sorted`: the timestamps are non-decreasing |
| `series` | no | `{entity_column, time_column, value_columns}`: one row per entity per reading. Enables the series checks: cadence gaps (an entity silent for `gap_multiple` × its learned interval, or an always-on entity missing) and flatlines (a value column constant for `flatline_min_run` readings) |
| `ready` | no | when a file of the source is [ready](#ready) to be read: a settle time, a completion signal, or a table's change signal |
| `observed` | no | build-time notes from generation (`files, total_rows, null_rates, rows_per_file, key_candidates, layout`). Shown to people, **never read by checks** |

### Shared sources

A source used by more than one pipeline is declared **once**, in `contracts/shared/sources.yaml`,
and each contract that reads it names it by id:

```yaml
# contracts/shared/sources.yaml
sources:
  - id: orders_csv
    format: csv
    path_pattern: ${DATA_ROOT}/crm/orders_{YYYY}-{MM}-{DD}.csv
    ...                               # exactly the fields of a source declaration

# contracts/orders.yaml and contracts/delivery.yaml
sources:
  - {shared: orders_csv}
  - id: something_only_this_pipeline_reads
    ...
```

* Reading a contract puts the shared declaration in the place of the reference, so the runtime,
  detection, learning and healing see an ordinary contract. A source's learned values, its
  incidents and the evidence of what was evaluated are keyed by its id and its declaration, not
  by the file that holds the declaration.
* Two declarations of one source id, or of the same files under two ids, are an error, whether or
  not they agree. `pa contracts shared` lists the shared sources and who reads them;
  `pa contracts share` is the deterministic converter that moves every source declared in several
  contracts (identically) to the shared file and leaves references. It does not choose between
  declarations that differ.
* Generation reuses what exists: a source that is declared already is referenced, never declared
  again. If the staged contract declares it anyway, its declaration is replaced by the reference;
  if the existing declaration was inside another pipeline's contract, the install moves it to the
  shared file and that contract keeps a reference (what it resolves to is unchanged).
* A pipeline holds only a reference, so replacing one pipeline never touches what the others
  read: the contract set is valid before, during and after. One pipeline's generation job cannot
  change a shared declaration (validation refuses it): changing one is a change for every pipeline
  that reads the source.
* A finding about a file of a shared source is **one** finding, with one healing run and at most one
  proposal, whichever pipelines read it. That proposal may change the shared declaration and the
  models of every pipeline that reads it; it is tried for each of them (a table it does not concern
  must be built as before) and approved once.
* A renamed column is paired with the declared one by name first (equal but for capitals and
  separators), then by content, then by likeness of the names, and only then by position. The
  finding says which. A column every reader ignores may be renamed: the load goes on, and the new
  name is recorded as ignored.
* Removing the last pipeline that reads a shared source removes its declaration too.
* An incremental pipeline's fingerprint covers the shared declarations it references: a change to
  one rebuilds every period of the pipelines that read it.

### Reader options

| format | options |
|---|---|
| csv | `delimiter` (1 char, default `,`), `quotechar`, `encoding` (default utf-8, BOM tolerated), `header` (default true; `false` = columns in `expected_schema` order) |
| jsonl | `encoding` |
| json | `encoding`; `records_path` (dotted path to the records list; default: the document itself is the list); `record_count_path` (declared count: fewer records than declared = truncated); `generated_at_path`; `window_start_path` + `window_end_path` (the document's own period, used by `ordering.within_period`) |
| xlsx | `sheet` (default: the first sheet), `header_row` (1-based; default: found by matching column names) |
| sqlite | `table` (required) |

### Schedule

| field | meaning |
|---|---|
| `cadence` | `hourly`, `daily`, `weekly`, `monthly`, `quarterly`, `yearly`, `irregular` or `static` |
| `period` | `filename` (the period comes from the date tokens in `path_pattern`) or `none` (an undated source; only with `static`) |
| `weekday` | weekly only, required: the day the file is due (0 = Monday) |
| `available_after_hours` | required for every cadence but irregular and static: when a file is due, in hours after its period starts (weekly: after midnight of the due day). For a month, a quarter or a year it covers the length of the period itself. Irregular: optional |
| `rhythm` | what was said of how often it comes where the files' names do not show it: `monthly`, `quarterly`, `yearly` or `once` with cadence irregular (files named by a day), `once` or `replaced` with cadence static |
| `said` | the owner's own words for it, or `nobody` when there is one file and nobody said whether another one comes |
| `lateness_tolerance_hours` | hours past due before a file counts as late (default: the generic threshold) |
| `max_silence_days` | irregular only: days without any file before that counts as silence |

A `sqlite` source is read in place and must be `static`. A schedule that is missing, incomplete or
inconsistent with its pattern's tokens is a validation error. Nothing is guessed from folder names.

## Ready

A file is read (by detection and by the pipeline) only when it is **ready**: it has stopped changing
and it is whole (`pipeline_agent/readiness.py`). The optional `ready` block of a source says how
that is known for this source; without it the workspace's settle time applies
(`workspace.yaml: detection.settle_seconds`, default 10).

```yaml
ready: {settle_seconds: 120}                       # a spreadsheet a person saves, an export appended in chunks
ready: {signal: marker, marker: "{file}.done"}     # the writer drops a marker beside the file when it is done
ready: {signal: checksum, checksum: "{file}.sha256"}
ready: {signal: record_count}                      # JSON with reader.record_count_path
ready: {change: {kind: last_value, column: updated_at}}   # a table: watched through this value
```

| field | meaning |
|---|---|
| `settle_seconds` | the file's size, modification time and content must be unchanged for this long (wall clock) |
| `signal` | a completion signal decides **instead of** the settle time: `marker` (the marker file exists), `checksum` (the checksum file holds the file's md5, sha1 or sha256), `record_count` (the count at `reader.record_count_path` equals the records in the document) |
| `marker`, `checksum` | the signal file's name, beside the data file: `{file}` is the data file's name, `{stem}` its name without the extension. Defaults `{file}.done`, `{file}.sha256` |
| `change` | a table source (`format: sqlite` with `reader.table`): what counts as a change. `kind: file` (default: the file's own change), `row_count`, or `last_value` with `column` (the largest value of that column). A write that leaves the value alone is not a change |

Whole means, per format: delimited text whose final record is complete; line-delimited JSON whose
last line parses; a JSON document that parses and holds its declared record count; a spreadsheet
whose archive and declared sheet open; a database file that opens with no write in progress. This
is judged by the same reader the checks and the pipeline use.

A file that is not ready is *arriving*: no check runs on it, no run reads it, nothing is raised. If
it is still not ready when `lateness_tolerance_hours` has passed on the workspace clock (a file
with no due time: that long after its last change), it is an incident that holds the load:
`freshness.incomplete_file` when it never settled or its signal never came, and the reader's
`freshness.truncated_file` / `unreadable_file` / `empty_file` when it settled but is not whole. The
incident resolves by itself when the file becomes ready. `ready` is not part of the identity of a
shared source's checks.

## Path patterns and periods

A dated source names each file's period with tokens in braces:

| token | meaning |
|---|---|
| `{YYYY}` `{MM}` `{DD}` | calendar year, month, day |
| `{HH}` | hour 00–23 |
| `{GGGG}` `{WW}` | ISO week-based year, ISO week number |
| `{Q}` | number of the quarter, 1 to 4 |

Tokens may appear anywhere in the relative path, folders included (`{YYYY}/{MM}/{DD}/dump.jsonl`),
each at most once. Each cadence needs a particular set of tokens:

| cadence | tokens |
|---|---|
| hourly | `{YYYY} {MM} {DD} {HH}` |
| daily | `{YYYY} {MM} {DD}` |
| weekly | `{GGGG} {WW}`, or `{YYYY} {MM} {DD}` (named by the due date) |
| monthly | `{YYYY} {MM}` |
| quarterly | `{YYYY} {Q}` |
| yearly | `{YYYY}` |
| irregular | `{YYYY} {MM} {DD}`, optionally `{HH}` |
| static | none |

Names with the year last (`{DD}-{MM}-{YYYY}`, `{MM}.{DD}.{YYYY}`) are proposed by the first screen only
when the names together make the order certain (a number above 12 in one of the two places, never in
both); otherwise the files are refused with that reason.

Examples: `rentals_{YYYY}{MM}{DD}.csv` (YYYYMMDD), `events_{YYYY}-{MM}-{DD}T{HH}.json`,
`summary_{GGGG}-W{WW}.xlsx`, `report_{GGGG}W{WW}.csv`.

Expected files per day D:
- **hourly**: 24 files, one per hour of D.
- **daily**: D's file.
- **weekly**: on the due weekday, the file of the ISO week containing D.
- **monthly, quarterly, yearly**: on the first day of the month, quarter or year, its file. It is due
  `available_after_hours` after that day begins.
- **irregular**: whichever files are named for D. No file is expected, so silence is judged by `max_silence_days`.
- **static**: the one file, every day.

### A part of the path is a column

A token in small letters is a part of the path that says something about its rows:

```yaml
path_pattern: ${DATA_ROOT}/meters/{site}/{site}_{YYYY}-{MM}-{DD}.csv
parts:
  site: [north, harbour]
```

Every folder is one site, and the source has a column `site` with that text (declare it in `expected_schema` as
a string). A part may stand more than once, each time with the same text. Every known value is expected at every
period. A new one is told and is not taken in unseen: it is added to `parts` by a change a person approves.

### How a source was delivered changes

```yaml
path_pattern: ${DATA_ROOT}/sales/export_{YYYY}{MM}{DD}.csv      # how it is now
schedule: {cadence: weekly, weekday: 0, period: filename}
earlier:                                                       # how it was, until a day (that day included)
  - {until: "2027-03-31", path_pattern: "${DATA_ROOT}/sales/sales_{YYYY}{MM}{DD}.csv", weekday: 2}
```

An entry says only what was different then: `path_pattern`, `weekday`, `cadence`,
`available_after_hours`. Every file is judged by what
was so on the day its own name carries. The columns of both times are one declaration: other names go into
`aliases`, a column only one of them has into `optional_columns`.

This changes in two ways, and both end in the same trial and the same approval. When files arrive that have no
place, or whose columns are others, the healing agent proposes the new declaration with its reasons. And the
owner can say it on the page of the source (Data, then the source, "How it is delivered"): the expected
day, the name pattern, the clock. Either way every file in the folder must have a place under the new
declaration, and nothing changes before a person approves it.

## References

```yaml
references:
  - child:  {source: <source id>, column: <column>}
    parent: [{source: <source id>, column: <column>}, ...]   # the union of the parents' values
    description: ...
```

One syntax: sources are named by id, so a reference may cross pipelines. The validator checks that
every named source exists in the workspace and has the column. A child value is an orphan when it is
absent from every parent's history up to its date. The check is skipped for a day when a parent's
recent files are missing, unreadable or a stale re-send, because absence proves nothing then. If one
contract is loaded without the contracts that declare its parent sources, its references are
skipped and counted, never guessed.

## Learned values

`pa learn` writes `<workspace>/learned/<source_id>.yaml` for each source, with provenance (data
root, date span, periods read, method) and the number of periods behind each value. The history may
contain bad periods, so each value comes from a robust estimator. The contamination each estimator
tolerates is documented in `pipeline_agent/detection/learn.py`.

| value | used by | from |
|---|---|---|
| `row_count` | volume | robust extremes of per-period row counts |
| `null_rates` | nulls | median per-period null rate per column |
| `value_ranges` | value_range (`learn: true`) | robust extremes of per-period minima / maxima |
| `closed_sets` | referential (closed sets) | values seen in ≥ 2 periods; checked only if the set has stopped growing |
| `series` | series | median reading interval, always-on entities |
| `text_hygiene` | hygiene | per text column: largest share of padded values; a vocabulary when few values recur and cover the column, and the largest share of values written differently from it |
| `unchanged_runs` | stale (`max_unchanged_periods: learned`) | longest identical run |

A check that needs a learned value stays **warming up** until the value was learned from at least
`learning.min_periods` periods. `pa detect status` and the pipeline page show, for each source and
check family, whether the family is active, warming up or not applicable, and why.

### Limits follow the deliveries

The learned values are the start. Once as many deliveries lie before a file as the values were
learned from, its limits for row counts, value ranges, empty values and (where nothing identifies a
row) repeated rows come from the accepted deliveries before it (`pipeline_agent/detection/limits.py`,
settings under `limits:` in `detection/config.yaml`; no LLM):

* the extremes of the newest window (90 days, 52 weeks, 672 hours), after deliveries far outside the
  rest are left out, widened by the check's margin and by the growth seen lately. One tiny or huge
  delivery sets no limit;
* a lower limit always exists: fewer rows than 60 % of the usual level is a finding, unless dips
  like it are ordinary, or come at the same place in the week, month or year;
* a delivery that was flagged does not teach the limits, unless somebody says it is normal: closing
  its finding because nothing was wrong writes a line in `policy/normal.jsonl`. The Rules page lists
  them ("What counts as normal by now") and takes each back.

A file is judged only against what came before it. What was there when the source was first looked at
is history: its findings are on record and cost no healing run, for any table built later.

## A dbt pipeline

A contract with `kind: dbt` describes a pipeline whose tables are built by dbt
([docs/dbt.md](dbt.md)). Everything about its sources is declared exactly as for a Python pipeline,
and detection reads none of the difference. What changes is who builds what:

```yaml
contract_version: 2
pipeline_id: trips
kind: dbt
sources: [...]                         # as for any pipeline
orchestration: {schedule: "@daily", start_date: "2027-03-01"}
destination: {table: trips, load_time_column: ingested_at}
models:                                # optional: these are the defaults
  cleaned: [rides, dock_feed]          # one typed table per source, written by the system
  ready: [trips]                       # pipelines/trips/models/trips.sql
validation_checks:
  - {id: ride_ref_unique, type: unique, params: {columns: [ride_ref]}}
  - {id: capacity_known, type: custom, description: ...}   # pipelines/trips/tests/capacity_known.sql
```

* **raw**: every source is landed as delivered in a table named after the source (every delivered
  column as text, plus `_source_file`, `_period`, `_row`, `_delivery`). Nothing in the contract
  configures it.
* **cleaned**: one table per source, named after the source, built from its `expected_schema` by a
  model the system writes (`cleaned_<source>`): every declared column as its declared type, every
  other delivered column as text, with `_source_file` and `_period`.
* **ready**: the tables named under `models.ready`, each built by `pipelines/<id>/models/<table>.sql`.
  `destination.table` is one of them; it is the table the checks are about and the one the run
  record names. A helper model is named `<id>__<something>` and is not kept as a table.
* `validation_checks` use the same typed check types with the same parameters. Each runs as a dbt
  test on the destination table before anything is published; a `custom` check is the query
  `pipelines/<id>/tests/<check id>.sql`, which selects the offending rows.
* `destination.load_time_column` is added by the runtime when the table is published, as for a
  Python pipeline: a model must not produce it.
* Not available: `destination.mode` (a dbt pipeline builds whole tables; raw is loaded by period
  whatever the contract says), `quarantine` and `steps`. `optional_columns` works as described
  above: a file may lack such a column, which is then empty in cleaned.

## Validation

`pa contracts validate` fails (exit 1) on any error. It checks:

- **The schema**: every field above, unknown fields, types, cadence/token consistency, that no
  source (and no set of files under two ids) is declared twice, that every `{shared: id}` names a
  declaration in `shared/sources.yaml`, and that references resolve.
- **The data root**: the pattern matches files, and every matching name parses to a period that is
  due. A sample of files (first, last and three between) is readable with the declared reader
  options and has the declared columns. JSON paths, the xlsx sheet and the sqlite table resolve.
  Ordering and series time columns hold ISO timestamps.

The validator never opens files matching the workspace's `restricted_files`.

## Friendly names and meanings

`contracts/shared/names.yaml` holds what a person calls each source, ready-to-use table and column:
a short `name`, a one-line `meaning`, one line on what a `row` is, and per column a `name` and a
`meaning` (pipeline_agent/names.py). The plain pages and the notices use them in place of ids; the
engineer view keeps the ids. `pa names show | validate | apply --file F` and `pa contracts validate
--all` check them against the contracts (every id must be declared, every text one short line), and
`pa dbt sync` copies them into the workspace's dbt project as descriptions.

They are words only. The file is beside the contracts and not inside one because a contract's bytes
decide whether a table is built again; nothing that loads, checks or detects reads the names, and
the dbt project's fingerprint is taken before the descriptions are written (tests/test_names.py).

## Rules that were assumed

A check that limits values (`range`, `accepted_values`, `format` with a pattern, or a `custom` check that says `assumed: true`)
is an assumption of whoever wrote it, until its entry holds the owner's own words for it (`stated`, and they stand in the
`brief`) or the owner confirmed it (`confirmed`). Every load makes the check. When rows break it, they are loaded, the load
succeeds, and the finding `result.assumed_rule:<check id>` tells how many they are and what they hold. The owner answers on
that finding or on the page of the table, under "Rules I assumed":

* **The rule is right**: `confirmed` is written into the entry. From the next load on, a load that breaks it stops.
* **These rows are real**: the entry is taken out.
* Closing the finding leaves the rule as one that only tells, and up to that many rows are no finding again.

Approving a change that writes such a rule confirms it: the review page shows the rule and asks for it by name. Checks that
follow from what the table is (`unique`, `not_null`, `columns`, `row_count`, `foreign_key`, `reconcile`, a `format` of dates)
stop a load as before. (`pipeline_agent/assumed.py`)
