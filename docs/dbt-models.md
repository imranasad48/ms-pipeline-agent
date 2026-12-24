# Writing a dbt pipeline

What the author of a dbt pipeline (the generation agent, or a person) writes, and the rules the
platform checks before it installs anything. How a run goes and what the platform writes itself is
in `docs/dbt.md`; the contract format is in `docs/contract.md`.

## The files

| file | what it is |
|---|---|
| `contracts/<id>.yaml` | the contract, with `kind: dbt` |
| `pipelines/<id>/models/<table>.sql` | the model of the destination table: one `select` whose columns are the table's columns, without the load-time column (the platform adds it) |
| `pipelines/<id>/models/<id>__<name>.sql` | optional helper models, to keep a long query readable. They are built inside the models that use them and are not kept as tables |
| `pipelines/<id>/tests/<check id>.sql` | one file per `custom` check of the contract: a `select` that returns the offending rows of the table (no row = the check passes) |

Nothing else. The platform writes `pipelines/<id>/pipeline.py`, the DAG file, the cleaned model of
every source, the tests of every typed check, the macros and the dbt project around them.

## What a model reads

A model reads **cleaned** tables only, one per source of the contract:

    {{ ref('cleaned_<source id>') }}

A cleaned table has one column per column of the source's `expected_schema`, cast to its declared
type, plus three columns the platform adds:

| column | what it holds |
|---|---|
| `_period` | the period of the file the row came from, as the file name states it (text) |
| `_source_file` | the file's name (text) |
| `_row` | the row's position in its file, counted from 0 (whole number) |

Types in cleaned: `string` is text; `int64` a 64-bit whole number; `float64` a 64-bit float; `bool` a
boolean; `date` and `datetime` are **text** in ISO form (`2027-03-01`, `2027-03-01T08:30:00+00:00`),
exactly as the source's reader normalises them, so a model that only carries a date through needs
no cast. A value that was empty in the file is null. Rows are in no order: when "first" or "last"
matters, say by what: `_period, _source_file, _row` is the order the files were written in (file
after file, row after row), or a timestamp of the data.

A column whose name in the source is not a plain identifier (spaces, dots, other signs) has those
characters as underscores in cleaned (`Unit Price` is `Unit_Price`). A column the source delivers
and the contract does not declare is there too, as text.

A model may also read another model of the same pipeline (`{{ ref('<id>__<name>') }}`). It never
names a schema, a dataset, a file or a raw table, and never uses `source(...)`.

## SQL that runs everywhere

The same model is built by DuckDB (local storage and every test without network) and by BigQuery.
Write plain SQL that both accept, and use the platform's macros wherever the two differ.

Safe in both: `select`, `with`, `join` (inner, left, full, cross), `where`, `group by`, `having`,
`union all`, `case`, `coalesce`, `nullif`, `count`, `sum`, `min`, `max`, `avg`, `count(distinct x)`,
window functions (`row_number`, `rank`, `lag`, `lead`, `first_value`, `last_value`, `sum(...) over`),
`lower`, `upper`, `length`, `substr(x, start, n)`, `replace(x, a, b)`, `concat(a, b)`,
`round(x, n)`, `abs`, `exists`, `in`, `between`, `is null`, `like`, `cast(x as <type from pa_type>)`.

Use the macro, never the engine's own function:

| need | write |
|---|---|
| a type name in a cast | `cast(x as {{ pa_type('string') }})`; kinds: `string`, `int64`, `float64`, `bool`, `date`, `timestamp` |
| a cast that gives null instead of failing | `{{ pa_try('x', pa_type('int64')) }}` |
| the instant of an ISO date-time text (any offset; none means UTC), comparable, null when it cannot be read | `{{ pa_instant('x') }}` |
| the calendar date of an ISO date or date-time text | `{{ pa_date('x') }}` |
| the workspace's day ("today"), as ISO date text. Never `current_date` or another clock of the engine: the workspace may replay a history or live in another time zone | `{{ pa_today() }}`; in another macro: `{{ pa_days_between(pa_today(), 'expiry_date') }}` |
| whole days from one ISO date text to another | `{{ pa_days_between('earlier', 'later') }}` |
| seconds (a float) from one ISO date-time text to another | `{{ pa_seconds_between('earlier', 'later') }}` |
| does text contain a match of a regular expression (anchor with `^` and `$` for the whole value) | `{{ pa_matches('x', '^[A-Z]{2}-[0-9]+$') }}` |
| replace every match of a regular expression | `{{ pa_regex_replace('x', '\\s+', ' ') }}` |
| the text without the white space around it (spaces, tabs, line ends, non-breaking spaces: what Python's `strip()` removes). Never `trim`: each engine removes different characters | `{{ pa_strip('x') }}` |
| null or blank text | `{{ pa_is_empty('x') }}` |
| whole-number division (towards zero) | `{{ pa_div('a', 'b') }}` |
| values of a group joined into one text, in an order | `{{ pa_string_agg('x', "', '", 'order_col') }}` |
| a text literal with quotes or backslashes in it | `{{ pa_quote("it's") }}` |
| a field of a JSON text, as text (null when it is not there) | `{{ pa_json_text('x', 'a.b') }}` |

Macro arguments are SQL text: a column is `'x'`, an expression `'t.amount * 2'`.

Not available (they differ or do not exist in one engine): `::` casts, `strftime`/`format_date`,
`date_trunc`, `datediff`/`date_diff`, `regexp_*`, `safe_cast`/`try_cast`, `string_agg`/`listagg`,
`qualify`, `pivot`, `ilike`, `//`, `%` on floats, `interval` arithmetic, `select * except/exclude`,
arrays and structs, user functions, any statement other than one `select`.

**Repeated rows.** A model removes a repeat only when it is identical in every column the source
delivers: `select distinct` of those columns (not of `_period`, `_source_file`, `_row`). Two rows that
share an identifier and differ in any other column are two records; keeping one of them loses the
other. A `row_count` check with `equals_distinct_of` on a source's `unique` key fails when that would
happen. Only a source with `delivery: snapshot` sends a record again in its newest state, and only
there does a model keep the latest.

Two habits matter for equal results:

- **Whole numbers stay whole.** `a / b` is a float in both engines; `count(*)` and sums of whole
  numbers are whole. Cast explicitly when a column must have a type.
- **Round money once, at the end**: `round(sum(x), 2)`.

## Checks

The typed checks of the contract (`row_count`, `unique`, `not_null`, `columns`, `accepted_values`,
`range`, `format`, `foreign_key`) need no file: the platform turns each into a dbt test on the
table. A `foreign_key` or `row_count` check that names a source reads that source's cleaned table.

A `custom` check is `pipelines/<id>/tests/<check id>.sql`: a `select` from `{{ ref('<table>') }}`
(and, when needed, cleaned tables) that returns the rows that break the rule. The platform also
tests, for every source, that every delivered line could be parsed and that every value fits the
type its column is declared with; a model does not repeat that.

## The contract of a dbt pipeline

As `docs/contract.md`, with `kind: dbt`. The destination is `{table, load_time_column}`: a dbt
pipeline builds whole tables, so there is no `mode`, and no `quarantine` and no `steps`.
