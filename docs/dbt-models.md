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
characters as underscores in cleaned (`Unit Price` is `Unit_Price`). Two names of one source that differ
only in signs or case are two columns: the one declared first has the plain name, the other has its signs
written out (`Rate>5` is `Rate_5`, `Rate<5` beside it is `Rate_less_than_5`). `stored_names` in the source
profile (`case/stored_names.json` in a repair) lists every column whose name differs. (docs/columns.md) A column the source delivers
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
| the instant of an ISO date-time text, comparable, null when it cannot be read. The second argument is the source the text comes from: a time without an offset is then read by that source's clock (`time_zone` in its contract). Where that clock is `unknown`, the build stops with that reason: keep the time as the text it is (it stays readable, sorts, and `pa_date` gives its day), and say in notes.json that it cannot be compared with the time elsewhere | `{{ pa_instant('x', '<source id>') }}` |
| a moment delivered as a number counted from 1970 (`'seconds'`, `'milliseconds'` or `'microseconds'`), as ISO date-time text with its offset, on the clock of its source where the contract names one; its day is `pa_date` of that. Never work out a calendar date by arithmetic | `{{ pa_from_unix('x', 'milliseconds', '<source id>') }}` |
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
| the rows of a relation once per entry of a list kept in one text (`a\|b\|c`, `a; b`, `["a", "b"]`), the entry in a column `entry`; a row without an entry stays once, with a null `entry` | `from {{ pa_entries(ref('cleaned_films'), 'genres', '\|') }} f` |
| a field of a JSON text, as text (null when it is not there) | `{{ pa_json_text('x', 'a.b') }}` |

Macro arguments are SQL text: a column is `'x'`, an expression `'t.amount * 2'`.

Not available (they differ or do not exist in one engine): `::` casts, `strftime`/`format_date`,
`date_trunc`, `datediff`/`date_diff`, `regexp_*`, `safe_cast`/`try_cast`, `string_agg`/`listagg`,
`qualify`, `pivot`, `ilike`, `//`, `%` on floats, `interval` arithmetic, `select * except/exclude`,
arrays and structs, user functions, any statement other than one `select`.

**Repeated rows.** Every delivered row counts, also one identical to another in every column. No model
and no custom check leaves a repeat out: only a person says that repeats are mistakes, and then the
contract's `quarantine` rule `repeated` sets the copies aside, with their count, before the models read
the source. Listing the different values of something (`select distinct product_code`) is no removal of
rows. Only a source with `delivery: snapshot` sends a record again in its newest state, and only there
does a model keep the latest.

Two habits matter for equal results:

- **Whole numbers stay whole.** `a / b` is a float in both engines; `count(*)` and sums of whole
  numbers are whole. Cast explicitly when a column must have a type.
- **Round money once, at the end**: `round(sum(x), 2)`. The platform writes every `round(x, n)` of
  models and checks so that the noise of adding floats is rounded away first: a table and its check
  round the same value to the same result.

## Checks

The typed checks of the contract (`row_count`, `unique`, `not_null`, `columns`, `accepted_values`,
`range`, `format`, `foreign_key`, `reconcile`) need no file: the platform turns each into a dbt test on the
table. A `foreign_key` or `row_count` check that names a source reads that source's cleaned table.

A `reconcile` check says what a column is the total of, for one delivered row:

```yaml
  - id: amount_is_all_of_it
    type: reconcile
    description: "the amounts add up to those of every delivered line"
    params: {column: amount, source: order_lines, equals: "quantity * unit_price", where: "status <> 'void'"}
  - id: lines_is_all_of_them
    type: reconcile
    description: "the lines add up to every delivered line"
    params: {column: lines, source: order_lines, equals: "1"}
```

The platform adds `equals` up over the source's cleaned table and compares it with the total of the
column at every load. `equals` and `where` use the columns of that source only and no function over
several rows. Declare one for every column that is a count or a sum of delivered rows.

A table that counts a delivered row once per entry of a list (a sale once per tag of its product) declares that
with `times`; the platform counts the entries itself, in the data. The list is in a column of the rows, or of
another source found by its key:

```yaml
  - id: sales_once_per_tag
    type: reconcile
    description: "every sale counts once for each tag of its product"
    params:
      {column: sales, source: sales, equals: "1", times: {list: tags, separator: ";", of: products, on: {product_no: product_no}}}
```

A row whose list has no entry, or whose key the other source does not have, counts once: keep it in the table
under a value of its own (`coalesce(entry, 'none')`, a `left join`). Write such a model with `pa_entries`.

A `custom` check is `pipelines/<id>/tests/<check id>.sql`: a `select` from `{{ ref('<table>') }}`
(and, when needed, cleaned tables) that returns the rows that break the rule. The platform also
tests, for every source, that every delivered line could be parsed and that every value fits the
type its column is declared with; a model does not repeat that.

## The contract of a dbt pipeline

As `docs/contract.md`, with `kind: dbt`. The destination is `{table, load_time_column}`: a dbt
pipeline builds whole tables, so there is no `mode`, and no `quarantine` and no `steps`.
