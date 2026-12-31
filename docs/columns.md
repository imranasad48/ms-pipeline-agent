# Columns

A column of a source is one thing from the moment it is first seen. Its names belong to it and can change;
the column does not. The code is `pipeline_agent/columns.py`.

| name | where | what it is |
|---|---|---|
| identity | the key in the source's `expected_schema` | the name it was first declared under; never changes |
| delivered | the key and its `aliases` | every name files give it, exactly as written |
| stored | rule, or `stored_names` | the column of the raw and the cleaned table; an identifier, unique in the source |
| shown | `contracts/names.yaml` | what people call it |

Checks, row rules, learned values, answers, ignored columns and models refer to the identity or to the
stored name, which follows from it. So a rename is one change: a delivered name is added to `aliases`.

## The rule for stored names

Letters, digits and underscores stay, every other sign becomes an underscore. A name that is taken by another
column of the source has its signs written out in words (`Rate<5` → `Rate_less_than_5`); if that is taken too, a
number is added. The column that was there first keeps its name. A proposal that would change the stored name
of a declared column is refused, with the line that settles it.

## The register

The raw layer records which delivered name is kept under which stored name (`_pa_columns` in its record), once,
before the first rows of the column are written. A column no contract declares is on it too. In a workspace
from before the register, it is made at the first load from the contract and from the columns the landings
recorded; the raw table stays as it is.

## Columns without a name, and names used twice

The reader calls a column the file gives no name `(no name)`, a second one `(no name) (2)`. A name the header
repeats is `name (2)` the second time. They are columns like any other: they are loaded, and a person can
ignore, map or rename them.

## Roles

What a column is, decided from its values and never from its name (`pipeline_agent/roles.py`): identifier, running
number, moment in time, measurement, category or free text. The profile states it at setup, `pa learn` settles it from
the whole history (`learned/<source>.yaml`, `roles`), and the page of the source shows it with the reason. The
contract may say otherwise (`roles:`); then the contract counts.

The checks apply by role. No usual range is learned for an identifier, a running number or a moment, and no "highest
so far" is told about them; only a measurement can be stuck at one value. Two numbers are never two spellings of one
word.

A text that stands for "no value" does not make a column of numbers a column of text: it is written into the contract
(`missing_values`) when everything else in the column is a number or a date, and the text is one of the usual ways to
write it (`nulls.missing_words` in `detection/config.yaml`) or has no letter or digit.
The same word then stands for "no value" in the source's columns of text too, unless it is written like most of the other
values there (a code among codes): then it stays, and is a question for the owner on the source's page.

## Moments

A date or time is kept as text in the raw layer, as it was delivered. The cleaned layer reads it by the declaration
(`pipeline_agent/moments.py`, and the same rules in SQL in `dbt/lib/macros/pa_types.sql`):

* `written_as: {column: [patterns]}` says how it is written when the year does not come first, with the tokens
  `YYYY YY MM MMM DD hh mm ss AP`, for example `DD/MM/YYYY hh:mm`. Text that begins with the year is always
  understood beside them.
* `time_zone` of the source says whose clock a moment without an offset is. In the cleaned layer it gets the offset
  its zone had then, so the clock time stays readable and the instant is exact. An hour the clock goes through twice
  is taken as the second one.
* `time_zone: unknown` means that the owner cannot say. The clock time is kept, and no table may keep it as an
  instant: the macro `pa_instant` refuses it with that reason.

A moment without a zone is never taken for world time by itself.
