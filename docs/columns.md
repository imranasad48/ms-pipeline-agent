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
