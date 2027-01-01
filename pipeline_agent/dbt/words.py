"""A ready model in the words of a warehouse, in a form the local engine can take apart (brief AC2, stage 6).

Where the rows of a table went is counted by taking its query apart (dbt/flow.py). The local engine does that, whatever
engine builds the table, and it can only take apart what it can read. The system's own macros write one expression for
each engine, and what they write for the local one a warehouse does not know: counts that held such an expression
were refused there, and nothing was counted.

So the model is put together a second time. Everything stays as it is, but for each of the macros that gives a value the
text stands that the WAREHOUSE gets, closed in one call the local engine reads and does not look into:

    pa_asis('safe_cast(substr(x, 1, 10) as date)')

and once a count is written, ``opened`` puts the text back in place of the call. The structure (what is read, joined,
filtered, grouped) is the same in both, so the steps of the one are the steps of the other."""
from __future__ import annotations

import re
from pathlib import Path

END = "__pa_words"
CALL = "pa_asis"
# the macros that give a value; the others give a type, a literal or a list of rows, and are written as for the local engine
VALUES = ("instant", "date", "days_between", "seconds_between", "from_unix", "regex_replace", "div", "json_text", "entry_count",
          "strip", "matches", "try", "finite", "is_empty", "cast", "fits", "iso_datetime")
HEAD = re.compile(r"\{%-? *macro pa_(\w+)\((.*?)\) *-?%\}")
LITERAL = r"'(?:[^']|'')*'"


def macros(folder: Path) -> str:
    """The file of macros the second model is put together with, made from the system's own two files."""
    text = "\n".join((Path(folder) / f).read_text() for f in ("pa_types.sql", "pa_sql.sql"))
    heads = dict(HEAD.findall(text))
    own = re.sub(r"\bpa_(" + "|".join(sorted(heads, key=len, reverse=True)) + r")\(", r"pab_\1(", text).replace("target.type", "'bigquery'")
    out = [own]
    for name in VALUES:
        given = ", ".join(a.split("=")[0].strip() for a in heads[name].split(","))
        out.append(f"{{%- macro paw_{name}({heads[name]}) -%}}{CALL}('{{{{ pab_{name}({given}) | replace(\"'\", \"''\") }}}}'){{%- endmacro -%}}")
    out.append(f"""{{%- macro paw_entries(relation, list, separator) -%}}
(select pa_l.*, unnest({CALL}('{{{{ pab_entries_of("pa_l." ~ adapter.quote(list), separator) | replace("'", "''") }}}}')) as entry from {{{{ relation }}}} as pa_l)
{{%- endmacro -%}}""")
    return "\n".join(out) + "\n"


def add(project: Path, pipeline_id: str) -> None:
    """Every model of the pipeline a second time, under its name with ``END``."""
    project = Path(project)
    (project / "macros" / "pa_words.sql").write_text(macros(project / "macros"))
    models = [f for f in sorted((project / "models" / "ready" / pipeline_id).glob("*.sql")) if "__kept__" not in f.stem]
    names = "|".join(re.escape(f.stem) for f in models)
    for f in models:
        text = re.sub(r"\bpa_(" + "|".join(sorted((*VALUES, "entries"), key=len, reverse=True)) + r")\(", r"paw_\1(", f.read_text())
        text = re.sub(r"(\bref\(\s*['\"])(" + names + r")(['\"]\s*\))", rf"\1\2{END}\3", text)
        f.with_name(f.stem + END + ".sql").write_text(text)


def _names(sql: str) -> str:
    """Names as the warehouse writes them, outside its literals."""
    return "".join(p if i % 2 else p.replace('"', "`") for i, p in enumerate(re.split(r"(\b[rR]?'(?:\\.|[^'\\])*'|'(?:\\.|[^'\\])*')", sql)))


def split(sql: str, held: dict | None = None) -> tuple:
    """(the query with a name in place of every closed text, {the name: the text, which may hold such names itself})."""
    held = {} if held is None else held

    def keep(m):
        inner, _ = split(m.group(1)[1:-1].replace("''", "'"), held)
        name = f"pa_closed_{len(held)}_"
        held[name] = _names(inner)
        return name
    return re.sub(r'"?\b' + CALL + r'\b"?\(\s*(' + LITERAL + r")\s*\)", keep, sql), held


def opened(sql: str, held: dict) -> str:
    """The query with every text back in its place. A list taken apart into rows is a join in the warehouse's words."""
    entry = re.compile(r"`?\bunnest`?\((pa_closed_\d+_)\) AS `?entry`?", re.I)
    while m := entry.search(sql):
        rest = re.sub(r"(\bAS `?pa_l`?)", lambda k: f"{k[1]} LEFT JOIN UNNEST({held[m[1]]}) AS entry", sql[m.end():], count=1, flags=re.I)
        sql = sql[:m.start()] + "entry" + rest
    while held and (found := re.search(r"pa_closed_\d+_", sql)):
        sql = sql[:found.start()] + held[found[0]] + sql[found.end():]
    return sql
