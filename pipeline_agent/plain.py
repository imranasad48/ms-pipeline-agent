"""Plain language for what a person reads on the dashboard and in an email: what was seen, what
the system did, what it means for the data, and what the person can do. No internal state names.

One table of the kinds of finding (the part of a check id before the colon), used by the feed
(feed.py), the treatment policy (treatment.py), the incident page and the digest.
"""
from __future__ import annotations

import datetime as dt
import json
import re

# kind -> (short name, what was seen; {col} is the part of the check id after the colon)
KINDS = {
    "files.unplaced": ("A file I cannot place", "A file in your data folder belongs to no source I know, so its rows are in no table."),
    "freshness.missing_file": ("A file did not arrive", "A file that was due for this period did not arrive."),
    "freshness.late_file": ("A file arrived late", "The file for this period arrived later than its schedule allows."),
    "freshness.incomplete_file": ("A file is incomplete", "The file for this period is incomplete."),
    "freshness.empty_file": ("A file is empty", "The file for this period holds no records."),
    "freshness.truncated_file": ("A file is cut off", "The file for this period is not whole: some of it is missing."),
    "freshness.unreadable_file": ("A file cannot be read", "The file for this period cannot be read."),
    "freshness.silence": ("A source went silent", "Nothing has arrived from this source for longer than its schedule allows."),
    "stale.identical_to_previous": ("The same data was sent again", "The file for this period is identical to the previous period's."),
    "stale.unchanged_periods": ("Data stopped changing", "Several periods in a row hold exactly the same data."),
    "schema.new_column": ("A new column appeared", "The file has a column the pipeline does not know: {col}."),
    "schema.missing_column": ("A column is missing", "A column the pipeline expects is missing from the file: {col}."),
    "schema.columns_changed": ("The columns of a file changed", "The file does not have {gone} the pipeline expects, and has {new} it does not know."),
    "schema.renamed": ("A column was renamed", "A column appears under another name: {col}."),
    "schema.type_change": ("A column changed its type", "The values of {col} are no longer of the expected type."),
    "schema.column_order": ("Columns are in another order", "The file's columns are in a different order than before."),
    "schema.layout": ("The layout of a file", "How the columns of the file are laid out."),
    "checks.not_run": ("A check could not run", "Checks that need {col} could not run on the file."),
    "checks.failed": ("A check stopped with an error", "One of the checks of this file stopped with an error, so nobody knows what it would have found."),
    "checks.waits": ("A check waits for another file", "Whether {col} refers to known records could not be checked: the file it is checked against is not usable."),
    "schema.corrupt_line": ("Unreadable records", "Some records in the file cannot be read."),
    "schema.header_row_shift": ("The header moved", "The header is not on the row where it used to be."),
    "schema.sheet_renamed": ("A sheet was renamed", "The workbook's sheet has another name than expected."),
    "schema.header": ("The header changed", "The file's header is not what the pipeline expects."),
    "volume.row_count": ("Unusual number of rows", "The file has an unusual number of rows for this source."),
    "nulls.spike": ("More empty values than usual", "The column {col} has far more empty values than usual."),
    "duplicates.key": ("Same key more than once", "Some records appear more than once (same key: {col})."),
    "duplicates.row": ("Identical rows repeated", "Some rows appear more than once, identical in every column."),
    "ordering.non_monotonic": ("Records out of order", "Records are not in the order this source normally delivers them."),
    "ordering.out_of_window": ("Dates outside the period", "Some records carry a date outside the period the file is for ({col})."),
    "value_range.out_of_bounds": ("Values outside the usual range", "Some values of {col} are outside the range this column normally has."),
    "value_range.constant_column": ("A column stopped varying", "Every value of {col} is the same, which is unusual for this column."),
    "value_range.column": ("Values outside the usual range", "Values of {col} are outside the range this column normally has."),
    "referential.orphan": ("References to unknown records", "Some rows refer to a record that does not exist ({col})."),
    "referential.unknown_value": ("Values outside the allowed list", "Some values of {col} are not in the list of allowed values."),
    "series.cadence_gap": ("Readings are missing", "A series of readings stopped arriving for longer than its normal rhythm."),
    "series.flatline": ("Readings stopped changing", "A series of readings shows exactly the same value again and again."),
    "result.far_out": ("A figure is far outside the others", "A figure of {col} is far outside the other figures of its table."),
    "result.assumed_rule": ("Rows break a rule that was only assumed", "Some rows break the rule {col}, which nobody has confirmed."),
    "result.more_than_there": ("A total is larger than its source", "{col} holds more in all than the source it is added up from."),
    "series.steps_missing": ("Steps of time are missing", "Records come at an even step of time, and some steps have none."),
    "mix.changed": ("The mix of values changed", "The shares of the values of {col} are not what they were."),
    "hygiene.padding": ("Stray spaces around values", "Some values of {col} have spaces or invisible characters around them."),
    "hygiene.format_drift": ("Known values written differently", "Some values of {col} are a known value written in another way (case, spacing or separators)."),
    "hygiene.near_miss": ("Possible typing mistakes", "Some values of {col} are one keystroke away from a known value."),
    "run_health.airflow_run_failed": ("A load failed", "The scheduled load of this pipeline failed."),
    "run_health.change_unconfirmed": ("An approved change is not confirmed", "An approved change is installed, and no load has shown that it holds."),
    "run_health.dag_paused": ("A load is switched off", "The schedule of this pipeline is paused."),
    "run_health.dag_never_run": ("A load has never run", "This pipeline has never been run by its schedule."),
    "run_health.load_stale": ("A table was not refreshed", "The table of this pipeline was not refreshed when its schedule says it should be."),
    "run_health.table_missing": ("A table is missing", "The table of this pipeline is not in the warehouse."),
    "run_health.table_empty": ("A table is empty", "The table of this pipeline holds no rows."),
    "run_health.sums_differ": ("A table was not what a full rebuild gives", "The table did not have the counts and sums of a full rebuild."),
    "run_health.chart_not_right": ("A chart is not right any more", "A chart of a dashboard you accepted does not pass its checks on the data of now."),
    "run_health.values_unfit": ("Some values could not be read", "Some values cannot be read as the type of their column, and are empty in the table."),
    "run_health.warehouse_unavailable": ("The warehouse cannot be read", "The warehouse could not be opened."),
    "warehouse.changed_outside_load": ("A table changed outside a load", "The table in the warehouse was changed, and no load of this system did it."),
    "warehouse.content_differs": ("A table holds other rows than its loads wrote", "The rows of the table in the warehouse are not the rows its loads wrote."),
    "warehouse.columns_changed": ("A table's columns changed", "The columns of the table in the warehouse are not those its loads wrote."),
    "warehouse.table_missing": ("A table was removed", "The table is not in the warehouse, and it had not expired: it was removed from outside this system."),
    "warehouse.copy_differs": ("The read copy differs from the warehouse", "The copy of the table this machine reads is not the table in the warehouse."),
    "pipeline.own_clock": ("A table counts from another day", "A step that builds this table reads the warehouse's own date instead of this workspace's day, so what it counts from today is counted from another day."),
    "person.report": ("Reported by a person", "A person reported that something looks wrong."),
}


WAITED = "it was waiting for a person's decision"      # in the reason of such an incident (lifecycle.py)


def has_period(period) -> bool:
    """Is a finding's period a day, a week or an hour of its source (and not one of the words that stand for none)?"""
    return str(period or "") not in ("", "-", "None", "files", "silence")


def kind_of(check_id: str) -> str:
    return str(check_id or "").split(":", 1)[0]


def column_of(check_id: str) -> str:
    return str(check_id or "").partition(":")[2]


def name(check_id: str) -> str:
    k = kind_of(check_id)
    return KINDS[k][0] if k in KINDS else k.replace("_", " ").replace(".", ": ")


def in_general(kind: str) -> str:
    """What a kind of finding is, with no particular column named."""
    text = KINDS[kind][1]
    for a, b in ((" ({col})", ""), (" (same key: {col})", ""), (": {col}.", "."), ("The column {col} has", "A column has"),
                 ("Every value of {col} is", "Every value of a column is"), ("{col}", "a column")):
        text = text.replace(a, b)
    return text


def _obs(inc: dict) -> dict:
    """What a finding saw: of a row of the record, or of a finding as a check makes it."""
    v = inc.get("observed_json", inc.get("observed"))
    if isinstance(v, dict):
        return v
    try:
        return json.loads(v or "{}") or {}
    except ValueError:
        return {}


def column_word(inc: dict, col: str, names=None) -> str:
    """A column as a person calls it: the workspace's friendly name where it gives one
    (pipeline_agent/names.py), else the column's id."""
    if not names or not col:
        return col
    sid = str(inc.get("source_id") or "")
    if sid.startswith("warehouse."):
        return names.column("table", sid.split(".", 1)[1], col) or col
    return names.column("source", sid, col) or names.column_anywhere(col, sources=[sid] if sid in names.sources else ()) or col


PAIRED_BY = {"name": " The two names are the same but for capitals and separators.",
             "content": " The two were matched by the values they hold.",
             "likeness": " The two were matched because their names are alike.",
             "position": " The two were matched only by their place in the file: check that it is the same column."}


def column_label(inc: dict, col: str, names=None) -> str:
    """ONE rule for naming a column (brief X4, 4.4), used on Home, the evidence and review pages, in
    emails and by the assistant: the friendly name once, with the real name beside it ("“Vehicle”
    (vehicle_id)"); the real name alone when there is no other. A rename "<old>-><new>" is shown with
    both real names: "“Vehicle” (vehicle_id → vehicleId)"."""
    col = str(col or "")
    if "->" in col:
        old, new = col.split("->", 1)
        friendly = column_word(inc, old, names)
        real = f"{old} → {new}"
        return f"“{friendly}” ({real})" if friendly and friendly != old else real
    friendly = column_word(inc, col, names)
    return f"“{friendly}” ({col})" if friendly and friendly != col else col


def seen(inc: dict, names=None) -> str:
    """What was seen, in one or two sentences. ``names``: the workspace's friendly names; a column
    is then called by its name instead of its id."""
    k, col = kind_of(inc["check_id"]), column_of(inc["check_id"])
    obs = _obs(inc)
    if k == "person.report":
        return f"{obs.get('reported_by') or 'A person'} reported: “{obs.get('report', '')}”"
    if k.startswith("warehouse.") and obs.get("text"):
        from .names import watched                    # the check says it, with the table, the periods and the rows
        key = str(inc.get("source_id") or "").removeprefix("table.")
        if names is None or not key:                  # an email, a log: as the check wrote it
            return str(obs["text"])
        if k == OUTSIDE:
            return f"{watched(names, key)} was changed in the warehouse, and no load of this system did it."
        return re.sub(rf"(?<![\w.]){re.escape(key)}(?![\w])", lambda _: watched(names, key), str(obs["text"]))
    if k in ("run_health.airflow_run_failed", "run_health.sums_differ", "run_health.values_unfit") and obs.get("text"):
        return str(obs["text"])                       # the run record says where the load stopped and why
    if k == "files.unplaced":
        return unplaced(obs)
    if k == "checks.failed" and obs.get("check"):
        return (f"The check of {obs['check']} stopped with an error ({obs.get('error')}), so nobody knows what it would have "
                "found. The other checks of the file were made. It is tried again at every look.")
    if k == "run_health.chart_not_right":
        return (f"The chart “{obs.get('title')}” of the dashboard “{obs.get('dashboard_title')}” is not right with the data of now, so it is not "
                f"shown. {obs.get('why') or ''} On the page of the dashboard you can ask for a change.")
    if k == "run_health.change_unconfirmed" and obs.get("text"):
        return str(obs["text"])
    text = KINDS[k][1] if k in KINDS else f"The check “{k}” found a deviation."
    if k == "schema.columns_changed":
        return columns_changed(obs, lambda c: column_label(inc, c, names))
    if k == "mix.changed":
        return mix_changed(obs, _expected(inc), column_label(inc, col, names))
    if k == "result.assumed_rule" and obs.get("rows"):
        exp = _expected(inc)
        raw, rule = str(exp.get("column") or ""), str(exp.get("rule") or "")
        return assumed_rule(obs, rule.replace(raw, column_label(inc, raw, names), 1) if raw else rule)
    if k.startswith("result."):
        return result_off(k, obs, column_label(inc, col, names))
    if k == "series.steps_missing":
        return steps_missing(obs, _expected(inc))
    if k == "schema.renamed" and "->" in col:                     # "<old>-><new>": both real names (X4, 4.4)
        col = column_label(inc, col, names)
    elif k.startswith("referential.") and "->" in col and names:   # "<column>-><source>.<its column>": said as words
        child, parent = col.split("->", 1)
        src = parent.rsplit(".", 1)[0]
        col = f"{column_word(inc, child, names)}, looked up in {names.name('source', src) or src.replace('_', ' ')}"
    else:
        col = column_label(inc, col, names) if col and "->" not in col else col   # "a->b.c" points to, not a rename
    if k == "schema.renamed":                                # how the two names were brought together (brief X8, C3)
        how = {(x or {}).get("paired_by") for x in (obs.get("per_file") or {}).values() if isinstance(x, dict)} - {None}
        text += "".join(PAIRED_BY.get(h, "") for h in sorted(how))
    if k == "freshness.truncated_file":                      # two situations, each told as it is (X6, fault 17)
        said_ = " ".join(str((x or {}).get("detail") or "") for x in (obs.get("per_file") or {}).values() if isinstance(x, dict))
        n = re.search(r"declared record count (\d+) != (\d+) records", said_)
        if n:
            text = f"The file for this period says it holds {int(n[1]):,} records, and it holds {int(n[2]):,}."
        elif said_:
            text = "The file for this period ends in the middle of a record."
    text = text.replace(" ({col})", f" ({col})" if col else "").replace(": {col}", f": {col}" if col else "")
    text = text.replace("{col}", col or "a column")
    if k == "duplicates.key" and isinstance(obs.get("rows_that_differ"), int) and obs["rows_that_differ"]:
        d = obs["rows_that_differ"]
        text += (" 1 of them differs from the other in another column, so it is" if d == 1 else
                 f" {d:,} of them differ in other columns, so they are") + " not a copy: every row is kept until you say what they are."
    n = next((obs[x] for x in ("failing_rows", "rows_affected", "count", "affected_rows", "n_bad", "bad_rows")
              if isinstance(obs.get(x), int)), None)
    return text + ((" 1 row is affected." if n == 1 else f" {n:,} rows are affected.") if n else "")


def _expected(inc: dict) -> dict:
    v = inc.get("expected_json", inc.get("expected")) or {}
    if isinstance(v, str):
        try:
            v = json.loads(v)
        except ValueError:
            v = {}
    return v if isinstance(v, dict) else {}


def _percent(x: float) -> str:
    return "none" if not x else "under 1%" if x < 0.01 else f"{100 * x:.0f}%"


def mix_changed(obs: dict, expected: dict, col: str) -> str:
    """Which values became more and which less, the largest changes first. What it means is not known by counting."""
    per, usual = [x for x in (obs.get("per_file") or {}).values() if isinstance(x, dict)], expected.get("usual_shares") or {}
    if not per:
        return f"The shares of the values of {col} are not what they were."
    x = max(per, key=lambda d: d.get("share_changed") or 0)
    now = x.get("shares") or {}
    moved = sorted({*now, *usual}, key=lambda v: (-abs(now.get(v, 0) - usual.get(v, 0)), str(v)))[:4]
    said = "; ".join(f"“{v}” {_percent(now.get(v, 0))} instead of {_percent(usual.get(v, 0))}" for v in moved)
    return (f"The values of {col} are the known ones or new ones, but their shares are not what they were: {said}. That is another value "
            f"in {_percent(x.get('share_changed') or 0)} of the {int(x.get('rows') or 0):,} rows. It is told once; later deliveries like "
            "this one go with it. Whether the business changed or the way it is written down is for you to say.")


def _figure(x) -> str:
    return f"{x:,.0f}" if abs(x) >= 100 or float(x) == int(x) else f"{x:,.4g}"


def result_off(kind: str, obs: dict, col: str) -> str:
    x = next((d for d in (obs.get("per_file") or {}).values() if isinstance(d, dict)), None)
    if not x:
        return KINDS[kind][1].replace("{col}", col)
    if kind == "result.more_than_there":
        return (f"{col} adds up to {_figure(x['total'])} in this table, and the source holds {_figure(x['there'])} in all: {x['times']:,.2f} times "
                "as much. Rows were counted more than once when the table was built. Nothing is changed by itself: “Report a problem” on the "
                "table's page has it looked into.")
    rows = "; ".join(", ".join(f"{k} {_figure(v) if isinstance(v, (int, float)) else v}" for k, v in r.items() if v is not None) for r in x.get("at") or [])
    n = int(x["count"])
    return (f"{n:,} of the {int(x['of']):,} figures of {col} {'is' if n == 1 else 'are'} far outside the others: up to {_figure(x['most'])}, where "
            f"99 of 100 stay below {_figure(x['usual'])}. " + (f"The largest: {rows}. " if rows else "")
            + "The table works this figure out, so the files can be right and the figure wrong. Nothing is changed by itself: “Report a "
              "problem” on the table's page has it looked into, and closing it says that figures up to this size are true.")


def assumed_rule(obs: dict, rule: str) -> str:
    n, of = int(obs["rows"]), int(obs.get("of") or 0)
    seen = ", ".join(_figure(v) if isinstance(v, (int, float)) else str(v) for v in (obs.get("examples") or [])[:3])
    return (f"{n:,} of {of:,} rows {'breaks' if n == 1 else 'break'} a rule I assumed when I built the table: “{rule}”. "
            + (f"They hold for example {seen}. " if seen else "") + "Nobody has told me that the rule is right, so the rows are loaded and no "
            "load is stopped. Say that the rule is right, and a load that breaks it stops; or say that the rows are real, and the rule is taken away.")


def steps_missing(obs: dict, expected: dict) -> str:
    per = [x for x in (obs.get("per_file") or {}).values() if isinstance(x, dict)]
    n, of = sum(int(x.get("missing") or 0) for x in per), sum(int(x.get("of") or 0) for x in per)
    every, usual = float(expected.get("every_minutes") or 0), int(expected.get("usual_missing") or 0)
    step = (f"every {every / 1440:g} days" if every > 1440 else "every day") if every >= 1440 else \
        ("every hour" if every == 60 else f"every {every / 60:g} hours") if every >= 60 else f"every {every:g} minutes"
    holes = sorted((h for x in per for h in x.get("stretches") or []), key=lambda h: -int(h[2]))[:3]
    said = "; ".join(f"{str(a).replace('T', ' ')[:16]}" + (f" to {str(b).replace('T', ' ')[:16]}" if a != b else "") for a, b, _ in holes)
    return (f"Records come {step}. {n:,} of {of:,} steps have none" + (f" in {len(per)} files" if len(per) > 1 else "")
            + (f": {said}{' and more' if sum(len(x.get('stretches') or []) for x in per) > 3 else ''}." if said else ".")
            + (f" Up to {usual:,} missing in a file is usual here." if usual else " Usually none is missing."))


def columns_changed(obs: dict, label=str, most: int = 6) -> str:
    """The names that went and the names that came, and which pairs hold the same values: no word on what became
    what, because that is not known by looking."""
    gone, new, share = [], [], {}
    for x in (obs.get("per_file") or {}).values():
        gone += [c for c in x.get("gone") or [] if c not in gone]
        new += [c for c in x.get("new") or [] if c not in new]
        for p in x.get("share_values") or []:
            share.setdefault((p["gone"], p["new"]), p)

    def some(cols, what):
        said = ", ".join(map(what, cols[:most])) + (f" and {len(cols) - most:,} more" if len(cols) > most else "")
        return ("the column " if len(cols) == 1 else f"{len(cols):,} columns ") + (said if len(cols) == 1 else f"({said})")
    text = f"The file does not have {some(gone, label)} it used to have, and it has {some(new, str)} your tables do not know."
    # values that several columns hold (prices near one another, a flag, a small count) tell nothing about any one of them
    alone = [p for (g, n), p in share.items() if sum(g == x for x, _ in share) == 1 and sum(n == x for _, x in share) == 1]
    if alone:
        text += " " + " ".join(f"{p['new']} holds {p['same']:,} of the {p['of']:,} different values {p['gone']} held." if p["same"] < p["of"]
                               else f"{p['new']} holds the values {p['gone']} held." for p in alone[:3])
        text += f" {len(alone) - 3:,} more pairs hold the same values." if len(alone) > 3 else ""
    if many := len({n for _, n in share} - {p["new"] for p in alone}):
        text += (f" {many:,} of the new columns hold" if many > 1 else " One of the new columns holds") + (
            " values that several columns hold, so the values do not show which is which.")
    return text + " What became of each column is not known by this: it has to be decided."


def unplaced(obs: dict) -> str:
    """The files without a place, by name, with the fact that keeps each from having one. The count is always of
    all of them, also when not every one is named."""
    n, per = int(obs.get("files") or 0), obs.get("per_file") or {}
    said = [str((x or {}).get("text") or "") for x in per.values()]
    if n == 1 and said:
        return f"{said[0]}. It belongs to no source I know, so its rows are in no table."
    shown = said[:3]
    return (f"{n:,} files belong to no source I know, so their rows are in no table. " + "; ".join(shown)
            + (f"; and {n - len(shown):,} more" if n > len(shown) else "") + ".")


# Why a load failed, from what the warehouse or the step said, in the order they are tried. Each:
# (pattern on the recorded error, what happened, what more it means). The first that matches wins.
FAILED_BECAUSE = (
    (r"quotaExceeded.*free\.storage|exceeded quota for free storage|storage quota|free storage",
     "The warehouse refused to store the data because its free storage is full.",
     "Loads that write data are refused until space is freed. The warehouse also counts earlier versions of "
     "changed tables for some days, so space can stay taken after tables are removed."),
    (r"free query bytes|query bytes.*quota|quota.*query bytes",
     "The warehouse refused the work because its free monthly allowance for reading data is used up.",
     "Loads that need that allowance are refused until it renews next month."),
    (r"billingNotEnabled|Billing has not been enabled|requires billing",
     "The warehouse refused the work because what it was asked to do is not part of this project's free use.",
     "Loads that ask for it are refused while the project has no billing."),
    (r"rateLimitExceeded|Too Many Requests|\b429\b|rate limit",
     "The warehouse refused it for a while because too many requests were sent in a short time.",
     "The next load tries again."),
    (r"\b40[13] [A-Z]|Forbidden|Unauthori[sz]ed|PermissionDenied|Permission denied|Access Denied|accessDenied|"
     r"invalid_grant|credentials|not have permission",
     "The warehouse did not accept this system's access: its key was refused or lacks a permission.",
     "Loads cannot run until the access is put right."),
    (r"\b404 Not found|Not found: (?:Dataset|Table|Project)|(?-i:\bNotFound\b)",
     "The warehouse could not find the place where the table is kept.",
     "Loads cannot run until that place exists again."),
    (r"ConnectionError|ConnectTimeout|ReadTimeout|timed out|Timeout|Temporary failure in name resolution|"
     r"Name or service not known|Max retries exceeded|ServiceUnavailable|\b50[0234] (?:Server|Internal|Bad|"
     r"Service|Gateway)|Connection reset|Connection refused|network is unreachable",
     "The warehouse could not be reached, or did not answer in time.",
     "The next load tries again."),
    (r"never finished its record|it was stopped, killed or ran out of memory",
     "The load was stopped part-way: the program that ran it ended before it could write down why (the computer was "
     "switched off or slept, or the system's own programs were stopped).",
     "The system starts such a load again by itself, up to three times in a row."),
    (r"cannot see the workspace's clock",
     "The load could not see which day this workspace is on, so it did not guess.",
     "Loads stop the same way until the workspace is stopped and started again."),
    (r"MemoryError|out of memory|(?-i:\bOOM\b)|(?-i:\bKilled\b)|SIGKILL|(?:exit|return) code -9|negsignal",
     "This computer ran out of memory while the load ran, and the load was stopped.",
     "The next load tries again; it may fail the same way while the computer is busy."),
    (r"FileNotFoundError|No such file",
     "A file the load needed was not there.",
     "The next load tries again once the file is there."),
    (r"has no column|missing (?:a |the )?columns?|not in index|KeyError: '",
     "A delivered file does not have a column the pipeline expects: it may have been renamed or left out.",
     "The next load stops the same way until the file or the pipeline is changed."),
    (r"UnicodeDecodeError|ParserError|JSONDecodeError|Error tokenizing|could not be parsed|cannot be read|"
     r"Unreadable|malformed|BadZipFile|not a zip file",
     "A delivered file could not be read.",
     "The next load stops the same way until that file is replaced or set aside."),
)

# Tried after the table above: the steps that build the table stopped with an error of their own.
BUILD_ERROR = r"Compilation Error|Database Error|Runtime Error|syntax error|Unrecognized name|dbt"

STEPS = {"extract": "reading the delivered files", "transform": "building the table",
         "validate": "checking the table", "load": "loading the table"}


def because(err: str) -> tuple | None:
    """(what happened, what more it means) of a load's recorded error, in plain words; None: not a known kind."""
    import re
    for pattern, why, more in FAILED_BECAUSE:
        if re.search(pattern, err or "", re.I):
            return why, more
    if re.search(BUILD_ERROR, err or ""):
        return "The steps that build the table stopped with an error.", "The next load stops the same way until the steps are corrected."
    return None


NEXT = r" ?The (?:next load|system starts such a load)[^.]*\."


def next_try(obs: dict) -> str | None:
    """What comes after a failed load, from the schedule of the system's own tries (runtime/settle.py next_try); None:
    the record is from before that was kept."""
    if "next_try" not in obs:
        return None
    if obs.get("next_try"):
        t = dt.datetime.fromisoformat(str(obs["next_try"]))
        t = t.astimezone() if t.tzinfo else t
        return f"The system tries it again by itself, at {t:%H:%M} at the latest."
    return ("The same files would stop it the same way: it loads again when a file, a rule or the pipeline changes."
            if obs.get("same_answer") else "The system's own tries are used up: it loads again as its schedule says.")


def run_failed(err: str) -> str:
    """Why a past run failed, for an everyday page: never the recorded error itself, and nothing about what came
    next (the loads after it are in the same list)."""
    import re
    if re.search(r"checks? failed|validation", err or "", re.I):
        return "Its checks found a problem in the new data, so nothing was loaded."
    known = because(err)
    return re.sub(NEXT, "", " ".join(known)).strip() if known else "It stopped with an error the system does not know how to put in plain words."


# What the system recorded about a finding, as a person reads it: (pattern on the record, words). A name in
# <load> is the table of a pipeline. The record itself is shown for engineers. The first that matches wins.
_WHO = r"(?P<who>.+?)"
EVENTS = (
    (r"^raised$", "Found."),
    (r"^found when the source was first evaluated \(backlog\)$",
     "Found when the system first looked at this source: it was already in the data."),
    (r"^policy: this check is not healed automatically \(triage could not show that nothing needs to change\)$",
     "Your rules say this kind of problem is not fixed automatically, and the system could not show that nothing needs to "
     "change: it is recorded for you."),
    (r"^policy: this check is not healed automatically$",
     "Your rules say this kind of problem is not fixed automatically: it is recorded for you."),
    (r"^policy: the load of this source period is held; .*$", "The load that needs this file is held, so nothing is changed meanwhile."),
    (r"^policy: ", "Your rules: "),
    (r"^the condition is gone; .*$|^the condition is gone: .*it was waiting for a person's decision.*$",
     "It went away while it waited for a decision: what was seen is no longer in the data."),
    (r"^the condition is gone: ", "It went away: "),
    (r"^reopened: the condition returned$", "It came back."),
    (r"^new occurrence: .*$", "It was seen again, in newer data."),
    # the healing job's own records: it begins by checking whether anything needs to change, so nothing here
    # says that a fix is being made (brief X7: "working on a fix" stood on a finding that needed none)
    (r"^heal job \S.* queued with the person's instruction.*$", "The system began looking into it, with your instruction."),
    (r"^heal job \S.* queued$", "The system began looking into it."),
    (r"^heal job \S.* \(attempt (\d+) of (\d+)\)$", r"The system looks into it (try \1 of \2)."),
    (r"^triage job \S.* queued \(no agent: policy\)$",
     "The system checked whether anything needs to change (your rules: without the agent)."),
    (r"^no change needed \(the agent .*$|^no change needed \(no change needed.*$",
     "Checked: nothing needed to change. The table passes every check as it is."),
    (r"^no change needed.*$|^checked: loading this data as delivered .* gives exactly the same table.*$",
     "Checked: nothing needed to change. The table comes out the same with and without what was seen."),
    (r"^checked: it could not be shown that the load is unaffected.*$",
     "Checked: the system could not show that nothing needs to change."),
    (r"^the healing agent escalated: a human must decide.*$",
     "The system could not make a fix it is allowed to stage: a person must decide."),
    (r"^a change was tried in the test area(?: and is not proven|, and there is an objection to it).*$",
     "A change was tried in the test area. It loads and passes every check, and there is an objection to it: you decide."),
    (r"^the heal did not produce an approvable fix.*$",
     "The fix the system made did not pass its checks, so it was not offered to you."),
    (r"^waiting for a person: your treatment policy .*$", "It waits for you: your rules say to ask first."),
    (r"^waiting for a person: .*the loads of this table are held.*$", "It waits for you; the loads of this table are held until you decide."),
    (r"^waiting for a person.*$", "It waits for you."),
    (r'^the load of (?P<load>\S+) is held until this incident resolves or a person chooses "load anyway"$',
     r"The load of \g<load> is held until this is settled or you choose “Load anyway”."),
    (r"^load anyway: a person released the hold on (?P<load>\S+) \(by (?P<who>.+?) via \w+\)$", r"\g<who> chose “Load anyway” for \g<load>."),
    (r"^load started: .*$", "The load was started."),
    (r"^a fix is staged for approval.*$", "A fix was ready for your approval."),
    (r"^proposal \S.* approved and installed$", "The fix was approved and installed."),
    (r"^proposal \S.* rejected.*$", "The fix was rejected."),
    (r"^verify job \S.*$", "The system began checking the approved fix with a new load."),
    (r"^fix verified: .*$", "The fix was verified: the table loaded with it, and what was seen is no longer found."),
    (r"^verification failed: .*$", "The approved fix did not pass its check on the next load."),
    (r"^treat this differently: asked by (?P<who>.+?) via \w+: ", r"\g<who> asked for something else: "),
    (r"^reported by a person: the agent recommends no change.*$",
     "The system recommends no change. A person reported it, so only a person closes it."),
    (r"^seen and acknowledged by (?P<who>.+?) via \w+$", r"\g<who> marked it as seen."),
    (r"^closed by (?P<who>.+?) via \w+: ", r"\g<who> closed it: "),
    (r"^the column (?P<c>.+?) is known and not loaded: decided by (?P<who>.+?) via .*$", r"\g<who> decided that the column \g<c> is not loaded."))


def event(text: str, table=lambda pid: pid) -> str:
    """One recorded event of a finding, in words. ``table``: a pipeline's id -> what its table is called."""
    import re
    text = str(text or "").strip()
    for pattern, words in EVENTS:
        m = re.search(pattern, text, re.S)
        if m:
            said = re.sub(pattern, words, text, count=1, flags=re.S)
            load = m.groupdict().get("load")
            return said.replace(load, table(load)) if load else said
    return text


def load_failure(inc: dict, table: str | None = None) -> dict | None:
    """``_load_failure``, with what comes next from the schedule of the system's own tries."""
    import re
    f = _load_failure(inc, table)
    after = next_try(_obs(inc)) if f and inc.get("status") != "resolved" else None
    return {**f, "means": f"{re.sub(NEXT, '', f['means']).strip()} {after}"} if after else f


def _load_failure(inc: dict, table: str | None = None) -> dict | None:
    """A failed load, in plain words, for the everyday pages: {"what": what happened, "means":
    what it means for the data, "checks": the ids of the checks that stopped it ([] when none),
    "raw": the recorded text, for the engineer view}. None when ``inc`` is not a failed load.

    The warehouse's own error text is never in "what" or "means": only the kind of failure is."""
    import re
    if kind_of(inc.get("check_id") or "") != "run_health.airflow_run_failed":
        return None
    obs = _obs(inc)
    raw = str(obs.get("text") or "")
    m = re.match(r"The load of (\S+) ", raw)
    table = table or (m.group(1) if m else "") or "the table"
    big = table[:1].upper() + table[1:]
    unchanged = (f"{big} in use is unchanged: it still holds what its last good load left, without the data "
                 "this load would have added.")
    if "it holds this load" in raw:                          # it ended badly after the table was written
        unchanged = f"{big} in use holds the new data: it had been written before the load was stopped."
    if inc.get("status") == "resolved":                      # over: said in the past, without what comes next
        later = " until a later load succeeded" if inc.get("resolution") == "condition_gone" else ""
        past = f"{big} in use was not changed by the failed load: it kept what its last good load left{later}."
        if "it holds this load" in raw:
            past = unchanged
        f = _load_failure({**inc, "status": "open"}, table)
        return {**f, "means": past}
    m = re.search(r"stopped at its checks: (\d+) of (\d+) failed \((.*)\)\. Nothing was loaded", raw, re.S)
    if m:
        bad, total = int(m.group(1)), int(m.group(2))
        ids = re.findall(r"(?:^|; )([\w.\-]+) \(", m.group(3))
        what = (f"The load of {table} stopped because {bad} of its {total} checks found a problem in the new data."
                if bad != 1 else f"The load of {table} stopped because one of its {total} checks found a problem in "
                "the new data.")
        return {"what": what, "means": unchanged + " The next load stops the same way until the data or the checks "
                "change.", "checks": ids, "raw": raw}
    m = re.search(r"failed while ([a-z ]+): (.*) (?:Nothing was loaded|The table had been written)", raw, re.S)
    if m:
        step, err = m.group(1), m.group(2)
        step = {"reading the sources": STEPS["extract"]}.get(step, step)
        known = because(err)
        if known:
            return {"what": f"The load of {table} failed while {step}. {known[0]}", "means": unchanged + " " + known[1],
                    "checks": [], "raw": raw}
        return {"what": f"The load of {table} failed while {step}, with an error the system does not know how to "
                        "put in plain words.", "means": unchanged + " The next load tries again.", "checks": [], "raw": raw}
    tasks = [str(t) for t in obs.get("failed_tasks") or []]
    where = (" while " + " and ".join(STEPS.get(t, t.replace("_", " ")) for t in tasks)) if tasks else ""
    return {"what": f"The load of {table} failed{where}, and it stopped before it could record why.",
            "means": unchanged + " The next load tries again.", "checks": [], "raw": raw}


# a file in this state stops every load that reads it: no choice of a person makes it load
NOT_LOADABLE = ("freshness.truncated_file", "freshness.unreadable_file")
NOT_LOADABLE_WHY = ("This file cannot be loaded as it is: it is cut off or cannot be read. The table loads again by "
                    "itself once a whole file is delivered in its place.")
LOAD_ANYWAY = ("The table is loaded now although this period is missing, incomplete or the same as before. What was "
               "found stays open. Recorded with your name.")


def loadable(check_id: str) -> bool:
    """Can a load succeed while this finding is open (then "Load anyway" is offered)?"""
    return kind_of(check_id) not in NOT_LOADABLE


def loaded_anyway(out: dict, table: str) -> str:
    """What "Load anyway" did, for the page, the terminal and the assistant: ``out`` is the service's
    answer {"run_id": the run started or None, "still_held": how many other findings hold the load}."""
    big = table[:1].upper() + table[1:]
    kept = " What was found stays open. Recorded with your name."
    n = int(out.get("still_held") or 0)
    if n:
        return (f"Hold released for this finding, but {table} is not loaded yet: {'one other finding' if n == 1 else f'{n} other findings'} "
                f"still {'holds' if n == 1 else 'hold'} its load." + kept)
    if out.get("run_id") and out.get("waits"):
        return (f"Hold released. The load of {table} is next: another load of this table has not finished yet, and this one starts "
                "when it has. Activity shows how it ends." + kept)
    if out.get("run_id"):
        return f"Hold released. The load of {table} has been started now. Activity shows how it ends." + kept
    return (f"Hold released. The load could not be started now, because the scheduler did not answer. {big} is loaded at "
            "its next scheduled load." + kept)


OUTSIDE = "warehouse.changed_outside_load"


def outside_facts(inc: dict, when=str) -> list:
    """[(question, answer)] of a table changed outside a load (brief X5, stage 3): what differs, when the
    warehouse says it was changed, when the last load ended, what made the change. ``when`` puts a time in
    words. A finding recorded before these were kept answers what its record can."""
    import datetime as dt
    obs = _obs(inc)
    try:
        want = json.loads(inc.get("expected_json") or "{}") or {}
    except ValueError:
        want = {}
    differs, bits = obs.get("differs"), []
    n = lambda x: f"{int(x):,} row{'' if int(x) == 1 else 's'}"  # noqa: E731
    if differs is None:
        what = ("Nothing but the time of the last change: the rows are exactly the rows the loads wrote."
                if "exactly the rows" in str(obs.get("text")) else
                "This older record says only that the table was changed, not what differs.")
    else:
        if "columns" in differs:
            named = [f"{w}: {', '.join(obs[k])}" for k, w in (("added", "added"), ("removed", "removed")) if obs.get(k)]
            bits.append("its columns (" + ("; ".join(named) or "in another order") + ")")
        if "types" in differs:
            bits.append("the type of " + (", ".join(obs.get("retyped") or []) or "some columns"))
        if "rows" in differs:
            now, then = obs.get("rows"), obs.get("loaded_rows")
            bits.append(f"its rows (it holds {n(now)}, the last load left {n(then)})" if None not in (now, then) and now != then
                        else "its rows (as many as before, with other values)")
        said_ = "; ".join(bits)
        what = (said_[:1].upper() + said_[1:] + "." if bits else
                "Nothing but the time of the last change: rows, columns and types are as the last load wrote them."
                if obs.get("compared") else "The time of the last change. Its rows were not compared.")
    ms = obs.get("modified_ms")
    if ms is None:                                        # the identity a warehouse gives: [rows, modified, created]
        try:
            ident = json.loads(obs.get("identity") or "null")
            ms = ident[1] if isinstance(ident, list) and len(ident) == 3 and ident[1] > 10 ** 11 else None
        except (ValueError, TypeError):
            pass
    changed = (when(dt.datetime.fromtimestamp(ms / 1000).isoformat(timespec="seconds")) if ms else
               "Not known: this storage does not keep when a table was last changed.")
    by, loaded = obs.get("made_by"), want.get("loaded_at")
    if by is None:
        who = "Not known: " + ("this older record does not say." if differs is None else "the warehouse could not tell.")
    elif not by:
        who = "The warehouse lists no job for it, so it was no load and no query that finished."
    elif by.get("write_id"):
        who = "A load of this system."
    elif by.get("own_account"):
        who = f"A {by.get('kind') or 'job'} run with this system's own account, but not one of its recorded loads."
    else:
        who = f"Something else than this system: a {by.get('kind') or 'job'} run from another account."
    return [("What differs", what), ("When the warehouse says it was changed", changed),
            ("When the last load ended", when(loaded) if loaded else "Not known."), ("What made the change", who)]


def said(inc: dict, table: str | None = None, names=None) -> str:
    """What was seen, for the everyday pages: ``seen``, except that a failed load is told by what
    happened, never by the warehouse's own error text (that is for engineers)."""
    f = load_failure(inc, table)
    return f["what"] if f else seen(inc, names)


def tested(contain: bool) -> str:
    """What the test of a change that waits for approval showed, and what it did not."""
    return ("I tested the rule in the test area: every table loads with it, and the rows it takes out are kept for you. Whether they are "
            "wrong or real is for you to say: the page shows what they amount to." if contain else
            "I tested a fix in the test area: every table that reads these files loads with it and passes its checks. The page shows "
            "what it does to your rows and totals.")


def fix_ready(inc: dict, contain: bool, where: str, names=None) -> tuple[str, str]:
    """(title, text) of a change that waits for approval: Home's card and the email."""
    return ("A rule to set rows aside is ready for your approval" if contain else "A fix is ready for your approval",
            f"{said(inc, where, names)} Found in {where}. "
            + tested(contain))


def not_settled(inc: dict, found: str = "", tried: str = "") -> str:
    """What is said when the system could not settle something by itself: what the agent found, why no
    fix is offered, and what a person can do. Home's card, the evidence page and the email."""
    if kind_of(inc.get("check_id") or "") == "run_health.chart_not_right":
        return "Ask for a change on the page of its dashboard. It closes by itself once the chart is right, was changed, or was taken away."
    if str(inc.get("check_id") or "").startswith("run_health."):
        after = next_try(_obs(inc)) if kind_of(inc.get("check_id") or "") == "run_health.airflow_run_failed" else None
        if after:
            return f"{after} It closes by itself once the table has loaded; the evidence shows the last load and why it stopped."
        return ("The system could not settle this by itself. It closes by itself once the table loads again as its "
                "schedule says; the evidence shows the last load and why it did not refresh.")
    reason = str(inc.get("reason") or "")
    if (m := re.match(r"goes with the same finding in (\S+) ", reason)):
        return f"It is the same as what was seen for {m.group(1)}: a change approved there is tried on this one too, and “Close all of it” closes both. {CAN_DO}"
    if reason.startswith("policy: this check is not healed automatically"):
        return f"No change is tried for a finding of this kind by itself: whether it is right is for you to say. {CAN_DO}"
    return " ".join(x for x in ("The system could not settle this by itself.", tried, f"What it found: {found}" if found else "",
                                CAN_DO) if x)


CONFIRMED = "fix verified: "         # how the record says that an approved change is in place and holds (lifecycle.py)
CAN_DO = ("You can send it back with your own words, close it with a note, or correct it at the source: when a "
          "corrected file arrives it closes by itself.")


def where(inc: dict, names=None) -> str:
    per = inc.get("period") or "-"
    sid = str(inc.get("source_id", ""))
    if sid.startswith("table."):
        from .names import watched
        return watched(names, sid)
    return ((names.name("source", sid) if names else "") or sid) + (f", {per}" if has_period(per) else "")


def as_delivered(loaded: bool | None) -> str:
    """What became of data the system changed nothing in. ``loaded``: did the last load of its table end well after
    it was seen (True), did it fail (False), or is that not known (None)? Said from the run record (brief X8:
    "loaded as delivered" stood on a finding whose load had failed)."""
    return {True: "The data was loaded as delivered.",
            False: "The data is not in the table yet: the last load of the table failed. Nothing was changed in the data.",
            }.get(loaded, "Nothing was changed in the data.")


def handled(inc: dict, loaded: bool | None = None, found: str = "") -> tuple[str, str]:
    """(why nothing more was done, the effect on the loaded data) for an incident the system ended
    or only recorded without a person. ``loaded``: see ``as_delivered``. ``found``: the cause the agent named."""
    res, reason = inc.get("resolution") or "", str(inc.get("reason") or "")
    if res == "no_change_needed" and inc.get("proposal_id") and found:
        return (f"What the system found: {found.rstrip('. ')}. Nothing had to be changed: the pipeline passes every one of its "
                "checks on this data.", as_delivered(loaded))
    if res == "no_change_needed" and inc.get("proposal_id"):
        return ("The system examined it and found nothing to change: the pipeline passes every one of its checks on "
                "this data.", as_delivered(loaded))
    if res == "no_change_needed" and "from all the files" not in reason:       # a record from before the whole table was compared
        return ("The system loaded this data twice in a sandbox, as delivered and with the deviation taken out, and "
                "the rows of that file came out the same. The rest of the table was not compared.",
                as_delivered(loaded))
    if res == "no_change_needed":
        return ("The system loaded all the files twice in a sandbox, as delivered and with the deviation taken out, and "
                "both gave exactly the same table. So nothing needed to change.",
                "The loaded table is exactly what it would have been without the deviation." if loaded is not False else
                as_delivered(loaded))
    if res == "recorded":
        return ("Your treatment policy says this kind of finding is only recorded.", as_delivered(loaded))
    if res == "condition_gone":
        if kind_of(inc.get("check_id") or "") == "run_health.airflow_run_failed":
            return ("A later load of this table succeeded.", "The table holds what that load wrote.")
        why = {"the file arrived": "The file arrived after all.",
               "the data changed and the check passes now": "The data was corrected or replaced, and the check passes now.",
               "after the applied fix": "It disappeared after an approved fix.",
               "the contract, thresholds or learned values changed": "The pipeline's contract or the learned normal "
                                                                     "values changed, and the check passes now.",
               "every file here has a place now": "Every file here has a place now: it belongs to a source, was set aside or "
                                                  "is gone from the folder.",
               "the period is no longer expected": "This period is no longer expected from the source.",
               "rebuilt automatically from its sources": "The table was rebuilt from its sources automatically, as "
                                                         "your treatment policy says, and holds what its loads wrote."}
        said = next((v for k, v in why.items() if k in reason), "The condition went away by itself.")
        if kind_of(inc.get("check_id") or "") == "freshness.missing_file" and "no longer expected" not in reason:
            said = "The file arrived after all."
        if "rebuilt automatically from its sources" in reason:
            return (said, "The table now holds exactly the rows its loads wrote from the sources.")
        if WAITED in reason:        # it was a person's to decide (lifecycle.WAITED_NOTE)
            return ("It was waiting for your decision. " + said + " What was seen is no longer present, so there is "
                    "nothing left to decide. Nothing was changed by the system.",
                    "The data now on record passes this check.")
        return (said + " Nothing was changed by the system.", "The data now on record passes this check.")
    return ("This kind of finding is for information: no action is taken on it.", as_delivered(loaded))


def state(inc: dict) -> str:
    """Where an incident stands, for a person."""
    s, res = str(inc.get("status") or ""), inc.get("resolution") or ""
    if s == "resolved":
        return {"condition_gone": "went away by itself", "fix_verified": "fixed and verified",
                "no_change_needed": "checked: nothing needed to change", "contained_confirmed": "bad rows kept out",
                "released": "rows released into the table", "resolved_by_person": "closed by a person",
                "recorded": "recorded only"}.get(res, "closed")
    if s == "contained_pending":
        return "rows set aside: waiting for you to confirm or release"
    if s == "proposal_ready":
        return "a fix is ready for your approval"
    if s in ("heal_queued", "healing"):
        return "being examined"
    if s in ("applied", "verifying"):
        return "approved fix being verified"
    if int(inc.get("needs_human") or 0) or s in ("escalated", "heal_failed"):
        return "waiting for a person"
    if int(inc.get("backlog") or 0):
        return "found in existing data: not acted on"
    return "open"


OPENED_AGAIN = "opened again by"                # how the reason of a finding a person opened again begins (lifecycle.reopen)


def goes_away(inc: dict) -> str:
    """What would make this finding close by itself, in plain words (the Evidence page, brief X2):
    an incident is closed as "went away by itself" when the check that raised it no longer finds it."""
    s = str(inc.get("status") or "")
    kind = kind_of(str(inc.get("check_id") or ""))
    fam = kind.split(".", 1)[0]
    if s == "resolved":
        return "It is closed. If the same thing is seen in new data, it is raised again."
    if fam == "person":
        return "Nothing: a person reported it, so only a person closes it."
    if s == "open" and str(inc.get("reason") or "").startswith(OPENED_AGAIN):
        return "Nothing: a person opened it again, so only a person closes it."
    if s == "contained_pending":
        return "Nothing: the rows set aside wait for your answer (bad or real)."
    lead = "It closes by itself when "
    when = {
        "run_health.airflow_run_failed": "the next run of this pipeline succeeds.",
        "run_health.change_unconfirmed": "a load of this table that began after the change succeeds.",
        "checks.failed": "the check runs to its end.",
        "run_health.dag_paused": "the pipeline's schedule is switched on again.",
        "run_health.dag_never_run": "the pipeline runs for the first time.",
        "run_health.load_stale": "the table is loaded by a successful run (its next scheduled run, or a run you start).",
        "run_health.table_missing": "the table is loaded again.",
        "run_health.table_empty": "the table is loaded with rows.",
        "run_health.sums_differ": "the next load leaves a table with the counts and sums of a full rebuild.",
        "run_health.values_unfit": "every value of the table can be read as its type: after a corrected file, or an approved change of how the column is read.",
        "run_health.chart_not_right": "the chart passes its checks after a load, or the dashboard is changed or taken away.",
        "result.far_out": "a load leaves no figure that far outside the others. Closing it says that figures up to this size are true.",
        "result.assumed_rule": "no loaded row breaks the rule, or you say that it is right or take it away. Closing it says that this many rows may break it.",
        "result.more_than_there": "a load leaves a table that adds up to no more than its source holds. Closing it says that it is meant so.",
        "files.unplaced": "every file here belongs to a source, is set aside by you, or is gone from the folder.",
        "freshness.missing_file": "the file arrives: it is looked for at every check.",
        "freshness.late_file": "never by itself: a late file stays late. Close it with a note when it does not matter.",
        "freshness.silence": "the source delivers again.",
        "schema.new_column": "the file no longer has the column. Otherwise choose to load it or ignore it.",
    }.get(kind)
    if when:
        return (lead + when) if not when.startswith("never") else ("It does not close " + when)
    if fam == "freshness":
        return lead + "a complete, readable file is delivered for this period."
    if fam == "warehouse":
        return lead + "the table is again exactly what its loads wrote (for example after a rebuild from its sources)."
    return lead + ("the next check no longer finds this in the data, for example because the source delivers this "
                   "period's file again, corrected.")


# The triage's own reasons (healing/triage.py), in plain words for the everyday pages (brief X4, 4.3).
# The recorded text goes in the "For engineers" fold; a reason with no wording here falls back to one
# plain sentence.
TRIAGE_WORDS = (
    ("no counterfactual read exists", "The system cannot rebuild the data as it would have been without what was "
                                      "seen, so it does not judge the effect that way; it works on a fix instead."),
    ("the unpatched pipeline does not pass", "The table cannot be built from this data as it is: what was seen "
                                             "reaches your table."),
    ("the counterfactual run does not pass", "Built without what was seen, the table does not pass its checks "
                                             "either, so the effect could not be judged this way."),
    ("the whole table could not be compared", "On the file where this was seen the rows come out the same, but the whole table could not "
                                              "be compared, so it is not said that your table is unaffected."),
    ("the whole table differs", "With what was seen taken out the whole table would be different: what was seen reaches your table."),
    ("the destination differs", "Without what was seen the table would be different: what was seen reaches your table."),
    ("the findings select no rows", "No rows match what was seen, so there is nothing to set aside."),
    ("the rows set aside are not exactly", "The rule would not set aside exactly the rows that were seen, so it was "
                                           "not used."),
)
TRIAGE_FALLBACK = "The system checked how far this reaches; the details are for engineers."


def triage_words(rec: dict) -> str:
    """One plain sentence for a triage record."""
    if (rec or {}).get("outcome") == "no_change":
        if not (rec.get("whole_table") or {}).get("ok"):             # a record from before the whole table was compared
            return ("On the file where this was seen the rows come out the same with and without it. The whole table was not "
                    "compared, so this does not prove that your table is unaffected.")
        return "Your table is exactly the same with and without what was seen: it does not reach your table."
    why = str((rec or {}).get("why") or "")
    return next((said for start, said in TRIAGE_WORDS if why.startswith(start)), TRIAGE_FALLBACK)


def triage_proofs(rec: dict, table: str) -> list:
    """[(label, sentence)]: what the check of a finding compared, each comparison with its own
    numbers (brief X7, 1.1: the file's 69 rows stood under a sentence about the whole table)."""
    from .dashboard.ui.words import count
    rec = rec or {}

    def two(c: dict) -> str:
        a, b = int(c.get("rows_a") or 0), int(c.get("rows_b") or 0)
        return (f"Loaded as delivered: {count(a, 'row')}. With what was seen taken out: {count(b, 'row')}. "
                + ("The two are exactly the same." if c.get("equal") else
                   f"The two differ: {count(int(c.get('only_in_a') or 0), 'row')} only as delivered, "
                   f"{count(int(c.get('only_in_b') or 0), 'row')} only without it." if "only_in_a" in c else "The two differ."))
    one, whole, used = rec.get("comparison") or {}, rec.get("whole_table") or {}, rec.get("in_use") or {}
    if not one:
        return []
    out = [("The affected file", two(one))]
    label = "The whole table, from all the files"
    if not whole:
        return out + ([(label, "It was not compared.")] if one.get("equal") else [])
    if whole.get("rows_a") is None:
        return out + [(label, "It could not be built from all the files, so it was not compared.")]
    out.append((label, two(whole)))
    if not whole.get("ok"):
        return out
    label = "Compared with the table in use"
    if not used:
        return out + [(label, "This was not compared when the check ran.")]
    if used.get("live_rows") is None:
        return out + [(label, f"{table} was not in use yet when the check ran.")]
    a, b = int(used.get("test_rows") or 0), int(used["live_rows"])
    said = f"Rebuilt from all the files, {table} has {count(a, 'row')}; the table in use had {count(b, 'row')} when the check ran. "
    if used.get("identical"):
        return out + [(label, said + "The two hold exactly the same rows.")]
    more = [f"{count(int(used.get(k) or 0), 'row')} {words}" for k, words in (
        ("added", "not yet in the table in use"), ("removed", "only in the table in use"), ("changed", "with other values")) if used.get(k)]
    return out + [(label, said + ("They differ: " + ", ".join(more) + ". " if more else "They differ in their columns. ")
                   + "The next load of all the files brings the table in use up to date.")]
