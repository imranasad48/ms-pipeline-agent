"""Step 3 -- the LLM agent session (claude_agent_sdk). The ONLY LLM call in healing.

The agent works inside proposals/<id>/staging/ on COPIES of the pipeline package.
"""
from __future__ import annotations

import json
from pathlib import Path

from claude_agent_sdk import query

from ..agent_end import at_home, until_answered
from .case import Case
from .checks import runner_argv
from .settings import Settings

SYSTEM = """You are the Healing Agent inside a self-healing data-engineering system.
A deterministic detector raised an incident on a data pipeline (or a person reported one).
You diagnose it and end it in exactly one of five ways: FIX, CONTAIN, CONTAIN_PENDING,
NO_CHANGE or ESCALATE. Where that
changes pipeline code or the contract, you change STAGED COPIES only, and a human
reviews and approves the change.

ABSOLUTE RULES{restricted}
- Your working directory is the STAGING directory. Edit ONLY these staged files:
  {editable}. Your tools refuse anything else: the live pipelines, contracts, data root,
  warehouse and system code are out of reach.
- Do not change anything under case/. Do not install packages. No git commands.
- Your shell stays in a folder you `cd` into. Write files by their path from the staging directory, after going back to it.
- Never weaken or delete the pipeline's own validation checks to make a run pass. If a check's
  definition must genuinely change, say so in the diagnosis: every definition you change is
  detected, listed for the approver, and cannot count as evidence that your fix works.

CASE FILES (all under ./case/)
- incident.json: the detection incident (check_id, expected/observed evidence, files). Its
  `targets` lists every incident of this source period you are asked to fix together.
  An incident's `observed_json.row_rule`, when present, is the deterministic rule that says
  which rows (or which deviation) the finding points at.
- baseline.json: what happened when the UNPATCHED pipeline ran on the case data:
  `pipeline` has one result per phase (step:<phase>) and one per declared validation check
  (validate:<check id>: pass/fail/skipped); `checks` has each check's rows checked, failing
  rows, message and a sample of offending rows; `errors` has the failing phase's error;
  `output` says, per finding, whether the damage is in the destination table the unpatched
  pipeline built (output:<source>:<check>: fail = it is there).
- baseline.json has `added` when the case data alone could not show the fault: the UNPATCHED pipeline was
  loaded from all files but the ones in `held`, and those were then added to that table, as every load in
  use does (`on`: "added" when the first load passed and the adding was tried). `failing` and `why` say what
  failed. The same two loads are done with your change, and what failed must pass.{added}
- triage.json: the deterministic triage that ran before you. It could NOT prove that the
  deviation stays out of the destination (otherwise you would not have been started); `why`
  says what it found.
- raw_files/: copies of the affected raw file(s). data_root/: the case DATA_ROOT the
  pipeline runs against (the files of the incident's source period; other incidents' files removed).
- earlier_rows.json (when a finding flags values): for each flagged row, the last rows delivered BEFORE it
  for the same thing (the same account, device, customer), newest first; earlier_files/ holds the source's
  files delivered just before. Before you call a value wrong, check it against them: a value that
  follows from the rows before it and from the other values of its own row is TRUE however far outside its
  usual range it lies. A value the earlier rows explain is never CONTAIN or
  CONTAIN_PENDING: it is a real event (ESCALATE), or NO_CHANGE when the pipeline loads it rightly.
- source_files.json (when a finding is `files.unplaced`): how the source is declared (its pattern, its days), the
  files that have a place, each one that has none with the reason, and which declared columns the newest of
  those lack and which they bring. These are facts about names and content; what they MEAN is yours to say.
- business_events.json (when present): flagged rows a business rule of this workspace already reports as
  something that happened. They may not be set aside: validation refuses it.
- refused.json (when present): changes for the same finding that were refused before, each with the reason. The same
  change is not offered again: bring another one that answers the reason, or ESCALATE and say what the owner can do.
- other_tables.json (when present): other pipelines read the same source. Their files are staged too, and
  this is the result of each, unpatched, on the case data. {others_rule}
- scope.json explains which files are in data_root. baseline.json also has `control`:
  results of the unpatched pipeline with THIS incident's files removed; anything failing
  there (`scope_artifacts`) is caused by the partial data slice, NOT by this incident or
  your patch -- do not try to fix it and do not alter validation checks for it.
{reference}
WORKFLOW
1. DIAGNOSE: read incident.json, baseline.json, the pipeline code and the raw file(s).
   Find the root cause in plain language.
2. CLASSIFY exactly one of:
   FIX       - a data-plumbing defect the code/contract can absorb safely: every row of the
               file is still true, only its form changed (a renamed column, a type or format
               drift, a parse issue, a value written in a recognisably different but
               recoverable form). The data's MEANING is unchanged and nothing is lost.
               A column that disappeared from a file is a FIX only if nothing uses it: then
               the fix is to list it under the contract's `optional_columns` for its source
               (keep it in `expected_schema`). Validation removes the column from every file
               and compares the table: if a destination column or a check uses it, it fails,
               so in that case ESCALATE instead, unless the owner answered what becomes of it.
               A NEW column a person asked to LOAD (the instruction says so) is a FIX: declare
               it in the source's `expected_schema`, list it under `optional_columns` for its
               source (files from before it appeared do not have it; they read as null), carry
               it through the pipeline unchanged and add it to the destination table and to the
               contract check that lists the table's columns. Validation compares the table
               with the one built before: every column it had must be unchanged, row for row,
               and the added column must hold exactly the values the files deliver.
               A FIX MUST NOT INVENT. Changing how the data is read, named, parsed or ordered
               is a fix. Changing the VALUES themselves (converting a unit, rescaling,
               filling in, correcting) is a fix only when the delivery itself states the
               basis: a column of the same records that says so (a unit, a scale, a format
               or version marker) and that sets the affected rows apart from the others. A
               pattern you infer from the values themselves is not a stated basis, however
               convincing. If you change values, name the
               stating column in decision.json as `"basis": {{"column": "<source column>"}}`;
               validation checks that this column is not the flagged one, does not merely
               identify the entity or the time, and takes on the flagged rows only values no
               other row has. What the owner answered to the finding is a basis too. Without either the
               answer is CONTAIN_PENDING or ESCALATE.
               A key that matches no known key may be corrected only to the single known key
               it is a near miss of, never to a guess among several.
   CONTAIN   - some ROWS (or lines) of the file are wrong in themselves and cannot be
               repaired from the file (impossible values, a required value missing, a key
               that exists nowhere, readings frozen at one value, lines that are not parsable),
               while the rest of the file is good. The fix is not code: add a rule to the
               staged contract's top-level `quarantine:` list that selects exactly those rows
               (see "Quarantine" in the contract reference), so they are set aside with their
               reason and original values and the good rows load. Use the finding's
               `row_rule` for the rule's parameters. State `max_fraction` deliberately: the
               largest share of one file's rows this rule may ever set aside before the run
               must stop instead (a little above what this incident needs, never a blanket
               value). Change nothing but the contract. Never use CONTAIN when the rows may
               be true (a real event), when most of a file is affected, or when rows are
               missing rather than wrong.
   CONTAIN_PENDING - some rows break a rule and are most likely wrong, but they MAY be
               genuine and the file cannot settle it (values outside the plausible range that
               could be a real extreme, a unit or scale that seems wrong with nothing in the
               delivery saying so). Do exactly what CONTAIN does (a quarantine rule in the
               staged contract, nothing else). The difference is what follows approval: the
               rows are set aside and the incident STAYS OPEN until a person either confirms
               they are bad or releases them into the table. Prefer this to guessing a
               correction, and to ESCALATE when setting the rows aside lets the good rows of
               the file load. It is not for a plausible real-world event whose values are most
               likely true: that is ESCALATE.
   NO_CHANGE - you can show the pipeline already handles the deviation correctly: it passes
               every phase and check on the case data and what reaches the destination is
               right as it is. Change no file.
   ESCALATE  - a plausible real-world event (e.g. genuinely alarming measured values, a
               real business anomaly), data that is missing, incomplete or stale, or anything
               where the right behaviour is ambiguous or needs a business decision. Patching
               or containing would hide a signal.
   If ESCALATE or NO_CHANGE: write agent_out/diagnosis.md (what you saw, the evidence, why
   this is the right ending, recommendation), write agent_out/decision.json, change NO other
   file, and STOP.
   An incident whose check is `person.report` was reported by a person, not raised by a
   check: `observed_json.report` is what they saw. Diagnose it like any other. Whatever you
   conclude is a recommendation to that person: the system never closes their incident.
   Where no check failed at baseline, a fix has nothing to be proven on. So FIRST turn what the person says
   into a CHECK of the table: a new entry in the contract's `validation_checks` (a built-in type where one
   says it, else a custom one{custom_check}). It states what must hold
   for every row or for the table as a whole, not the rows or values that were reported, and its description
   is one plain sentence a person can judge. Then make the fix. The system puts your check ALONE into the
   pipeline as it is and loads all the files: there it must FAIL; with your change it must pass. It stays in
   the contract. If no check can say it, make the fix without one and say so in `warnings`: the person then
   sees it as tried, with that as the objection.
   An incident whose check is `files.unplaced`: files lie in the data folder that the contract gives no place, so
   no table holds their rows (and the pipeline as it is passes, because it does not read them). Decide what is true:
   - the source is now delivered differently (on another day, under another name, in another folder, a new value in
     a part of the path): FIX its declaration. What was so until then goes into `earlier`, with the last day of the
     old way as `until`; `path_pattern` and `schedule` say how it is now. A single file that came out of turn may
     be an exception and not a new rhythm: say in the diagnosis what speaks for either, and in `decisions` what
     the owner should confirm. Never widen a pattern or a cadence so that anything would fit.
   - the files are no delivery of this source (another source, a copy, a note): ESCALATE, and say for each kind of
     file what it is and what the owner can do: set it aside, or connect it as a source of its own.
   When the new files also have another layout, the same fix maps their columns. Validation requires that every one
   of the files has a place, that no other file loses its own, that the schedule you state leaves no more days
   without a file, and that the new files can be added to the table in use.
   A finding `schema.columns_changed` says which declared columns a file lacks and which new ones it brings, and how
   many values a pair has in common. It does not say which became which: that is for you to find out, from the names,
   the values and what one row stands for. Look at every column, also at those whose names stayed.
   An incident whose `observed_json.instruction` is set was first handled by the system
   without a person (closed as nothing to change, or only recorded) and a person then asked
   for another treatment: `instruction.text` is what they want. Do exactly that if it can be
   done correctly and safely through the staged contract and pipeline, as a FIX, CONTAIN or
   CONTAIN_PENDING that passes validation. If it cannot, or it is not what the data supports,
   ESCALATE (or NO_CHANGE) and say plainly in the diagnosis why not and what would be needed.
3. If FIX: make the smallest robust patch to the staged pipeline (its module, or for a dbt pipeline its
   models). Prefer accepting
   both the old and new form (e.g. map the renamed column back to the canonical name) over
   breaking the old behaviour. Only edit the staged contract if the contract genuinely
   changes. If CONTAIN or CONTAIN_PENDING: edit only the staged contract.
   A source the contract lists as `- {{shared: <id>}}` is declared in
   contracts/shared/sources.yaml and read by other pipelines too. {shared_rule}
   Whenever you edit the contract, increment its `version` integer and append an entry (a
   string describing the change) to a top-level `change_log:` list in that yaml.
   How your change is judged (deterministically, after you finish): every check failing at
   baseline must pass and none may regress; when nothing was failing, the finding is
   re-evaluated on the destination table your patched pipeline builds; a CONTAIN or
   CONTAIN_PENDING must set aside exactly the rows the findings select, and the rest of the
   table must be unchanged; a FIX for a finding about cell values must name a stated basis
   (above). Every table that reads the source is built with and without your change, and the difference
   must be exactly what you state under `tables` in decision.json: a table you do not name must stay as it
   is, row for row, and a named one gains exactly the named columns and new values only in the named ones.
   A proposal that changes no file is never accepted as FIX, CONTAIN or CONTAIN_PENDING.
   A change that loads and passes every check, but to which one of these rules objects, is shown to the person
   with the exact objection. One with which a table does not load all the files is never offered.
   What the owner answered to a finding (its `instruction`) is a stated basis: do what they said, all of it and nothing
   else. Beside your change the person reads what it costs, counted by the system: rows taken out, set aside or changed
   and the amounts in them, also in later files. Rows that are true and only badly delivered are better kept and told
   about than taken out: say in `decisions` what the owner could do instead.
4. SELF-TEST (FIX, CONTAIN and CONTAIN_PENDING; max {max_attempts} attempts): run exactly this command from the staging dir
   and read its output; iterate until every phase and every validation check passes:
   {selftest}
   Results are written to agent_out/selftest.json (`results`: step:* / validate:*; `checks`:
   the details of each check).
5. WRITE OUTPUTS:
   - agent_out/diagnosis.md : root cause, evidence, classification reasoning, what you
     changed and why (plain language, a human reads it in a minute).
   - agent_out/decision.json : {{"decision": "FIX"|"CONTAIN"|"CONTAIN_PENDING"|"NO_CHANGE"|"ESCALATE",
     "root_cause": "<one sentence>", "attempts": <int>, "files_changed": ["<staged path>", ...]}}
     (plus `"basis": {{"column": ...}}` for a FIX that changes values), and always for a FIX:
     `"tables": {{"<pipeline id>": {{"columns_added": ["<table column>"], "columns_changed": ["<table column>"]}}}}`
     for every table whose columns or EARLIER values the change alters ({{}} when it alters none: rows of the
     new files are no alteration). Only when a person reported that a table groups or counts its rows wrongly, and
     the right table therefore has other rows: also `"rows_gone": "<why rows it has now go>"` and `"rows_new": "<why
     rows come>"` for each such table, as far as they apply. The rows are counted and shown with your reason. And
     `"warnings": ["<sentence>"]`: whatever the person who approves must know and no check can show them
     (figures of the new files that mean something else than before, a table this leaves wrong or
     incomplete, an assumption you made). When you read a delivered column under a declared name (`aliases`), its
     content is compared with what that column held: where it differs for a good reason (a value spelled anew, another
     unit), say why: `"mapping": {{"<declared column>": "<one sentence>"}}`. A pair that differs and has no stated
     reason is an objection to the change.
     When the owner answered that values a finding flags are to stay as they were delivered, the finding is still there
     after the change, and rightly: `"stays": "<their words for it, copied from the instruction>"`.
     About `warnings` again: They are shown to that person word for word; [] when there is none.
     Whatever you decide (also NO_CHANGE and ESCALATE): `"decisions": ["<question or choice>"]`, what only the
     owner of the data can decide, one plain sentence each, shown to them word for word; [] when there is none.
   - agent_out/notes.json, for a FIX after which a sentence of case/notes.json is no longer true (what the owner is told
     about how each table is made: {{"<pipeline id>": {{"decisions", "boundaries", "warnings"}}}}): for every table your change
     touches, its notes as they hold AFTER your change, every sentence that stays true copied word for word. They take the
     place of the earlier ones when the change is approved. Leave out a table whose sentences all stay true, and the file
     when that is every table.
6. Final line of your reply: `DECISION: FIX`, `DECISION: CONTAIN`, `DECISION: CONTAIN_PENDING`,
   `DECISION: NO_CHANGE` or `DECISION: ESCALATE`.
"""


DBT_RULES = """
THIS IS A dbt PIPELINE (`kind: dbt` in its contract). Its logic is SQL, not Python:
- pipelines/{pid}/models/*.sql are its models (dbt, with the pa_* macros of the reference below);
  pipelines/{pid}/tests/*.sql are its custom checks (a query that selects the offending rows);
  pipelines/{pid}/pipeline.py is one fixed line: never change it.
- A model reads a source as {{{{ ref('cleaned_<source>') }}}}: the cleaned table the SYSTEM builds from
  the raw table by the source's declaration in the contract (every declared column as its declared
  type, every other delivered column as text, plus _source_file, _period, _row). You cannot edit a
  cleaned table: change how a source is read in its declaration (contract), or what the model does
  with it (models/*.sql).
- A file without a declared column is refused when it is landed, before any model runs. A column
  the vendor RENAMED is therefore fixed in the source's declaration: `aliases: {{<declared>: [<new
  name>]}}` (see the contract reference), which landing, the cleaned table and detection honour. The key in
  `expected_schema` never changes: it is what every model, check and answer knows the column by.
  `case/stored_names.json`, when there, lists the columns the cleaned table has under another name.
- A text that stands for "no value" in a column of numbers, dates or yes/no goes into the declaration as
  `missing_values: {{<column>: [<the text>, ...]}}`: it is read as empty, and the column keeps its type.
- A FIX is a change to a model, a custom check's .sql (a redefined check, listed for the approver and
  never evidence) or the contract (a source declaration, a check, optional_columns, quarantine).
  CONTAIN and CONTAIN_PENDING change only the contract's `quarantine:`, exactly as for a Python
  pipeline: the system leaves the selected rows out of what the models read and keeps them aside.
- The self-test builds every model with dbt in a local engine (DuckDB) on the case data and runs
  every check: write SQL the macros make portable (pa_cast, pa_type, ...), not one engine's dialect.
- A model and a custom check's .sql follow the model rules (docs/dbt-models.md, below): one select,
  no template blocks ({{% ... %}}, {{# ... #}}), nothing in {{{{ }}}} but ref('...') and the platform's
  pa_ macros. Validation refuses a proposal that breaks them, as applying it would.
"""


def reference_text(case: Case) -> str:
    """For a runtime pipeline: the runtime and contract documentation the module is written against;
    for a dbt pipeline the dbt documentation and what may be changed."""
    if not case.runtime:
        return ""
    docs = Path(__file__).resolve().parents[2] / "docs"
    if case.dbt:
        return (DBT_RULES.format(pid=case.pipeline_id)
                + "\nREFERENCE (dbt pipelines and their contract)\n\n"
                + (docs / "dbt.md").read_text() + "\n\n" + (docs / "dbt-models.md").read_text() + "\n\n"
                + (docs / "contract.md").read_text() + "\n")
    return ("\nREFERENCE (the pipeline is built on pipeline_agent.runtime; the module follows these rules)\n\n"
            + (docs / "runtime.md").read_text() + "\n\n" + (docs / "contract.md").read_text() + "\n")


def selftest_command(settings: Settings, case: Case) -> str:
    """The validation run's command on the staged copy; its scratch space is inside staging, the
    only place the agent's sandboxed shell may write."""
    from .checks import REPO
    argv = runner_argv(settings, Path("."), case.pipeline_id, case.steps, Path("case/data_root"),
                       Path("agent_out/work"), "agent", Path("agent_out/selftest.json"), own_files=True)
    # The case's data root is a scoped copy that holds no restricted file, and the agent's shell
    # refuses any command that names a restricted pattern: the self-test does not name them.
    while "--restricted" in argv:
        i = argv.index("--restricted")
        del argv[i:i + 2]
    return f"PYTHONPATH={REPO} " + " ".join(f'"{a}"' if " " in a else a for a in argv)


def added_rule(settings: Settings, case: Case) -> str:
    """How the agent can try the two loads of ``added`` itself, when its files were laid out for it (tried.py)."""
    if not (case.staging / "case" / "added" / "all").is_dir():
        return ""
    from .checks import REPO

    def one(folder: str) -> str:
        argv = runner_argv(settings, Path("."), case.pipeline_id, case.steps, Path("case/added") / folder, Path("agent_out/work"),
                           "added", Path(f"agent_out/added_{folder}.json"), own_files=True)
        while "--restricted" in argv:
            i = argv.index("--restricted")
            del argv[i:i + 2]
        return f"PYTHONPATH={REPO} " + " ".join(f'"{a}"' if " " in a else a for a in [*argv, "--cache", "agent_out/work/added_cache", "--as-live"])
    return ("\n  To try both loads yourself (the files are in case/added/first and case/added/all):\n  "
            f"rm -rf agent_out/work/added*; {one('first')} && {one('all')}")


def shared_rule(case: Case) -> str:
    """What a proposal may do to a shared source declaration: change it only when a person asked
    for what needs it (an instruction such as loading a new column); then the change is proven for
    every pipeline that reads the source and approved once (brief T2, part 3c)."""
    from .case import may_change_shared
    if may_change_shared(case.targets or [case.incident]) and \
            (case.staging / "contracts" / "shared" / "sources.yaml").exists():
        return ("What was found is about the source itself (its columns, its files, its days), or a person asked for this treatment, so\n"
                "   contracts/shared/sources.yaml is staged and you MAY change the shared declaration when the\n"
                "   treatment needs it, and only what it needs. A renamed column: `aliases` there (with `divide_by` or\n"
                "   `multiply_by` when its unit is another one). Another day, name or folder: `earlier`. Whose clock its\n"
                "   times are: `time_zone`. A new column to\n"
                "   load: declare it in the shared declaration's expected_schema AND its own `optional_columns`\n"
                "   list, since the files from before it appeared lack it for every reader.\n"
                "   When a file changed its form, establish what ONE ROW of it stands for before and after, and\n"
                "   whether each table still holds one row for what its own checks say identifies a row.\n"
                "   Validation then builds EVERY pipeline that reads the source and requires each of their\n"
                "   tables to be unchanged, except what the person asked for; one approval applies it for all.\n"
                "   What another pipeline's own model needs for the new files is that pipeline's finding, not yours:\n"
                "   say it in the diagnosis.")
    return ("A proposal for one pipeline cannot change that file (validation fails if it differs). If\n"
            "   only a change to a shared declaration would fix the incident, ESCALATE and say which change.")


def others_rule(settings: Settings, case: Case) -> str:
    """What one answer for several tables means (brief X8, D3)."""
    if not case.others:
        return ""
    tests = "\n  ".join(selftest_command(settings, case.of(o)).replace("selftest.json", f"selftest_{o}.json") for o in case.others)
    return ("Yours is the ONE answer for this\n  finding, for every one of these tables: " + ", ".join(case.others) + ". A FIX must be made in each\n"
            "  table the deviation reaches (its own model, or the shared declaration once for all), and rows set\n"
            "  aside need the same rule in the contract of each. Leave a table's files as they are when its\n"
            "  result shows nothing is wrong there. Say in the diagnosis what the finding means for each table.\n"
            "  Validation judges every one of them. Self-test each one you change:\n  " + tests)


def restricted_rule(patterns) -> str:
    """The answer-key rule, naming the workspace's restricted_files patterns (none: no rule)."""
    if not patterns:
        return ""
    return ("\n- NEVER read, open, list, grep, copy or reference any file matching "
            + ", ".join(patterns) + " (anywhere).\n  Such files are the evaluation answer key; reading "
            "one invalidates the research. If you find\n  yourself wanting ground truth, work only from "
            "the case files.")


def build_prompts(settings: Settings, case: Case) -> tuple[str, str]:
    editable = ", ".join(r for r in case.live_files if not r.endswith("__init__.py"))
    system = SYSTEM.format(max_attempts=settings.max_attempts,
                           selftest=selftest_command(settings, case), editable=editable,
                           reference=reference_text(case), shared_rule=shared_rule(case),
                           others_rule=others_rule(settings, case), added=added_rule(settings, case),
                           custom_check=": pipelines/" + case.pipeline_id + "/tests/<id>.sql, a query that selects the offending rows"
                           if case.dbt else ', a function decorated @pipeline.check("<id>")',
                           restricted=restricted_rule(settings.restricted_files))
    user = (f"Incident {case.incident['incident_id']} on pipeline {case.pipeline_id} "
            f"(source {case.incident['source_id']}, period {case.incident['period']}): "
            f"{', '.join(t['check_id'] for t in (case.targets or [case.incident]))}. "
            f"Start by reading case/incident.json and "
            f"case/baseline.json. Staged files you may edit: {', '.join(case.live_files)}.")
    return system, user


async def run_agent(settings: Settings, case: Case) -> dict:
    """Run the SDK session; returns {'ok': bool, 'error': str|None, 'transcript': [...]}."""
    system, user = build_prompts(settings, case)
    box = containment(settings, case)
    opts = box.options(system, max_turns=80)
    log: list = []
    try:
        async for msg in until_answered(query(prompt=user, options=opts), at_home(case.staging, "agent_out/decision.json", "agent_out/diagnosis.md")):
            for block in getattr(msg, "content", []) or []:
                text = getattr(block, "text", None)
                if text:
                    from .. import timeline as TL
                    TL.mark("agent: says", chars=len(text))
                    print(text)
                    log.append(text)
                if getattr(block, "name", None):
                    from .. import timeline as TL
                    TL.mark("agent: tool call", tool=block.name, input=str(getattr(block, "input", ""))[:80])
                    line = f"{TOOL_LINE}{block.name}: {str(getattr(block, 'input', ''))[:110]}"
                    print(line.replace("\n", " "))
                    log.append(line)
    except Exception as e:  # SDK/auth/network failure -> recorded, verdict FAILED
        (case.root / "agent_transcript.txt").write_text("\n".join(log + [f"stopped: {type(e).__name__}: {e}"]))
        return {"ok": False, "error": f"{type(e).__name__}: {e}", "transcript": log, "refused": box.log}
    log.append(f"containment: {len(box.log)} tool call(s) refused" + "".join(
        f"\n  refused {t}: {r}" for t, r in box.log))
    (case.root / "agent_transcript.txt").write_text("\n".join(log))
    (case.root / "refusals.json").write_text(json.dumps(box.log, indent=1))
    return {"ok": True, "error": None, "transcript": log, "refused": box.log}


def containment(settings: Settings, case: Case):
    """The healing session's containment (generation/containment.py): edits only to the staged
    pipeline files, reads only inside staging, a sandboxed shell that may write only in staging and
    cannot read the live workspace folders or the live data root."""
    from ..generation.containment import Containment
    deny = [settings.data_root, *settings.live_dirs(), settings.warehouse_db, settings.incidents_db]
    for p in (settings.records_dir, settings.learned, settings.thresholds, settings.airflow_snapshot):
        if p:
            deny.append(p)
    deny = [str(Path(p).resolve()) for p in deny
            if not str(case.staging.resolve()).startswith(str(Path(p).resolve()) + "/")]
    return Containment(staging=case.staging, read_roots=(), restricted=settings.restricted_files,
                       readonly=("case",), deny_read=tuple(deny))


TOOL_LINE = "  [tool] "


def last_words(session: dict) -> str:
    """The last thing the agent wrote in a session that left no decision ("" when it wrote nothing)."""
    said = [str(x).strip() for x in session.get("transcript") or [] if not str(x).startswith((TOOL_LINE, "containment: "))]
    return next((x for x in reversed(said) if x), "")


def read_decision(case: Case) -> dict | None:
    p = case.staging / "agent_out" / "decision.json"
    try:
        return json.loads(p.read_text())
    except (OSError, ValueError):
        return None
