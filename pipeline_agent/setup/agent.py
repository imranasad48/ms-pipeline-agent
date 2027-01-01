"""The setup agent: it proposes words and choices; fixed rules check every one of them.

A session is a contained Claude Agent SDK session (generation/containment.py, as the generation and
healing agents are): it works in its own staging folder under <workspace>/state/setup/agent/, may
read that folder and the workspace's data root except restricted names, may write only inside the
staging folder (never its context/), has no network and no container tools, and runs on the
subscription sign-in (no API key is read or set). It is started as a subprocess

    python -m pipeline_agent.setup agent --dir <staging>

whose argv a test replaces with a stand-in. What it is asked is in <staging>/context/ (task.json,
the deterministic profile, the facts of each source, the person's own words); what it answers is
ONE file, <staging>/out/answer.json. Three tasks:

    understand   per source: a friendly name, a one-line meaning, what one row is, which of the
                 profile's candidate keys identifies a row, which of the profile's links are meant,
                 and a name and meaning per column. With a correction from the person: the same,
                 revised.
    plan         the ready-to-use tables worth building (each from named sources, with its columns
                 and where each comes from) and candidate business alerts of the existing kinds.
    names        friendly names and meanings for the sources, tables and columns of a workspace
                 that already has pipelines.

``check_*`` are the rules: an answer may only choose among what the profile found (a key must be a
candidate key, a link one of the profile's references, a column one the source has, a source one
that was connected) and every text must be one short line. What does not hold is dropped and listed
(the engineer view shows it); the person sees only what passed.
"""
from __future__ import annotations

import json
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

from .. import names as N

TASKS = ("understand", "plan", "names")
TIME_LIMIT_S = 900.0
MAX_ALERTS = 12
MAX_QUESTIONS = 8
MAX_COLUMNS = 40                    # of one proposed table: what a person can still read through before saying yes
ID_RE = re.compile(r"^[a-z][a-z0-9_]{1,47}$")

COMMON = """You help a person who runs a business and has NO data engineer set up their data. You work in the
current folder. Read context/task.json first; it says which task this is and names the other files
in context/. Your whole answer is ONE file: out/answer.json (valid JSON, UTF-8). Write nothing else
outside out/. Do not print the answer instead of writing the file.

HARD RULES
- Facts come from context/profile.md and context/facts.json, which were measured on the data by
  fixed rules. You may also read the data files under the data root named in task.json to see real
  values. Never state anything about the data that the profile or the files do not show. Never
  invent a figure, a value, a column or a file.
- You choose only among what the profile found. An identifying column set is one of the source's
  "keys" in facts.json, or contains one of them (with other columns of the source). The profile
  tries one and two columns together, never more: where a row is identified by others, name them,
  and the system counts every row of the source for them. A link must be one of the source's "links" in facts.json.
  A column must be one of the source's columns, spelled exactly as in facts.json.
- Every figure you write is checked against what was counted, and a sentence whose figure does not
  equal the thing it counts is not shown. Count before you write, and prefer no figure at all.
- Words are for a person who knows the business and no data engineering: short, plain, concrete.
  No jargon (no "schema", "primary key", "foreign key", "dimension", "fact table", "ETL",
  "pipeline", "incremental"). A name is 1 to 4 words, in the business's own terms where the
  person's description gives them; a meaning is ONE short sentence; "row" is ONE sentence that
  starts with "One row is".
- The person's description (context/said.txt) tells you what the business is and what they call
  things: use their words. Where they and the data disagree, the data decides what is true and your
  reply says so plainly.
- Restricted files are never read. Do not try to read outside this folder and the data root.
- Finish by printing exactly one line: FINAL STATUS: SUCCESS (or FINAL STATUS: FAILED <why>).
"""

UNDERSTAND = """TASK: understand
For EVERY source in context/facts.json write, under "sources" keyed by the source's key:
  "name"     what the business would call it (1 to 4 words)
  "meaning"  one short sentence: what it is and where it comes from, as far as the data and the
             person's words show
  "row"      "One row is ..." (what a single record stands for)
  "key"      the list of columns that identifies a row: one of that source's "keys" in
             facts.json (or that key with further columns of the source, when the business
             identifies a record that way), or the three or more columns that do together when
             "keys" has none that fits, or [] when nothing identifies a row. A key that
             holds a measured quantity (an amount, a weight, a count) is unique by coincidence:
             take one without, if there is one
  "identified" ONLY when the person's words say what identifies a row, or what there is one row for:
             {"said": their words, copied exactly}. One sentence may say it for many sources: then
             give it, and the columns it means as "key", to EVERY source it speaks about, also when
             "keys" does not have them. Never write that columns do not identify a row: the system
             counts that, and asks the person about the rows that contradict it
  "links"    the links that are real relationships of the business, each copied from that source's
             "links" in facts.json as {"column", "to", "to_column"} (leave out the ones that are a
             coincidence of values)
  "columns"  for every column of the source: {"name": 1 to 4 words, "meaning": one short sentence}
  "arrives"  ONLY when the person's words say how often this source comes, or on which day:
             {"cadence": "hourly"|"daily"|"weekly"|"monthly"|"quarterly"|"yearly"|"irregular"|"once"
             (it came once, no other file is expected)|"replaced" (the same file is written again
             under its name), "weekday": "Monday" to "Sunday" or null, "said": the person's words
             that say it, copied exactly}. One sentence of theirs may say it for many sources ("every
             month we get a file of each", "the lists came once"): then give it to EVERY source it
             speaks about. Leave it out when they do not say it: the files are measured
  "time_zone" ONLY for a source whose rows say a time of day without saying whose clock it is
             (facts.json lists such columns under "says_no_zone"; a time may also be spread over
             several columns, a day beside an hour): {"zone": the zone's name in the tz database
             ("Europe/Paris", "UTC") when the person's words or the data show where that clock
             stands, else null, "why": one short sentence saying what shows it, "columns": the
             columns that say the time, "said": the person's words when THEY say whose clock it is,
             copied exactly, else null}. The person is asked about it; never assume world time
  "counted"  ONLY when the person says that nothing identifies a row of this source, or that every row
             of it counts: {"said": their words, copied exactly}. One sentence may say it for many
             sources ("in the others, count every row"): then give it to EVERY source it speaks
             about, and to no source whose identifier they leave as it is
Also "reply": one or two plain sentences to the person saying what you looked at and anything they
should check. If context/task.json has a "correction", the person corrected what is in
context/current.json: change exactly what they asked (for the source named, or for all if none is
named), keep everything else as it is in current.json. Then also give, at the top of the answer:
  "identifier"  "named" when the person says which columns identify a row, "rejected" when they only
                say that the present ones do not, "not mentioned" otherwise
When it is "named", put EXACTLY the columns the person means into that source's "key", also when
the data seems to contradict them: the system counts the rows itself and asks the person about the
ones that contradict it. When it is "rejected", put []. Do not argue about the identifier in
"reply". Let "reply" say in one sentence what else you changed, or, for anything you did not
change, why the data does not allow it.

out/answer.json: {"reply": "...", "sources": {"<key>": {"name": ..., "meaning": ..., "row": ...,
"key": [...], "links": [...], "columns": {"<column>": {"name": ..., "meaning": ...}},
"arrives": {...}, "time_zone": {...}, "counted": {...}}}}
"""

PLAN = """TASK: plan
The person confirmed what each source is (context/current.json). Propose what to build for them.

"tables": the ready-to-use tables a person in this business would open. Go through the person's words
(context/said.txt) line by line: everything they describe, name or say they want to know must be
answered by a table you propose, as many tables as that takes. Do not pad: each table answers a real
question, and a source that is a plain list of things is worth a table of its own only if somebody
would look at it. (A source no table uses is still loaded and watched, so nothing is lost by leaving
it out.) Each:
  "id"       lowercase letters, digits and underscores, starting with a letter (2 to 40 characters)
  "name", "meaning", "row"   as for a source
  "sources"  the keys of the sources it is built from (1 to {max_sources}), exactly as in facts.json
  "columns"  its columns, in order (at most {max_columns}). Each: {{"id": lowercase identifier, "name", "meaning",
             "from": {{"source": "<key>", "column": "<column>"}}}} when the column carries a
             source column as it is, or "from": null when it is worked out from others (then the
             meaning says from what, in plain words)
  "how"      two to four plain sentences an engineer could build it from: which sources, joined on
             which of their links, one row per what, what is worked out and how
Every source column a table needs must be in the profile. Use the confirmed keys and links.

"alerts": real-world problems worth telling the person about, at most {max_alerts}, ONLY of these
kinds, each on ONE of the tables you propose and using only that table's column ids:
  kind "limit"       {{"column": id, "direction": "above"|"below", "limit": {{"value": number}} or
                      {{"column": id}}}}  a value beyond a limit: "above" is greater than it and "below" less
                      than it, the limit itself is not told, and "why" and "message" say it like that
  kind "later_than"  {{"time": id, "reference": {{"column": id}}, "allowance": "0"|"30m"|"6h"|"2d"}}
                      one time later than another
  kind "past_date"   {{"column": id, "relative_to": "clock"}} with optional "when" conditions
                      a date that has passed
Each alert also has "id" (identifier), "name" (a few plain words), "table", "message" (one sentence
the person reads when it happens), "per" (the column ids that name the thing it is about), and
"why" (one sentence: why this business would want to hear it). Propose a fixed number as a limit
only when the person's description or the nature of the value gives it; say in "why" where it comes
from. The system shows the real range of that column beside it. Propose none rather than a weak one.

"questions": 3 to {max_questions} questions for a first dashboard, in plain words. First the ones the person
said they want to know (context/said.txt), close to their own words; then others these tables answer.
Each: {{"question": one short question ending in "?", "table": the id of ONE table you propose,
"columns": [the ids of that table's columns that answer it]}}. A question whose table or columns you
do not propose is dropped.

If context/previous.json is there, it is your previous proposal, as the person left it (a table with
"kept": false is one they said not to build), and context/task.json holds their "request" for this one.
Start from the previous proposal: keep every table the request does not touch, with the same "id",
"name" and columns; add or change what the request asks; never drop a table they kept unless they ask.
If the request asks for something this data cannot give, say so in "reply" and say what is missing.

"not_as_asked": everything the person asked for (context/said.txt, and the request) that your proposal does not
do, or does in another way than they said: because the data does not have it, because it goes beyond a limit
above, or because you chose otherwise. Each: {{"asked": what they asked for, close to their words, "why": the
reason in plain words, "instead": what you propose in its place, or ""}}. A wish that is changed or left out and
not listed here is a fault: the person must never find out from the finished tables. [] when everything they
asked for is there as they asked.

Also "reply": one or two plain sentences on what you propose and why.

out/answer.json: {{"reply": "...", "tables": [...], "alerts": [...], "questions": [...], "not_as_asked": [...]}}
"""

NAMES = """TASK: names
This workspace already has its tables. context/declared.json lists its sources and its ready-to-use
tables with their columns; context/briefs.json says what each table is for, as its builder wrote it.
Propose friendly words for ALL of them:

out/answer.json: {"reply": "...",
  "sources": {"<source id>": {"name", "meaning", "row", "columns": {"<column>": {"name", "meaning"}}}},
  "tables":  {"<table>":     {"name", "meaning", "row", "columns": {"<column>": {"name", "meaning"}}}}}

Use exactly the ids and column ids of declared.json. Two sources must not share a name, nor two
tables. Give every column a name; give a meaning wherever the profile or the brief shows what the
column holds.
"""


def system_prompt(task: str) -> str:
    from ..dashboard.jobs import MAX_SOURCES as JOB_SOURCES
    body = {"understand": UNDERSTAND, "plan": PLAN.format(max_alerts=MAX_ALERTS, max_questions=MAX_QUESTIONS, max_sources=JOB_SOURCES,
                                                                       max_columns=MAX_COLUMNS),
            "names": NAMES}[task]
    return COMMON + "\n" + body


# ------------------------------------------------------------------ running a session
class AgentConfig:
    """How the setup agent is started for a workspace. ``argv``: the command (a test puts a
    stand-in here); "--dir <staging>" is appended."""

    def __init__(self, ws, argv: list | None = None, time_limit_s: float = TIME_LIMIT_S):
        self.ws = ws
        self.argv = list(argv or [sys.executable, "-m", "pipeline_agent.setup", "agent"])
        self.time_limit_s = time_limit_s

    def folder(self) -> Path:
        return Path(self.ws.root) / "state" / "setup" / "agent"


def prepare(cfg: AgentConfig, task: str, context: dict) -> Path:
    """A fresh staging folder with the task's context written into it. ``context``: {file name: text
    or a JSON-able value}."""
    base = cfg.folder()
    base.mkdir(parents=True, exist_ok=True)
    n = 1 + max([int(p.name.split("-")[0]) for p in base.iterdir() if p.name.split("-")[0].isdigit()] or [0])
    d = base / f"{n:03d}-{task}"
    (d / "context").mkdir(parents=True)
    (d / "out").mkdir()
    ws = cfg.ws
    job = {"task": task, "data_root": str(ws.data_root), "restricted": list(ws.restricted_files),
           "files": sorted(context), "answer": "out/answer.json"}
    for name, value in context.items():
        (d / "context" / name).write_text(value if isinstance(value, str) else
                                          json.dumps(value, indent=1, default=str, ensure_ascii=False))
    (d / "context" / "task.json").write_text(json.dumps({**job, **(context.get("task.json") or {})}
                                                         if isinstance(context.get("task.json"), dict) else job,
                                                         indent=1, ensure_ascii=False))
    return d


def run(cfg: AgentConfig, task: str, context: dict, cancelled=lambda: False) -> dict:
    """One session. {"ok", "answer" (the parsed file or None), "error", "dir", "seconds"}. The
    session's output goes to <staging>/log.txt (lines naming a restricted file are withheld)."""
    from ..workspace import mentions_restricted
    d = prepare(cfg, task, context)
    started = time.monotonic()
    log = d / "log.txt"
    with open(log, "w") as out:
        import os
        repo = str(Path(__file__).resolve().parents[2])     # the session runs in its staging folder: the package by its full path
        env = {**os.environ, "PYTHONUNBUFFERED": "1",
               "PYTHONPATH": os.pathsep.join([repo] + [str(Path(x).resolve()) for x in
                                                       os.environ.get("PYTHONPATH", "").split(os.pathsep) if x])}
        proc = subprocess.Popen(cfg.argv + ["--dir", str(d)], cwd=str(d), stdin=subprocess.DEVNULL, env=env,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, start_new_session=True)
        try:
            import threading

            def pump():
                for line in proc.stdout:
                    out.write("[a line naming a restricted file was withheld]\n"
                              if mentions_restricted(line, cfg.ws.restricted_files) else line)
                    out.flush()
            t = threading.Thread(target=pump, daemon=True)
            t.start()
            while proc.poll() is None:
                if cancelled() or time.monotonic() - started > cfg.time_limit_s:
                    _kill(proc)
                    return {"ok": False, "answer": None, "dir": str(d), "seconds": time.monotonic() - started,
                            "error": "it was stopped" if cancelled() else "it took too long and was stopped"}
                time.sleep(0.1)
            t.join(timeout=5)
        finally:
            if proc.poll() is None:
                _kill(proc)
    secs = time.monotonic() - started
    text = log.read_text(errors="replace")
    f = d / "out" / "answer.json"
    failed = re.findall(r"FINAL STATUS:\s*FAILED[^\n]*", text)
    if failed:
        return {"ok": False, "answer": None, "dir": str(d), "seconds": secs, "error": failed[-1].strip()}
    try:
        answer = json.loads(f.read_text())
    except (OSError, ValueError) as ex:
        why = "it wrote no answer" if not f.exists() else f"its answer is not readable ({type(ex).__name__})"
        return {"ok": False, "answer": None, "dir": str(d), "seconds": secs,
                "error": why + (f" (exit code {proc.returncode})" if proc.returncode else "")}
    if not isinstance(answer, dict):
        return {"ok": False, "answer": None, "dir": str(d), "seconds": secs, "error": "its answer is not a JSON object"}
    return {"ok": True, "answer": answer, "dir": str(d), "seconds": secs, "error": ""}


def _kill(proc) -> None:
    import os
    import signal
    try:
        os.killpg(proc.pid, signal.SIGTERM)
        proc.wait(timeout=5)
    except Exception:                                     # noqa: BLE001
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except Exception:                                 # noqa: BLE001
            pass


def cmd_agent(a) -> int:
    """The real session (python -m pipeline_agent.setup agent --dir D)."""
    import anyio
    from claude_agent_sdk import query

    from .. import workspace as W
    from ..agent_end import at_home, until_answered
    from ..generation.containment import Containment, workspace_deny_read
    d = Path(a.dir).resolve()
    job = json.loads((d / "context" / "task.json").read_text())
    ws = W.load(d.parents[3])                            # <workspace>/state/setup/agent/<n>-<task>
    box = Containment(staging=d, read_roots=(Path(job["data_root"]),), restricted=tuple(job.get("restricted") or ()),
                      deny_read=tuple(workspace_deny_read(ws, keep=d)))
    opts = box.options(system_prompt(job["task"]), max_turns=a.max_turns)
    print(f"setup agent: task {job['task']}, staging {d}")
    print(f"containment: tools {', '.join(opts.tools)}; hook-enforced paths; sandboxed shell "
          f"({len(opts.sandbox['filesystem']['denyRead'])} paths unreadable)", flush=True)
    task = (f"Do the task described in context/task.json (task: {job['task']}). The data root is {job['data_root']}. "
            "Write out/answer.json, then print the FINAL STATUS line.")

    async def go():
        async for msg in until_answered(query(prompt=task, options=opts), at_home(d, "out/answer.json")):
            for block in getattr(msg, "content", []) or []:
                t = getattr(block, "text", None)
                if t:
                    print(t, flush=True)
                name = getattr(block, "name", None)
                if name:
                    print(f"  [tool] {name}: {str(getattr(block, 'input', ''))[:160]}".replace("\n", " "), flush=True)
            if type(msg).__name__ == "ResultMessage":
                print(f"\n=== turns: {getattr(msg, 'num_turns', '?')} | subscription ===", flush=True)

    anyio.run(go)
    print(f"containment: {len(box.log)} tool call(s) refused" + "".join(f"\n  refused {t}: {r}" for t, r in box.log))
    (d / "refusals.json").write_text(json.dumps(box.log, indent=1))
    return 0


# ------------------------------------------------------------------ the rules on an answer
def _one_line(v, limit: int) -> str:
    s = re.sub(r"\s+", " ", str(v or "")).strip()
    s = re.sub(r"[<>\x00-\x1f]", "", s)
    return s if len(s) <= limit else s[:limit - 1].rstrip() + "…"


def plain_name(ident: str) -> str:
    """An id shown as words (what a page shows when no friendly name is given)."""
    s = re.sub(r"\.[A-Za-z0-9]+$", "", str(ident).split("#")[-1].split("/")[-1])
    s = re.sub(r"[_\s*]+", " ", s).strip()
    return (s[:1].upper() + s[1:]) if s else str(ident)


def default_understanding(source: dict) -> dict:
    """What is said of a source when no agent has said anything: its id as words, the first key
    the profile found (one without a quantity first), every link the profile found."""
    from .identity import first_key
    f = source.get("facts") or {}
    return {"name": plain_name(source.get("id") or source["key"]), "meaning": "", "row": "",
            "key": first_key(f),
            "links": [{k: ln[k] for k in ("column", "to", "to_column")} for ln in f.get("links") or []],
            "columns": {}}


def check_understanding(answer: dict, sources: dict, previous: dict | None = None,
                        correction: dict | None = None, said: str = "") -> tuple[dict, list]:
    """(what holds, what was dropped and why) for an ``understand`` answer. ``sources``: {key: the
    surveyed source with its facts}; ``previous``: {key: understanding} kept where the answer says
    nothing usable. ``correction`` ({"source", "text"}): the answer to a person's correction: only
    the source they corrected may change. An identifier the profile did not find is returned under
    "wanted" for the caller to measure (flow.py), with the person's words for it, if there are any, under "identified_said". ``said``: everything they wrote so far;
    what the answer gives as their words has to stand there."""
    out, dropped = {}, []
    given = answer.get("sources") if isinstance(answer.get("sources"), dict) else {}
    for k in given:
        if k not in sources:
            dropped.append(f"{k}: not a source that was connected")
    for key, src in sources.items():
        f = src.get("facts") or {}
        base = dict((previous or {}).get(key) or default_understanding(src))
        a = given.get(key)
        if correction and correction.get("source") not in (None, key):
            out[key] = base                              # the person said nothing about this one
            continue
        if not isinstance(a, dict):
            if key not in (previous or {}):
                dropped.append(f"{key}: the answer says nothing about it; shown by its id")
            out[key] = base
            continue
        u = dict(base)
        for field, limit in (("name", N.NAME_MAX), ("meaning", N.LINE_MAX), ("row", N.LINE_MAX)):
            if isinstance(a.get(field), str) and a[field].strip():
                u[field] = _one_line(a[field], limit)
        if "key" in a:
            key_cols = [str(c) for c in a["key"]] if isinstance(a.get("key"), list) else None
            if isinstance(a.get("identified"), dict):
                from .. import rhythm as R
                u["identified_said"] = R.quoted(a["identified"].get("said"), said, (correction or {}).get("text") or "")
            if key_cols == []:
                u["key"] = []
            elif key_cols and correction and key_cols == list(base.get("key") or []):
                u["key"] = key_cols                      # as it stands
            elif key_cols is not None and len(set(key_cols)) == len(key_cols) <= 4 \
                    and set(key_cols) <= {c["name"] for c in f.get("columns") or []} \
                    and any(set(c) <= set(key_cols) for c in f.get("keys") or []):
                u["key"] = key_cols                      # a key the profile found, or one with more of the source's columns
            else:
                could = key_cols and len(set(key_cols)) == len(key_cols) <= 8 and set(key_cols) <= {c["name"] for c in f.get("columns") or []}
                if could:
                    u["wanted"] = key_cols
                if not could or correction:              # (else the profile, which tries two columns at most, does not know it: counted by the caller)
                    dropped.append(f"{key}: {a.get('key')!r} does not identify a row in the data (the profile found: "
                                   f"{f.get('keys') or 'no key'})")
        if "links" in a and isinstance(a.get("links"), list):
            real = {(ln["column"], ln["to"], ln["to_column"]) for ln in f.get("links") or []}
            links = []
            for ln in a["links"]:
                t = (ln.get("column"), ln.get("to"), ln.get("to_column")) if isinstance(ln, dict) else None
                if t in real and ln["to"] in sources:
                    links.append({"column": t[0], "to": t[1], "to_column": t[2]})
                else:
                    dropped.append(f"{key}: the link {ln!r} is not one the data shows")
            u["links"] = links
        have = {c["name"] for c in f.get("columns") or []}
        words = (said, (correction or {}).get("text") or "")
        if isinstance(a.get("arrives"), dict):
            _rhythm(key, a["arrives"], f, u, dropped, words)
        if isinstance(a.get("time_zone"), dict):
            _clock(key, a["time_zone"], have, u, dropped, bool(correction), words)
        if isinstance(a.get("counted"), dict):
            _counted(key, a["counted"], base, u, dropped, words, bool(correction and correction.get("source")))
        cols = dict(u.get("columns") or {})
        for c, v in (a.get("columns") or {}).items() if isinstance(a.get("columns"), dict) else []:
            if c not in have:
                dropped.append(f"{key}: no column {c!r} in the data")
                continue
            if isinstance(v, dict):
                w = {x: _one_line(v[x], lim) for x, lim in (("name", N.NAME_MAX), ("meaning", N.LINE_MAX))
                     if isinstance(v.get(x), str) and v[x].strip()}
                if w:
                    cols[c] = {**(cols.get(c) or {}), **w}
        u["columns"] = cols
        out[key] = u
    seen: dict = {}
    for key, u in out.items():                           # two sources a person could not tell apart
        n = u["name"].lower()
        if n in seen:
            u["name"] = _one_line(f"{u['name']} ({plain_name(sources[key].get('id') or key)})", N.NAME_MAX)
            dropped.append(f"{key}: its name was also the name of {seen[n]}; the id was added to tell them apart")
        seen[u["name"].lower()] = key
    return out, dropped


DAYS = ("Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday")


def _counted(key: str, a: dict, base: dict, u: dict, dropped: list, words, about_it: bool) -> None:
    """The person says that nothing identifies a row, perhaps for many sources in one sentence: taken for each one that has no
    identifier. One that has an identifier keeps it (``base``: as it was), unless the sentence names it or was written about it."""
    from .. import rhythm as R
    from .identity import speaks_of
    if not (quote := R.quoted(a.get("said"), *words)):
        dropped.append(f"{key}: that nothing identifies a row is not in the person's words ({a.get('said')!r})")
        return
    if base.get("key") and not about_it and not speaks_of(base, quote):
        dropped.append(f"{key}: it has an identifier the data bears out ({', '.join(base['key'])}); a sentence about many sources does not take it away")
        u.pop("wanted", None)
        u.update(key=list(base["key"]), counted_now=True)
        return
    u.pop("asked", None)
    u.pop("wanted", None)
    u.update(key=[], key_confirmed=True, counted_said=quote, counted_now=True)


def _rhythm(key: str, a: dict, f: dict, u: dict, dropped: list, words=()) -> None:
    """The rhythm the person stated, kept when the files that are here do not contradict it; else the person is told."""
    from .. import rhythm as R
    from .survey import arrives, rhythm_fits
    cad, day = str(a.get("cadence") or ""), str(a.get("weekday") or "").strip().capitalize() or None
    if cad not in R.STATED or (day is not None and day not in DAYS):
        dropped.append(f"{key}: {a!r} is not a rhythm a source can have")
        return
    told = {"cadence": cad, "weekday": day if cad == "weekly" else None}
    if quote := R.quoted(a.get("said"), *words):
        told["said"] = quote
    if cad == "weekly" and day is None:                  # "every week": the day is the one the files show
        seen = (f.get("days") or {}).get("weekdays") or []
        told["weekday"] = seen[0] if len(seen) == 1 else None
        if told["weekday"] is None and (f.get("days") or {}).get("granularity") == "day":
            u["rhythm_not"] = f"You said it comes every week. I need the day: the dates in its files' names fall on {' and '.join(seen) or 'no day'}."
            return
    if why := rhythm_fits(told, f):
        dropped.append(f"{key}: the stated rhythm does not fit the files: {why}")
        u["rhythm_not"] = f"You said it comes {arrives(cad, told['weekday'])}, but {why}. I go by the files until you say more."
        u.pop("arrives", None)
        return
    u.pop("rhythm_not", None)
    u.pop("rhythm_open", None)
    u["arrives"] = told


def _clock(key: str, a: dict, have: set, u: dict, dropped: list, corrected: bool, words=()) -> None:
    """Whose clock the times are, as the agent reads it from the person's words or the data: a proposal, until the
    person says it. What the person chose is changed only by their own correction."""
    from .. import moments as MO
    zone = a.get("zone")
    if zone and zone != MO.UNKNOWN and not MO.known(zone):
        dropped.append(f"{key}: {zone!r} is no time zone")
        zone = None
    if u.get("zone_confirmed") and not corrected:
        return
    u["zone_columns"] = [str(c) for c in a.get("columns") or [] if str(c) in have]
    if zone:
        if corrected and zone != u.get("time_zone"):
            u.pop("zone_confirmed", None)
        u["time_zone"], u["zone_why"] = str(zone), _one_line(a.get("why"), N.LINE_MAX)
        from .. import rhythm as R
        if R.quoted(a.get("said"), *words):              # their own words: nobody is asked again, however many sources they spoke about
            u["zone_confirmed"] = True


def check_plan(answer: dict, sources: dict, taken_ids=(), source_ids=()) -> tuple[dict, list]:
    """(the plan that holds: {"tables", "alerts", "questions", "not_as_asked"}, what was dropped and why).
    "not_as_asked": what the person is told on the page: the wishes the agent says it did not meet, and the tables
    and alerts of its proposal that the rules did not let through, each with the reason. An id that cannot be used
    everywhere a table's id is used is replaced by one that can (ids.py), before the person sees the proposal.
    ``source_ids``: sources of the workspace beside these."""
    from .. import business as B
    from .. import ids as IDS
    from ..dashboard.jobs import MAX_SOURCES as JOB_SOURCES
    tables, dropped, ids, called = [], [], set(taken_ids), {}
    of_sources = {*sources, *source_ids}
    names = set()
    told = [{k: _one_line(x.get(k), N.LINE_MAX) for k in ("asked", "why", "instead")}
            for x in (answer.get("not_as_asked") if isinstance(answer.get("not_as_asked"), list) else [])
            if isinstance(x, dict) and str(x.get("asked") or "").strip()]

    def refused(t, why):
        told.append({"asked": _one_line(t.get("name") or plain_name(str(t.get("id") or "a table")), N.NAME_MAX), "why": why, "instead": ""})
    for t in (answer.get("tables") if isinstance(answer.get("tables"), list) else []):
        if not isinstance(t, dict):
            continue
        tid = str(t.get("id") or "").strip().lower()
        if tid in ids and (tid in taken_ids or tid in called):
            dropped.append(f"table {tid}: a table with this id exists already")
            refused(t, "A table of this name exists already.")
            continue
        said, tid = tid, IDS.usable(tid, of_sources, ids, str(t.get("name") or ""))
        if tid != said:
            dropped.append(f"table {said!r}: its id is {tid} (“{said}” {IDS.why_not(said, of_sources, ids)})")
        srcs = [s for s in (t.get("sources") or []) if s in sources] if isinstance(t.get("sources"), list) else []
        if not srcs or len(srcs) != len(t.get("sources") or []):
            dropped.append(f"table {tid}: it names a source that was not connected")
            refused(t, "It would need data that is not connected.")
            continue
        if len(srcs) > JOB_SOURCES:
            dropped.append(f"table {tid}: {len(srcs)} sources, and one table is built from at most {JOB_SOURCES}")
            refused(t, f"It would be built from {len(srcs)} sources, and one table can be built from at most {JOB_SOURCES}.")
            continue
        cols, seen = [], set()
        if isinstance(t.get("columns"), list) and len(t["columns"]) > MAX_COLUMNS:
            told.append({"asked": f"{_one_line(t.get('name') or tid, N.NAME_MAX)}, all {len(t['columns'])} columns",
                         "why": f"One table is proposed with at most {MAX_COLUMNS} columns; the last {len(t['columns']) - MAX_COLUMNS} are left out.",
                         "instead": ""})
        for c in (t.get("columns") or [])[:MAX_COLUMNS] if isinstance(t.get("columns"), list) else []:
            cid = str((c or {}).get("id") or "").strip().lower() if isinstance(c, dict) else ""
            if not re.match(r"^[a-z_][a-z0-9_]{0,62}$", cid) or cid in seen:
                dropped.append(f"table {tid}: column {cid or c!r} is not a usable column id")
                continue
            seen.add(cid)
            frm = c.get("from") if isinstance(c.get("from"), dict) else None
            if frm is not None:
                have = {x["name"] for x in (sources.get(frm.get("source")) or {}).get("facts", {}).get("columns") or []}
                if frm.get("source") not in srcs or frm.get("column") not in have:
                    dropped.append(f"table {tid}: column {cid} was said to come from {frm!r}, which the data does not have; "
                                   "it is shown as worked out")
                    frm = None
                else:
                    frm = {"source": frm["source"], "column": frm["column"]}
            cols.append({"id": cid, "name": _one_line(c.get("name") or plain_name(cid), N.NAME_MAX),
                         "meaning": _one_line(c.get("meaning"), N.LINE_MAX), "from": frm})
        if not cols:
            dropped.append(f"table {tid}: it has no usable column")
            refused(t, "None of the columns proposed for it could be used.")
            continue
        name = _one_line(t.get("name") or plain_name(tid), N.NAME_MAX)
        if name.lower() in names:
            name = _one_line(f"{name} ({tid})", N.NAME_MAX)
        names.add(name.lower())
        ids.add(tid)
        called[said] = tid
        tables.append({"id": tid, "name": name, "meaning": _one_line(t.get("meaning"), N.LINE_MAX),
                       "row": _one_line(t.get("row"), N.LINE_MAX), "sources": srcs, "columns": cols,
                       "how": _one_line(t.get("how"), 900), "kept": True})
    by_id = {t["id"]: t for t in tables}
    alerts = []
    for a in (answer.get("alerts") if isinstance(answer.get("alerts"), list) else []):
        if not isinstance(a, dict):
            continue
        if len(alerts) >= MAX_ALERTS:
            told.append({"asked": f"the alert “{_one_line(a.get('name') or a.get('id'), N.NAME_MAX)}”",
                         "why": f"At most {MAX_ALERTS} alerts are proposed at once; you can ask for it later.", "instead": ""})
            continue
        rule = {k: a[k] for k in B.RULE_KEYS if k in a and a[k] not in (None, "", [])}
        rule.setdefault("treatment", "record")
        rule["table"] = called.get(str(rule.get("table") or "").strip().lower(), rule.get("table"))
        try:
            shaped = B.check_shape(rule)
        except B.RuleError as ex:
            dropped.append(f"alert {a.get('id')!r}: {ex}")
            continue
        t = by_id.get(shaped["table"])
        if t is None:
            dropped.append(f"alert {shaped['id']}: it is about a table that is not proposed")
            continue
        have = {c["id"] for c in t["columns"]}
        used = _rule_columns(shaped)
        if not used <= have:
            dropped.append(f"alert {shaped['id']}: {t['id']} has no column {', '.join(sorted(used - have))}")
            continue
        if any(x["rule"]["id"] == shaped["id"] for x in alerts):
            continue
        alerts.append({"rule": shaped, "why": _one_line(a.get("why"), N.LINE_MAX), "on": True})
    questions = []
    for q in (answer.get("questions") if isinstance(answer.get("questions"), list) else []):
        said = _one_line(q.get("question"), 200) if isinstance(q, dict) else ""
        t = by_id.get(called.get(str(q.get("table") or "").strip().lower(), "")) if isinstance(q, dict) else None
        cols = [str(c) for c in q.get("columns") or []] if t is not None and isinstance(q.get("columns"), list) else []
        if not said.endswith("?") or t is None or not cols or not set(cols) <= {c["id"] for c in t["columns"]}:
            dropped.append(f"question {said!r}: it is not about a proposed table and columns it has")
            continue
        if len(questions) < MAX_QUESTIONS and said.lower() not in {x["question"].lower() for x in questions}:
            questions.append({"question": said, "table": t["id"], "columns": cols})
    return {"tables": tables, "alerts": alerts, "questions": questions, "not_as_asked": told}, dropped


def as_left(previous: dict, plan: dict, request: dict | None = None) -> dict:
    """The new plan with what the person decided about the previous one: a table they renamed keeps
    their name, one they said not to build stays so unless their request brings it back."""
    old = {t["id"]: t for t in (previous or {}).get("tables") or []}
    text = str((request or {}).get("text") or "").lower()
    for t in plan["tables"]:
        was = old.get(t["id"])
        if was is None:
            continue
        if was.get("renamed"):
            t["name"], t["renamed"] = was["name"], True
        if not was.get("kept", True) and was["name"].lower() not in text:
            t["kept"] = False
    return plan


def plan_changes(previous: dict, plan: dict) -> str:
    """What a new proposal changed, from the two proposals themselves ("" when there was none)."""
    old = {t["id"]: t for t in (previous or {}).get("tables") or []}
    new = {t["id"]: t for t in plan.get("tables") or []}
    if not old or not new:
        return ""

    def listed(names):
        return ", ".join(f"“{n}”" for n in names)
    parts = []
    if [i for i in new if i not in old]:
        parts.append("Added " + listed(new[i]["name"] for i in new if i not in old))
    if [i for i in old if i not in new]:
        parts.append("No longer proposed: " + listed(old[i]["name"] for i in old if i not in new))
    for i in new:
        if i not in old:
            continue
        a, b = {c["id"]: c["name"] for c in old[i]["columns"]}, {c["id"]: c["name"] for c in new[i]["columns"]}
        more, less = [b[c] for c in b if c not in a], [a[c] for c in a if c not in b]
        if more or less or set(old[i]["sources"]) != set(new[i]["sources"]):
            parts.append(f"Changed “{new[i]['name']}”" + (f": added {listed(more)}" if more else "")
                         + ((" and " if more else ": ") + f"left out {listed(less)}" if less else "")
                         + ("" if more or less else ": it is built from other sources now"))
    return (". ".join(parts) + ".") if parts else "The tables are the same as in the proposal before."



def _rule_columns(rule: dict) -> set:
    """Every column of its own table a business rule reads."""
    out = set(rule.get("per") or [])
    for k in ("column", "time", "date"):
        if rule.get(k):
            out.add(rule[k])
    for k in ("limit", "reference"):
        spec = rule.get(k)
        if isinstance(spec, dict) and spec.get("column") and not spec.get("table"):
            out.add(spec["column"])
    if rule.get("relative_to") and rule["relative_to"] != "clock":
        out.add(rule["relative_to"])
    for c in rule.get("when") or []:
        if isinstance(c, dict) and c.get("column"):
            out.add(c["column"])
    return {str(c) for c in out}


def check_names(answer: dict, contracts_dir) -> tuple[dict, list]:
    """(a names document that is valid for the workspace, what was dropped)."""
    doc = {k: answer.get(k) for k in ("sources", "tables") if isinstance(answer.get(k), dict)}
    for section in doc.values():                         # shape first: one line, the limits, known fields only
        for ident, entry in list(section.items()):
            if not isinstance(entry, dict):
                section.pop(ident)
                continue
            cols = entry.get("columns") if isinstance(entry.get("columns"), dict) else {}
            section[ident] = {**{k: _one_line(entry[k], N.NAME_MAX if k == "name" else N.LINE_MAX)
                                 for k in ("name", "meaning", "row") if isinstance(entry.get(k), str) and entry[k].strip()},
                              "columns": {str(c): {k: _one_line(v[k], N.NAME_MAX if k == "name" else N.LINE_MAX)
                                                   for k in ("name", "meaning") if isinstance(v.get(k), str) and v[k].strip()}
                                          for c, v in cols.items() if isinstance(v, dict)}}
    kept, dropped = N.pruned(doc, N.declared(contracts_dir))
    for section, what in (("sources", "source"), ("tables", "table")):
        seen: dict = {}
        for ident, entry in (kept.get(section) or {}).items():
            n = str(entry.get("name") or "").lower()
            if n and n in seen:
                entry["name"] = _one_line(f"{entry['name']} ({plain_name(ident)})", N.NAME_MAX)
                dropped.append(f"the {what} {ident}: its name was also the name of {seen[n]}")
            seen[str(entry.get("name") or "").lower()] = ident
    return kept, dropped


def copy_for_engineers(result: dict, where: Path) -> None:
    """Keep a session's answer beside the session record (the engineer view links it)."""
    try:
        shutil.copy(Path(result["dir"]) / "out" / "answer.json", where)
    except OSError:
        pass
