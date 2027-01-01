"""A second look at a proposed change, before a person sees it (brief AC2, stage 3).

Another run of the agent reads the change, how its test went and what it does to the tables in numbers, and writes a note
for the owner: what the change costs them, and whether it sees a reason against it. It is read-only. It is not given the
diagnosis or anything else the first run wrote, its comments and log lines in the change included, so it cannot repeat
that reasoning. It decides nothing: the note stands on the page beside the change, whatever it says. When it cannot be
had, the page says that there is none."""
from __future__ import annotations

import datetime as dt
import difflib
import json
import re
import shutil
from pathlib import Path

import anyio
import yaml

from ..agent_end import at_home, until_answered
from .verdict import READY

NOTE, FOLDER = "second_look.json", "second_look"
MAX_TURNS, RAW_MOST = 30, 200_000_000            # bytes of delivered files that are copied beside it; above, they are named only

SYSTEM = """You give the owner of some data a second opinion on ONE proposed change to their data pipeline, before they decide.
Another agent worked the change out. You did not, and you are not shown its reasoning. You change nothing and you
decide nothing: the owner reads your note beside the change and decides.

Everything you may use lies under ./case/ :
- finding.json: what the system saw in the data, and why it was raised
- owner.json: what the owner said about this finding, if anything, what their tables are for, and the alerts and charts
  that read the tables
- change.diff: the change itself (remarks of its author are taken out)
- test.json: how the change was tried: every table that reads the source was loaded from all the files with it
- consequences.json: what it does to the tables, counted by the system: rows gone, come, changed or set aside, and
  totals before and after
- files/: the delivered files the finding is about, when they are not too large
You can read these and compute on them (python, grep). Look at the rows the change takes out or alters yourself.

"The test passed" means that it loads and does what it declares. It does not mean that it is right for the business. That
is your subject. Ask yourself:
1. What does the owner lose, or what becomes different, in rows and in amounts? Use the numbers of consequences.json or numbers
   you counted yourself. Never a number from nowhere.
2. Could the rows it takes out or alters be TRUE: something that happened, only written or delivered badly? Say what in
   the rows speaks for it or against it. Rows that are real and counted nowhere afterwards are the worst cost there is.
3. Is there a way that keeps them (keep the rows and say what is wrong with them, ask the supplier for the file again)?
4. Does the change do what the owner said, all of it and nothing else?
5. It stays for every later file. What happens when more such rows come?

Write note.json in your working directory, and nothing else:
  {"costs": "<one to three sentences: what the change costs, with its numbers>",
   "against": ["<one sentence each: a reason against it, the weightiest first>"]}
"against" is [] when you see none; then do not invent one. Plain words for somebody who knows their business and not
databases: no file names of the system, no column ids where a word does, no technical terms. Do not recommend to approve or
to reject. Your last line: DONE
"""


# ------------------------------------------------------------------ the change without its author's words
def _contract(text: str) -> str:
    try:
        doc = yaml.safe_load(text) or {}
    except yaml.YAMLError:
        return text
    if isinstance(doc, dict):
        doc = {k: v for k, v in doc.items() if k not in ("change_log", "version")}
        doc["quarantine"] = [{k: v for k, v in r.items() if k not in ("id", "description")} if isinstance(r, dict) else r for r in doc.get("quarantine") or []]
        if not doc["quarantine"]:
            doc.pop("quarantine")
    return yaml.safe_dump(doc, sort_keys=False, allow_unicode=True, width=10 ** 6)


def without_remarks(rel: str, text: str) -> str:
    """A file of the change without what its author wrote about it."""
    if rel.endswith((".yaml", ".yml")):
        return _contract(text)
    if rel.endswith(".sql"):
        text = re.sub(r"/\*.*?\*/", "", text, flags=re.S)
        return "\n".join(ln for ln in (re.sub(r"--(?=([^']*'[^']*')*[^']*$).*$", "", x).rstrip() for x in text.splitlines()) if ln.strip()) + "\n"
    if rel.endswith(".py"):
        return "\n".join(ln for ln in text.splitlines() if not ln.strip().startswith("#")) + "\n"
    return text


def change(case) -> str:
    """The difference of the change, without the remarks of its author."""
    out = []
    read = lambda p: p.read_text(errors="replace") if p.is_file() else ""                  # noqa: E731
    new = [p.relative_to(case.staging).as_posix() for d in ("pipelines", "contracts") for p in (case.staging / d).rglob("*") if p.is_file()]
    for rel in sorted({*case.live_files, *(r for r in new if "__pycache__" not in r)}):
        a, b = (without_remarks(rel, read(root / rel)) if read(root / rel) else "" for root in (case.originals, case.staging))
        if (case.originals / rel).is_file() or rel in case.live_files or (rel.startswith("pipelines/") and not (case.originals / rel).is_file()):
            out += difflib.unified_diff(a.splitlines(keepends=True), b.splitlines(keepends=True), f"as it is/{rel}", f"changed/{rel}")
    return "".join(out)


# ------------------------------------------------------------------ what it is given
def _about(settings, case) -> dict:
    """What the owner said and what the tables are for."""
    from . import triage as T
    from .judge import answered
    said = list(dict.fromkeys(w for t in case.targets or [case.incident] if (w := answered(t))))
    tables = []
    for pid in [case.pipeline_id, *case.others]:
        try:
            raw = yaml.safe_load((case.originals / "contracts" / f"{pid}.yaml").read_text()) or {}
            tables.append({"table": T.destination(case.originals / "contracts" / f"{pid}.yaml")[0], "what it is for": raw.get("brief") or ""})
        except (OSError, KeyError, TypeError, yaml.YAMLError):
            continue
    names = {t["table"] for t in tables}
    root, alerts, charts = getattr(settings, "workspace_root", None), [], []
    if root:
        from .consequences import _charts, _rules
        alerts = [{k: r.get(k) for k in ("name", "table", "column", "op", "value", "where") if r.get(k) is not None} for r in _rules(root) if r.get("table") in names]
        charts = [{"dashboard": d.get("title"), "chart": c.get("title"), "says": c.get("sentence"), "table": c.get("table")}
                  for d, c in _charts(root) if c.get("table") in names]
    return {"what the owner said about this finding": said or "nothing yet", "tables": tables, "alerts": alerts, "charts": charts}


def _finding(case) -> list:
    from .. import plain as P
    out = []
    for t in case.targets or [case.incident]:
        try:
            obs = json.loads(t.get("observed_json") or "{}")
        except ValueError:
            obs = {}
        obs.pop("instruction", None)
        out.append({"what was seen": P.seen(t), "check": t["check_id"], "source": t["source_id"], "period": t["period"],
                    "files": json.loads(t.get("affected_files_json") or "[]"), "as recorded": json.loads(json.dumps(obs, default=str)[:20_000])
                    if len(json.dumps(obs, default=str)) <= 20_000 else "(too long to show)"})
    return out


def lay_out(settings, case, validation: dict, doc: dict, others: dict | None = None) -> Path:
    """The folder the second look works in."""
    root = case.root / FOLDER
    shutil.rmtree(root, ignore_errors=True)
    (root / "case").mkdir(parents=True)
    put = lambda name, what: (root / "case" / name).write_text(what if isinstance(what, str) else json.dumps(what, indent=1, default=str))    # noqa: E731
    put("finding.json", _finding(case))
    put("owner.json", _about(settings, case))
    put("change.diff", change(case))
    bad = [*(validation.get("unresolved_targets") or []), *(validation.get("regressions") or []), *(validation.get("unmasked_failures") or [])]
    put("test.json", {"outcome": "tested: every table loads all the files with it, and what failed passes" if validation.get("outcome") == READY else
                      "tried: every table loads all the files with it, but there is an objection", "objections": bad,
                      "had to come right": validation.get("target_keys") or [],
                      "the other tables of the source": {o: c.get("text") for o, c in (others or {}).items()}})
    bare = [{**{k: v for k, v in a.items() if k != "text"}, "rule": {k: v for k, v in a["rule"].items() if k not in ("id", "description")}}
            for a in doc.get("aside") or []]                                                # what its author calls the rule is reasoning
    put("consequences.json", {**{k: doc.get(k) for k in ("tables", "counted", "later")}, "aside": bare} if doc else {"unknown": "it could not be counted"})
    files = [case.scoped_root / f.split("#", 1)[0] for f in case.affected_files]
    files = [f for f in files if f.is_file()]
    if files and sum(f.stat().st_size for f in files) <= RAW_MOST:
        (root / "case" / "files").mkdir()
        for f in files:
            shutil.copy2(f, root / "case" / "files" / f.name)
    return root


async def _ask(settings, case, root: Path) -> None:
    from claude_agent_sdk import query

    from ..generation.containment import Containment
    from .agent import containment
    deny = [*containment(settings, case).deny_read, str(case.staging.resolve()), str(case.originals.resolve()),
            *(str((case.root / n).resolve()) for n in ("proposal.md", "agent_transcript.txt", "diff.patch", "validation.json"))]
    box = Containment(staging=root, read_roots=(), restricted=settings.restricted_files, readonly=("case",), deny_read=tuple(deny))
    async for msg in until_answered(query(prompt="Read what lies under ./case/ and write note.json.", options=box.options(SYSTEM, max_turns=MAX_TURNS)),
                                    at_home(root, "note.json")):
        for block in getattr(msg, "content", []) or []:
            if getattr(block, "name", None):
                from .. import timeline as TL
                TL.mark("second look: tool call", tool=block.name)
                print(f"  [second look] {block.name}")


def note(root: Path) -> dict:
    """The note as written: {"costs", "against"}; ValueError when it is none."""
    got = json.loads((root / "note.json").read_text())
    if not isinstance(got, dict) or not str(got.get("costs") or "").strip():
        raise ValueError("it does not say what the change costs")
    against = got.get("against") or []
    clean = lambda x: " ".join(str(x).split())                                             # noqa: E731
    return {"costs": clean(got["costs"])[:1500], "against": [clean(x)[:600] for x in (against if isinstance(against, list) else [against]) if clean(x)][:6]}


def look(settings, case, validation: dict, doc: dict, others: dict | None = None, ask=None) -> dict:
    """The second look, kept beside the change: {"ok", "costs", "against"} or {"ok": False, "why"}. ``ask(root)``:
    the run (tests pass a made-up one). Nothing it does can change the verdict or stop the proposal."""
    began = dt.datetime.now().isoformat(timespec="seconds")
    try:
        root = lay_out(settings, case, validation, doc, others)
        ask(root) if ask else anyio.run(_ask, settings, case, root)
        rec = {"ok": True, **note(root), "at": began}
    except FileNotFoundError:
        rec = {"ok": False, "why": "it ended without a note", "at": began}
    except Exception as ex:                                    # noqa: BLE001  (an opinion, not a gate)
        rec = {"ok": False, "why": f"{type(ex).__name__}: {str(ex)[:300]}", "at": began}
    (case.root / NOTE).write_text(json.dumps(rec, indent=1, ensure_ascii=False))
    shutil.rmtree(case.root / FOLDER / "case" / "files", ignore_errors=True)               # the delivery is kept once
    return rec


def read(folder) -> dict:
    try:
        got = json.loads((Path(folder) / NOTE).read_text())
        return got if isinstance(got, dict) else {}
    except (OSError, ValueError):
        return {}


def words(rec: dict) -> list:
    """The note as the owner reads it."""
    if not rec:
        return ["There is no second look at this change: it was made before the system had one, or without an agent."]
    if not rec.get("ok"):
        return [f"There is no second look at this change: it was asked for and did not come ({rec.get('why') or 'no reason is known'}). "
                "The figures above are the system's own count."]
    return [rec["costs"], *(f"Against it: {x}" for x in rec.get("against") or [])] + ([] if rec.get("against") else ["It sees no reason against the change."])
