"""A stand-in for the setup agent (no LLM, no network): reads the task from context/ in the staging
folder and writes out/answer.json as an agent would, from what context/facts.json holds.

    python fake_setup_agent.py [--script FILE] [--break KIND] --dir STAGING
--script FILE   JSON: {"names": {source key: name}, "plan": {...the plan answer...}, "words": {...the
                names answer...}, "more": {source key: {further fields of its understanding}},
                "corrected": {the same, in the answer to a correction}}
--break none    the session ends without an answer
--break wild    the answer claims things the data does not have (the rules must drop them)
--break number  the reply states a figure that was never measured

A correction is understood in a few fixed phrasings, so that a test can type what a person would:
    "call it X" / "it is called X"       the source's name
    "one row is X"                        what a row is
    "identified by A and B"               the identifying columns
    "not linked to X" / "no link"         a link is dropped
"""
import argparse
import json
import re
import sys
from pathlib import Path


def words(ident: str) -> str:
    s = re.sub(r"[_\s]+", " ", str(ident)).strip()
    return s[:1].upper() + s[1:]


def understand(task, facts, current, script):
    out = {}
    for key, f in facts.items():
        cur = current.get(key)
        if cur:
            out[key] = json.loads(json.dumps(cur))
            continue
        name = (script.get("names") or {}).get(key) or words(f["id"])
        out[key] = {"name": name, "meaning": f"{name}, as delivered in {f['format']}.",
                    "row": f"One row is one entry of {name.lower()}.",
                    "key": f["keys"][0] if f["keys"] else [], "links": f["links"],
                    "columns": {c["name"]: {"name": words(c["name"]), "meaning": f"The {words(c['name']).lower()} of the entry."}
                                for c in f["columns"]},
                    **(script.get("more") or {}).get(key, {})}
    reply = "I read every source. Check what I understood."
    c = task.get("correction")
    if c:
        text = c["text"]
        rejected = False
        targets = [c["source"]] if c.get("source") else list(out)
        for key in targets:
            u = out[key]
            m = re.search(r"(?:call it|it is called)\s+([^.,;]+)", text, re.I)
            if m:
                u["name"] = m.group(1).strip()
            m = re.search(r"(one row is [^.;]+)", text, re.I)
            if m:
                u["row"] = m.group(1).strip().capitalize() + "."
            m = re.search(r"identified by\s+([^.;]+)", text, re.I)
            if m:
                u["key"] = [x.strip() for x in re.split(r"\s+and\s+|,", m.group(1)) if x.strip()]
            if re.search(r"does not identify", text, re.I):
                u["key"], rejected = [], True
            if re.search(r"no link|not linked", text, re.I):
                u["links"] = []
        for key, more in (script.get("corrected") or {}).items():
            out[key].update(more)
        reply = "I changed it as you said."
        if script.get("declines"):                        # an agent that changes nothing and says why
            return {"reply": script["declines"], "sources": json.loads(json.dumps(current)), "identifier": script.get("identifier", "")}
        if rejected or script.get("identifier"):
            return {"reply": reply, "sources": out, "identifier": "rejected" if rejected else script["identifier"]}
    return {"reply": reply, "sources": out}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--script")
    ap.add_argument("--break", dest="brk")
    ap.add_argument("--dir", required=True)
    a = ap.parse_args()
    d = Path(a.dir)
    ctx = d / "context"
    task = json.loads((ctx / "task.json").read_text())
    script = json.loads(Path(a.script).read_text()) if a.script else {}
    print(f"fake setup agent: {task['task']}")
    if a.brk == "none":
        print("FINAL STATUS: FAILED nothing to say")
        return 0

    def read(name):
        p = ctx / name
        return json.loads(p.read_text()) if p.is_file() else {}
    if task["task"] == "understand":
        ans = understand(task, read("facts.json"), read("current.json"), script)
        if a.brk == "wild":
            first = next(iter(ans["sources"]))
            ans["sources"][first]["key"] = ["no_such_column"]
            ans["sources"][first]["links"] = [{"column": "nothing", "to": first, "to_column": "nothing"}]
            ans["sources"][first]["columns"]["invented"] = {"name": "Invented", "meaning": "Not in the data."}
            ans["sources"]["made/up_*.csv"] = {"name": "Made up", "row": "One row is nothing."}
        if a.brk == "number":
            ans["reply"] = "I read 987654 rows of revenue."
    elif task["task"] == "plan":
        ans = script.get("plan") or {"reply": "nothing", "tables": [], "alerts": []}
        prev, asked = read("previous.json"), task.get("request") or {}
        (d / "out" / "seen.json").write_text(json.dumps({"previous": prev, "request": asked}))
        if asked:                                         # what the person asked of this proposal ("again": tables by source or word)
            more = [t for t in script.get("more") or [] if asked.get("source") in t["sources"]
                    or t["name"].lower() in (asked.get("text") or "").lower()]
            keep = prev.get("tables") or ans["tables"]
            ans = {**ans, "reply": script.get("again") or "", "tables": keep + more, "alerts": prev.get("alerts") or ans["alerts"]}
        if a.brk == "wild":
            ans = json.loads(json.dumps(ans))
            ans["tables"].append({"id": "ghost", "name": "Ghost", "sources": ["made/up_*.csv"],
                                  "columns": [{"id": "x", "name": "X"}]})
            ans["tables"][0]["columns"].append({"id": "phantom", "name": "Phantom", "meaning": "Not there.",
                                                "from": {"source": ans["tables"][0]["sources"][0], "column": "no_such"}})
            ans["alerts"].append({"id": "bad_alert", "name": "Bad", "kind": "limit", "table": ans["tables"][0]["id"],
                                  "column": "not_a_column", "direction": "above", "limit": {"value": 1},
                                  "message": "x", "per": ["not_a_column"]})
    else:
        ans = script.get("words") or {"reply": "", "sources": {}, "tables": {}}
    (d / "out" / "answer.json").write_text(json.dumps(ans, indent=1))
    print("FINAL STATUS: SUCCESS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
