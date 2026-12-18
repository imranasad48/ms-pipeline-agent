"""A stand-in for the dashboard agent's process (tests only): the same line protocol as
pipeline_agent/dashboards/__main__.py. What it hands back is scripted in
<workspace>/dashboards/agent/standin.json: {"tools": [[name, args]], "answers": [definition, ...]}: the
n-th message gets the n-th definition; the tools it names are really run (dashboards/tools.py)."""
import json
import os
import sys
from pathlib import Path

ws_root = Path(sys.argv[sys.argv.index("--workspace") + 1])
from pipeline_agent.dashboards import agent as AG                           # noqa: E402
from pipeline_agent.dashboards import tools as TL                           # noqa: E402

with open(AG.work_dir(ws_root) / "standin_pids.txt", "a") as f:
    f.write(f"{os.getpid()} {int(bool(os.environ.get('ANTHROPIC_API_KEY')))}\n")
print(json.dumps({"ready": True}), flush=True)
ctx = AG.context(ws_root)
n = 0
for line in sys.stdin:
    q = json.loads(line)["q"]
    script = json.loads((AG.work_dir(ws_root) / "standin.json").read_text())
    with open(AG.work_dir(ws_root) / "standin_asked.jsonl", "a") as f:
        f.write(json.dumps(q) + "\n")
    used = []
    for name, args in script.get("tools") or []:
        TL.run(ctx, name, args)
        used.append(name)
    answers = script.get("answers") or []
    d = answers[min(n, len(answers) - 1)] if answers else None
    n += 1
    print(json.dumps({"definition": d, "tools_used": used, "turns": 1, "tried": ctx.tried,
                      "error": "" if d else "it handed back no dashboard"}), flush=True)
