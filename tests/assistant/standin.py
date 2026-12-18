"""A stand-in for the assistant's agent session (tests only): the same line protocol as
pipeline_agent/assistant/__main__.py. What it answers is scripted in <workspace>/assistant/standin.json:
{question: {"tools": [[name, args]], "reply": {text, sources, actions}}}; the tools it names are
really run (tools.run), so the results the rules check against are real."""
import json
import os
import sys
from pathlib import Path

ws_root = Path(sys.argv[sys.argv.index("--workspace") + 1])
from pipeline_agent import workspace as W                                  # noqa: E402
from pipeline_agent.assistant import tools as TL                           # noqa: E402
from pipeline_agent.dashboard.data import Paths                            # noqa: E402
from pipeline_agent.dashboard.ui import model as M                         # noqa: E402

with open(ws_root / "assistant" / "standin_pids.txt", "a") as f:
    f.write(f"{os.getpid()} {int(bool(os.environ.get('ANTHROPIC_API_KEY')))}\n")
print(json.dumps({"ready": True}), flush=True)
paths = Paths.from_workspace(W.load(ws_root))
for line in sys.stdin:
    q = json.loads(line)["q"]
    script = json.loads((ws_root / "assistant" / "standin.json").read_text()).get(q) or {}
    results = []
    for name, args in script.get("tools") or []:
        results.append({"tool": name, "args": args, "result": json.dumps(TL.run(M.world(paths), name, args), default=str)})
    r = script.get("reply") or {}
    print(json.dumps({"text": r.get("text", ""), "sources": r.get("sources", []), "actions": r.get("actions", []),
                      "tool_results": results, "tools_used": [n for n, _ in script.get("tools") or []], "turns": 1,
                      "error": "" if r else "it gave no answer"}), flush=True)
