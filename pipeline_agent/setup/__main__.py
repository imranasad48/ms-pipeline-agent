"""python -m pipeline_agent.setup agent --dir DIR     run the setup agent for a prepared session
(agent.py; what a setup session starts as its subprocess, replaced by a stand-in in tests)."""
from __future__ import annotations

import argparse
import sys


def main(argv=None) -> int:
    from .agent import cmd_agent
    ap = argparse.ArgumentParser(prog="python -m pipeline_agent.setup")
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("agent")
    p.add_argument("--dir", required=True)
    p.add_argument("--max-turns", type=int, default=60)
    p.set_defaults(fn=cmd_agent)
    p = sub.add_parser("landing")
    p.add_argument("--from", dest="source", required=True)
    p.add_argument("--job-dir", required=True)
    from .landing import cmd_landing
    p.set_defaults(fn=cmd_landing)
    a = ap.parse_args(argv)
    return a.fn(a)


if __name__ == "__main__":
    sys.exit(main())
