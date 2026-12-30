"""Containment of an agent session (generation and healing): enforced by the system, not asked for.

Enforced, for every tool call, by a PreToolUse hook (claude_agent_sdk ``hooks``; a deny decision
blocks the call whatever the permission mode) built from ``Containment.check``:
  * only the tools Read, Write, Edit, Glob, Grep and Bash exist in the session (``tools``); web,
    sub-agent, notebook and MCP tools are not offered at all; user/project settings are not loaded;
  * Read: only inside the staging folder or the read-only roots (generation: the data root);
  * Write / Edit: only inside the staging folder, never inside its read-only parts (``context/``);
  * Glob / Grep: only inside the staging folder (a listing or search of the data root could show
    a restricted file);
  * every path a file tool names, and every Bash command, is refused when it names a file matching
    the workspace's restricted_files patterns;
  * Bash: refused when it asks to run outside the sandbox (``dangerouslyDisableSandbox``) or names a
    container tool (docker, airflow).
Enforced by the operating system for Bash (claude_agent_sdk ``sandbox``, Claude Code's
sandbox-exec/bubblewrap wrapper): commands may write only inside the staging folder (the session's
working directory) and the temp folder; ``filesystem.denyRead`` makes the restricted files that
exist under the readable roots and the workspace's other folders (live pipelines, contracts,
proposals, learned values, warehouse, the evaluation home) unreadable; no network; unsandboxed
commands are not allowed.

Best-effort only (documented, not claimed): a Bash command can still READ anything on the machine
that is not in denyRead (the system repository, the venv, other users' readable files), because the
OS sandbox restricts reads by deny-list; the command text check (restricted names, docker) is a
string match a determined command could evade, which is why the OS sandbox carries the weight.
"""
from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from pathlib import Path

from ..workspace import is_restricted, restricted_tokens

TOOLS = ["Read", "Write", "Edit", "Glob", "Grep", "Bash"]
FORBIDDEN_COMMAND = re.compile(r"(^|[\s;&|(`$])(docker|docker-compose|airflow|kubectl|sudo)(\s|$)")
BY_NAME = re.compile(r"(^|[\s;&|(`$/])(pkill|killall)(\s|$)")       # they stop programs of this computer that are not the agent's


def _inside(path: Path, root: Path) -> bool:
    try:
        path.relative_to(root)
        return True
    except ValueError:
        return False


@dataclass
class Containment:
    staging: Path                                   # the session's working directory
    read_roots: tuple = ()                          # read-only folders besides staging
    restricted: tuple = ()                          # workspace restricted_files patterns
    readonly: tuple = ("context",)                  # staging sub-folders the agent may not write
    deny_read: tuple = ()                           # extra absolute paths Bash may not read
    log: list = field(default_factory=list)         # (tool, reason) of every refusal

    def __post_init__(self):
        self.staging = Path(self.staging).resolve()
        self.read_roots = tuple(Path(r).resolve() for r in self.read_roots)

    # ------------------------------------------------------------ pure decision
    def _resolve(self, raw) -> Path | None:
        if not isinstance(raw, str) or not raw:
            return None
        p = Path(os.path.expanduser(raw))
        if not p.is_absolute():
            p = self.staging / p
        try:
            return p.resolve()
        except OSError:
            return Path(os.path.normpath(p))

    def _restricted(self, p: Path) -> bool:
        return is_restricted(p, self.restricted) or any(is_restricted(part, self.restricted) for part in p.parts)

    def check(self, tool: str, inp: dict) -> str | None:
        """None if the call may run, else the reason it is refused."""
        inp = inp or {}
        if tool not in TOOLS:
            return f"tool {tool} is not available in this session"
        if tool == "Bash":
            cmd = str(inp.get("command") or "")
            if inp.get("dangerouslyDisableSandbox"):
                return "commands run inside the sandbox only"
            low = cmd.lower()
            hit = [t for t in restricted_tokens(self.restricted) if t.lower() in low]
            if hit:
                return "the command names a restricted file; restricted files are never read"
            if FORBIDDEN_COMMAND.search(cmd):
                return "container and scheduler tools (docker, airflow) are not available here"
            if BY_NAME.search(cmd):
                return ("programs are not stopped by their name here: it would reach programs that are not yours; "
                        "a command you left running is stopped when you are done")
            return None
        key = {"Read": "file_path", "Write": "file_path", "Edit": "file_path",
               "Glob": "path", "Grep": "path"}[tool]
        raw = inp.get(key)
        p = self._resolve(raw) if raw else self.staging
        if p is None:
            return f"{tool}: no path"
        if self._restricted(p):
            return "restricted files are never read, listed or written"
        for k in ("pattern", "glob"):
            v = inp.get(k)
            if tool in ("Glob", "Grep") and isinstance(v, str) and any(
                    t.lower() in v.lower() for t in restricted_tokens(self.restricted)):
                return "the pattern names a restricted file"
        in_staging = _inside(p, self.staging)
        if tool in ("Write", "Edit"):
            if not in_staging:
                return f"{tool} is allowed only inside the staging folder {self.staging}"
            rel = p.relative_to(self.staging)
            if rel.parts and rel.parts[0] in self.readonly:
                return f"{rel.parts[0]}/ is read-only"
            return None
        if tool in ("Glob", "Grep"):
            return None if in_staging else f"{tool} is allowed only inside the staging folder"
        if in_staging or any(_inside(p, r) for r in self.read_roots):
            return None
        return "Read is allowed only inside the staging folder and the data root"

    # ------------------------------------------------------------ SDK wiring
    async def hook(self, input_data, tool_use_id, context):
        reason = self.check(input_data.get("tool_name", ""), input_data.get("tool_input") or {})
        if reason is None:
            return {}
        self.log.append((input_data.get("tool_name"), reason))
        return {"hookSpecificOutput": {"hookEventName": "PreToolUse", "permissionDecision": "deny",
                                       "permissionDecisionReason": reason}}

    def deny_read_paths(self) -> list:
        """Absolute paths Bash may not read: restricted files under the readable roots (found by
        name, never opened) plus the configured extra paths."""
        out = [str(Path(p)) for p in self.deny_read if p]
        for root in self.read_roots + (self.staging,):
            for dirpath, dirnames, filenames in os.walk(root):
                for name in filenames + dirnames:
                    if is_restricted(name, self.restricted):
                        out.append(str(Path(dirpath, name)))
        return sorted(set(out))

    def sandbox(self) -> dict:
        return {"enabled": True, "autoAllowBashIfSandboxed": True, "allowUnsandboxedCommands": False,
                "filesystem": {"denyRead": self.deny_read_paths(), "allowWrite": [str(self.staging)]},
                "network": {"allowedDomains": []}}

    def permission_rules(self) -> dict:
        """Read deny rules for the same paths (Claude Code applies them to file tools and, per the
        SDK's SandboxSettings documentation, they are how filesystem read limits are expressed)."""
        deny = []
        for p in self.deny_read_paths():
            deny.append(f"Read(/{p})")
            deny.append(f"Read(/{p}/**)")
        return {"permissions": {"deny": deny, "defaultMode": "dontAsk"}}

    def options(self, system_prompt: str, max_turns: int, env: dict | None = None):
        """ClaudeAgentOptions for a contained session in the staging folder."""
        import json as _json
        from claude_agent_sdk import ClaudeAgentOptions, HookMatcher
        return ClaudeAgentOptions(
            system_prompt=system_prompt, cwd=str(self.staging), tools=list(TOOLS),
            allowed_tools=list(TOOLS), permission_mode="dontAsk", setting_sources=[],
            settings=_json.dumps(self.permission_rules()),
            hooks={"PreToolUse": [HookMatcher(matcher=None, hooks=[self.hook], on_failure="block")]},
            sandbox=self.sandbox(), max_turns=max_turns,
            env={"PYTHONDONTWRITEBYTECODE": "1", **(env or {})})


def workspace_deny_read(ws, keep: Path | None = None) -> list:
    """The workspace folders an agent never needs to read (its own staging folder excepted)."""
    out = [ws.pipelines, ws.contracts, ws.proposals, ws.learned, ws.warehouse_dir, ws.history.parent,
           ws.root / "secrets.env", ws.incidents_db, ws.alerts_db, ws.proposals_work, ws.airflow_dir]
    if ws.evaluation_dir:
        out.append(ws.evaluation_dir)
    keep = Path(keep).resolve() if keep else None
    return [str(Path(p).resolve()) for p in out if keep is None or not _inside(keep, Path(p).resolve())]
