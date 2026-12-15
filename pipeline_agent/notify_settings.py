"""How a person is told, changed by that person: whether emails are sent at all (workspace.yaml,
alerts.enabled) and when the daily digest goes out (alerts.digest_time, "HH:MM" local or "off").

A change is validated, written into workspace.yaml (that one line only: the rest of the file, its
comments and its order stay as they are, and the file itself stays the same file, which a
running Airflow has mounted; the result is read back and must differ from what was
there in that one setting and nothing else), and logged with who made it, through which channel
and when (state/settings.log.jsonl). The running service applies it at once (service.py).
"""
from __future__ import annotations

import datetime as dt
import json
import re
from pathlib import Path

import yaml

FILE = "workspace.yaml"
LOG = "settings.log.jsonl"
KEYS = ("enabled", "digest_time")


class SettingError(ValueError):
    pass


def log_file(root) -> Path:
    return Path(root) / "state" / LOG


def history(root) -> list:
    """Every change, newest first."""
    out = []
    try:
        for ln in log_file(root).read_text().splitlines():
            if ln.strip():
                out.append(json.loads(ln))
    except (OSError, ValueError):
        pass
    return out[::-1]


def digest_value(text) -> str:
    """"HH:MM" (24 hours) or "off", as it is written into the file."""
    raw = str(text or "").strip().lower()
    if raw in ("off", "none", "no", "false"):
        return "off"
    m = re.fullmatch(r"(\d{1,2}):(\d{2})", raw)
    if not m or int(m.group(1)) > 23 or int(m.group(2)) > 59:
        raise SettingError(f"“{text}” is not a time of day. Write it as hours and minutes, like 08:00, or “off”.")
    return f"{int(m.group(1)):02d}:{m.group(2)}"


def _rewrite(text: str, key: str, written: str) -> str:
    """workspace.yaml with ``alerts.<key>`` set, every other line as it was."""
    lines = text.splitlines(keepends=True)
    if lines and not lines[-1].endswith("\n"):
        lines[-1] += "\n"
    start = next((i for i, ln in enumerate(lines) if re.match(r"alerts:\s*(#.*)?$", ln)), None)
    if start is None:
        return "".join(lines) + f"alerts:\n  {key}: {written}\n"
    end = start + 1
    while end < len(lines) and (not lines[end].strip() or lines[end][:1] in " \t#"):
        end += 1
    block = [ln for ln in lines[start + 1:end] if ln.strip() and not ln.lstrip().startswith("#")]
    indent = re.match(r"[ \t]*", block[0]).group(0) if block else "  "
    for i in range(start + 1, end):
        if re.match(rf"{re.escape(indent)}{re.escape(key)}:(\s|$)", lines[i]):
            note = re.search(r"\s+#.*$", lines[i].rstrip("\n"))
            lines[i] = f"{indent}{key}: {written}{note.group(0) if note else ''}\n"
            break
    else:
        lines.insert(start + 1, f"{indent}{key}: {written}\n")
    return "".join(lines)


def change(root, key: str, value, decided: dict) -> dict:
    """Set one of KEYS. Returns {"key", "value", "before", "said"}; ``said`` is the change in plain
    words, as it is logged."""
    if key not in KEYS:
        raise SettingError(f"{key} is not a setting that can be changed here")
    f = Path(root) / FILE
    text = f.read_text()
    old = yaml.safe_load(text) or {}
    if not isinstance(old.get("alerts") or {}, dict):
        raise SettingError("the alerts section of workspace.yaml is not a list of settings")
    if key == "enabled":
        if not isinstance(value, bool):
            raise SettingError("emails are either on or off")
        new, written = value, "true" if value else "false"
        said = "Emails are switched on." if value else "Emails are switched off: nothing is sent."
    else:
        new = digest_value(value)
        written = f'"{new}"'
        said = "The daily summary is switched off." if new == "off" else f"The daily summary is sent at {new}."
    before = (old.get("alerts") or {}).get(key)
    out = _rewrite(text, key, written)
    got = yaml.safe_load(out) or {}
    want = json.loads(json.dumps(old, default=str))
    want.setdefault("alerts", {})
    want["alerts"] = {**(want["alerts"] or {}), key: new}
    if json.loads(json.dumps(got, default=str)) != want:
        raise SettingError("workspace.yaml could not be changed safely; nothing was written")
    from . import workspace as W
    W.write_settings(root, out)             # in place: a running Airflow mounts this very file
    log = log_file(root)
    log.parent.mkdir(parents=True, exist_ok=True)
    with open(log, "a") as h:
        h.write(json.dumps({"at": decided.get("decided_at") or dt.datetime.now().isoformat(timespec="seconds"),
                            "by": decided.get("decided_by", "unknown"), "via": decided.get("decided_via", "unknown"),
                            "setting": f"alerts.{key}", "before": before, "after": new, "change": said},
                           ensure_ascii=False, default=str) + "\n")
    return {"key": key, "value": new, "before": before, "said": said}
