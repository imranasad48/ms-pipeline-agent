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


# ------------------------------------------------------------------ how email is sent (`pa alerts set`, brief X2)
MAIL_KEYS = ("backend", "host", "port", "user", "from", "from_name", "to")
_EMAIL = re.compile(r"[^@\s,<>]+@[^@\s,<>]+\.[^@\s,<>]+")


def _rewrite_smtp(text: str, key: str, written: str) -> str:
    """workspace.yaml with ``alerts.smtp.<key>`` set, every other line as it was."""
    lines = text.splitlines(keepends=True)
    if lines and not lines[-1].endswith("\n"):
        lines[-1] += "\n"
    a = next((i for i, ln in enumerate(lines) if re.match(r"alerts:\s*(#.*)?$", ln)), None)
    if a is None:
        return "".join(lines) + f"alerts:\n  smtp:\n    {key}: {written}\n"
    end = a + 1
    while end < len(lines) and (not lines[end].strip() or lines[end][:1] in " \t#"):
        end += 1
    s = next((i for i in range(a + 1, end) if re.match(r"([ \t]+)smtp:\s*(#.*)?$", lines[i])), None)
    if s is None:
        lines.insert(a + 1, f"  smtp:\n    {key}: {written}\n")
        return "".join(lines)
    outer = re.match(r"[ \t]*", lines[s]).group(0)
    e2 = s + 1
    while e2 < end and (not lines[e2].strip() or (re.match(r"[ \t]*", lines[e2]).group(0) > outer
                                                    and len(re.match(r"[ \t]*", lines[e2]).group(0)) > len(outer))):
        e2 += 1
    body = [ln for ln in lines[s + 1:e2] if ln.strip() and not ln.lstrip().startswith("#")]
    indent = re.match(r"[ \t]*", body[0]).group(0) if body else outer + "  "
    for i in range(s + 1, e2):
        if re.match(rf"{re.escape(indent)}{re.escape(key)}:(\s|$)", lines[i]):
            note = re.search(r"\s+#.*$", lines[i].rstrip("\n"))
            lines[i] = f"{indent}{key}: {written}{note.group(0) if note else ''}\n"
            break
    else:
        lines.insert(e2, f"{indent}{key}: {written}\n")
    return "".join(lines)


def change_mail(root, key: str, value, decided: dict) -> dict:
    """Set how email is sent: alerts.backend, or alerts.smtp.<host|port|user|from|from_name|to>.
    Validated, written in place (the one line only), read back, logged. The password is never here:
    `pa secrets set smtp-password` keeps it in the Keychain."""
    if key not in MAIL_KEYS:
        raise SettingError(f"{key} is not a mail setting (one of {', '.join(MAIL_KEYS)})")
    v = "" if value is None else str(value).strip()
    if "\n" in v or "\r" in v:
        raise SettingError("a setting is one line")
    if key == "backend":
        if v not in ("smtp", "file"):
            raise SettingError("the backend is smtp (send) or file (write to state/outbox)")
        new = v
    elif key == "port":
        if not v.isdigit() or not 0 < int(v) < 65536:
            raise SettingError(f"“{v}” is not a port number")
        new = int(v)
    elif key in ("user", "from"):
        if key == "from" and v == "":
            new = None
        elif not _EMAIL.fullmatch(v):
            raise SettingError(f"“{v}” is not an email address")
        else:
            new = v
    elif key == "to":
        parts = [p.strip() for p in v.split(",") if p.strip()]
        if not parts or not all(_EMAIL.fullmatch(p) for p in parts):
            raise SettingError(f"“{v}” is not an email address (several: separated by commas)")
        new = ", ".join(parts)
    elif key == "from_name":
        if len(v) > 80 or any(c in v for c in '<>"'):
            raise SettingError("a From name is at most 80 characters, without < > or quotes")
        new = v or None
    else:                                                   # host
        if not re.fullmatch(r"[A-Za-z0-9.\-]+", v):
            raise SettingError(f"“{v}” is not a server name")
        new = v
    written = "null" if new is None else (str(new) if isinstance(new, int) else json.dumps(new, ensure_ascii=False))
    f = Path(root) / FILE
    text = f.read_text()
    old = yaml.safe_load(text) or {}
    if not isinstance(old.get("alerts") or {}, dict):
        raise SettingError("the alerts section of workspace.yaml is not a list of settings")
    want = json.loads(json.dumps(old, default=str))
    want.setdefault("alerts", {})
    want["alerts"] = dict(want["alerts"] or {})
    if key == "backend":
        before = want["alerts"].get("backend")
        out = _rewrite(text, "backend", written)
        want["alerts"]["backend"] = new
    else:
        before = (want["alerts"].get("smtp") or {}).get(key)
        out = _rewrite_smtp(text, key, written)
        want["alerts"]["smtp"] = {**(want["alerts"].get("smtp") or {}), key: new}
    got = yaml.safe_load(out) or {}
    if json.loads(json.dumps(got, default=str)) != want:
        raise SettingError("workspace.yaml could not be changed safely; nothing was written")
    from . import workspace as W
    W.write_settings(root, out)
    label = {"backend": "How email is sent", "host": "The mail server", "port": "The mail server's port",
             "user": "The sending account", "from": "The From address", "from_name": "The From name",
             "to": "Who receives the emails"}[key]
    said = f"{label}: {new if new is not None else 'the default'}."
    log = log_file(root)
    log.parent.mkdir(parents=True, exist_ok=True)
    with open(log, "a") as h:
        h.write(json.dumps({"at": decided.get("decided_at") or dt.datetime.now().isoformat(timespec="seconds"),
                            "by": decided.get("decided_by", "unknown"), "via": decided.get("decided_via", "unknown"),
                            "setting": f"alerts.{key}" if key == "backend" else f"alerts.smtp.{key}",
                            "before": before, "after": new, "change": said}, ensure_ascii=False, default=str) + "\n")
    return {"key": key, "value": new, "before": before, "said": said}


# ------------------------------------------------------------------ the owner's name (Settings > People, brief X3, 1.5)
def change_owner(root, name: str, decided: dict) -> dict:
    """Set workspace.yaml ``user``: the name decisions are recorded under. Validated, written in
    place (that one line), read back, logged."""
    v = " ".join(str(name or "").split())
    if not v or len(v) > 80 or any(c in v for c in '<>"\\') or any(ord(c) < 32 for c in v):
        raise SettingError("a name is 1 to 80 characters, without < > \\ or quotes")
    f = Path(root) / FILE
    text = f.read_text()
    old = yaml.safe_load(text) or {}
    before = old.get("user")
    written = json.dumps(v, ensure_ascii=False)
    lines = text.splitlines(keepends=True)
    if lines and not lines[-1].endswith("\n"):
        lines[-1] += "\n"
    i = next((k for k, ln in enumerate(lines) if re.match(r"user:(\s|$)", ln)), None)
    if i is None:
        lines.append(f"user: {written}\n")
    else:
        note = re.search(r"\s+#.*$", lines[i].rstrip("\n"))
        lines[i] = f"user: {written}{note.group(0) if note else ''}\n"
    out = "".join(lines)
    want = json.loads(json.dumps(old, default=str))
    want["user"] = v
    if json.loads(json.dumps(yaml.safe_load(out) or {}, default=str)) != want:
        raise SettingError("workspace.yaml could not be changed safely; nothing was written")
    from . import workspace as W
    W.write_settings(root, out)
    said = f"The owner is now called {v}."
    log = log_file(root)
    log.parent.mkdir(parents=True, exist_ok=True)
    with open(log, "a") as h:
        h.write(json.dumps({"at": decided.get("decided_at") or dt.datetime.now().isoformat(timespec="seconds"),
                            "by": decided.get("decided_by", "unknown"), "via": decided.get("decided_via", "unknown"),
                            "setting": "user", "before": before, "after": v, "change": said},
                           ensure_ascii=False, default=str) + "\n")
    return {"key": "user", "value": v, "before": before, "said": said}


def change_timezone(root, tz: str, decided: dict) -> dict:
    """Set workspace.yaml ``timezone`` (brief X4, 3.5): an IANA zone name, checked; written in place
    (that one line), read back, logged. Every time shown to a person is in this zone."""
    from zoneinfo import ZoneInfo, available_timezones
    v = str(tz or "").strip()
    if v not in available_timezones() and v != "UTC":
        raise SettingError(f"{v or 'nothing'} is not a time zone this computer knows (e.g. Asia/Karachi, Europe/Berlin)")
    ZoneInfo(v)
    f = Path(root) / FILE
    text = f.read_text()
    old = yaml.safe_load(text) or {}
    before = old.get("timezone")
    lines = text.splitlines(keepends=True)
    if lines and not lines[-1].endswith("\n"):
        lines[-1] += "\n"
    i = next((k for k, ln in enumerate(lines) if re.match(r"timezone:(\s|$)", ln)), None)
    if i is None:
        lines.append(f"timezone: {v}\n")
    else:
        note = re.search(r"\s+#.*$", lines[i].rstrip("\n"))
        lines[i] = f"timezone: {v}{note.group(0) if note else ''}\n"
    out = "".join(lines)
    want = json.loads(json.dumps(old, default=str))
    want["timezone"] = v
    if json.loads(json.dumps(yaml.safe_load(out) or {}, default=str)) != want:
        raise SettingError("workspace.yaml could not be changed safely; nothing was written")
    from . import workspace as W
    W.write_settings(root, out)
    said = f"Times are now shown in {v}."
    log = log_file(root)
    log.parent.mkdir(parents=True, exist_ok=True)
    with open(log, "a") as h:
        h.write(json.dumps({"at": decided.get("decided_at") or dt.datetime.now().isoformat(timespec="seconds"),
                            "by": decided.get("decided_by", "unknown"), "via": decided.get("decided_via", "unknown"),
                            "setting": "timezone", "before": before, "after": v, "change": said},
                           ensure_ascii=False, default=str) + "\n")
    return {"key": "timezone", "value": v, "before": before, "said": said}
