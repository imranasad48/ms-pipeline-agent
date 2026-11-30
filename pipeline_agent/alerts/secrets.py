"""SMTP password storage and lookup. The value is never printed, logged or committed.

Lookup order: $ALERT_SMTP_PASSWORD, else the macOS Keychain (generic password, service
"pipeline-agent", account "<workspace name>:smtp"), else ``secrets.env`` in the workspace
(``ALERT_SMTP_PASSWORD=...``; only honoured when its mode is 0600; git-ignored by `pa init`).
"""
from __future__ import annotations

import os
import shutil
import stat
import subprocess
import sys

SERVICE = "pipeline-agent"
ENV_VAR = "ALERT_SMTP_PASSWORD"


def account(ws) -> str:
    return f"{ws.name}:smtp"


def _security() -> str | None:
    return shutil.which("security") if sys.platform == "darwin" else None


def keychain_get(ws) -> str | None:
    exe = _security()
    if not exe:
        return None
    try:
        p = subprocess.run([exe, "find-generic-password", "-s", SERVICE, "-a", account(ws), "-w"],
                           capture_output=True, text=True, timeout=10, stdin=subprocess.DEVNULL)
    except (OSError, subprocess.TimeoutExpired):
        return None
    return p.stdout.rstrip("\n") if p.returncode == 0 and p.stdout.strip() else None


def keychain_set(ws, password: str) -> None:
    """Store (or replace) the password with `security add-generic-password -U`. The value is one
    argv element of that short-lived process (never a shell, never printed); its output is captured
    and discarded."""
    exe = _security()
    if not exe:
        raise RuntimeError("the macOS Keychain is not available here; put ALERT_SMTP_PASSWORD=... in "
                           "<workspace>/secrets.env (chmod 600) instead")
    p = subprocess.run([exe, "add-generic-password", "-U", "-s", SERVICE, "-a", account(ws), "-w", password],
                       capture_output=True, text=True, timeout=10, stdin=subprocess.DEVNULL)
    if p.returncode != 0:
        raise RuntimeError(f"security add-generic-password exited {p.returncode}")


def secrets_file_get(ws) -> str | None:
    f = ws.secrets_file
    try:
        st = f.stat()
    except OSError:
        return None
    if stat.S_IMODE(st.st_mode) & 0o077:
        print(f"[alerts] ignoring {f}: its mode must be 0600", file=sys.stderr)
        return None
    for line in f.read_text().splitlines():
        k, sep, v = line.partition("=")
        if sep and k.strip() == ENV_VAR:
            return v.strip().strip('"').strip("'") or None
    return None


def smtp_password(ws, env=None) -> str | None:
    env = os.environ if env is None else env
    return env.get(ENV_VAR) or keychain_get(ws) or secrets_file_get(ws)


def password_source(ws, env=None) -> str:
    """Where the password would come from (for `pa status`), never the value."""
    env = os.environ if env is None else env
    if env.get(ENV_VAR):
        return "environment"
    if keychain_get(ws):
        return "keychain"
    if secrets_file_get(ws):
        return "secrets.env"
    return "none"
