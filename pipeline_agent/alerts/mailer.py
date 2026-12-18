"""Pluggable mail backends. 'file' is the default and always works; 'smtp' needs host, port, user,
recipient and a password.

Settings: the workspace's workspace.yaml (alerts.smtp: host, port, user, from, to; alerts.enabled,
alerts.dashboard_url) -- see `from_workspace`. The ALERT_* environment variables still work and
override it (`select_backend(env)`).

Password lookup (see secrets.py): $ALERT_SMTP_PASSWORD, else the macOS Keychain (service
"pipeline-agent", account "<workspace>:smtp"), else <workspace>/secrets.env (mode 0600, git-ignored).
It is never stored by this module, logged, printed or written to the ledger.

TLS: verification is always on. When Python's default context has no CA roots (python.org builds on
macOS without SSL_CERT_FILE), the system bundle /etc/ssl/cert.pem is loaded instead.
"""
from __future__ import annotations

import datetime as dt
import os
import re
import smtplib
import ssl
from email.message import EmailMessage
from pathlib import Path

SYSTEM_CA_FILES = ("/etc/ssl/cert.pem", "/etc/ssl/certs/ca-certificates.crt")
SMTP_VARS = ("ALERT_SMTP_HOST", "ALERT_SMTP_PORT", "ALERT_SMTP_USER", "ALERT_SMTP_PASSWORD", "ALERT_TO")


class FileMailer:
    name = "file"

    def __init__(self, outbox: Path, recipient: str = ""):
        if outbox is None:
            raise ValueError("FileMailer needs an outbox folder (the workspace's state/outbox)")
        self.outbox = Path(outbox)
        self.recipient = recipient or "(outbox file)"

    def send(self, msg: EmailMessage) -> str:
        self.outbox.mkdir(parents=True, exist_ok=True)
        slug = re.sub(r"[^A-Za-z0-9]+", "-", msg["Subject"] or "message").strip("-")[:70]
        path = self.outbox / f"{dt.datetime.now():%Y%m%d-%H%M%S-%f}-{slug}.eml"
        path.write_bytes(bytes(msg))
        return str(path)

    def describe(self) -> str:
        return f"file -> {self.outbox}"


def tls_context(ca_files=SYSTEM_CA_FILES) -> ssl.SSLContext:
    """Default verifying context; if it has no CA roots, load the system bundle. Never unverified."""
    ctx = ssl.create_default_context()
    if not ctx.cert_store_stats().get("x509_ca"):
        for f in ca_files:
            if Path(f).is_file():
                ctx.load_verify_locations(cafile=f)
                break
    return ctx


class SmtpMailer:
    name = "smtp"

    def __init__(self, host: str, port: int, user: str, password: str, to: str, sender: str | None = None):
        self.host, self.port, self.user, self._password = host, port, user, password
        self.recipient, self.sender = to, sender or user

    def send(self, msg: EmailMessage) -> str:
        if self.port == 465:
            with smtplib.SMTP_SSL(self.host, self.port, context=tls_context(), timeout=20) as s:
                s.login(self.user, self._password)
                s.send_message(msg)
        else:
            with smtplib.SMTP(self.host, self.port, timeout=20) as s:
                s.starttls(context=tls_context())
                s.login(self.user, self._password)
                s.send_message(msg)
        return f"{self.host}:{self.port}"

    def describe(self) -> str:
        return f"smtp {self.host}:{self.port} as {self.user}"

    def __repr__(self) -> str:                # never expose the password
        return f"SmtpMailer({self.host}:{self.port}, user={self.user}, to={self.recipient})"


def from_workspace(ws, env=None):
    """Backend for a workspace: ALERT_* env vars if they are all set (unchanged behaviour), else
    workspace.yaml alerts.smtp + the password from env / Keychain / secrets.env, else the file
    backend writing to <ws>/state/outbox."""
    env = os.environ if env is None else env
    if all(env.get(k) for k in SMTP_VARS):
        return select_backend(env, ws.outbox)
    a = ws.alerts
    smtp = a.get("smtp") or {}
    if a.get("backend") == "smtp" and smtp.get("host") and smtp.get("user") and smtp.get("to"):
        from .secrets import smtp_password
        pw = smtp_password(ws, env)
        try:
            port = int(smtp.get("port") or 587)
        except (TypeError, ValueError):
            port = 0
        if pw and port:
            return SmtpMailer(str(smtp["host"]), port, str(smtp["user"]), pw, str(smtp["to"]),
                              smtp.get("from") or None)
    return FileMailer(ws.outbox)


def select_backend(env=None, outbox: Path | None = None):
    """SmtpMailer only if ALL of ALERT_SMTP_{HOST,PORT,USER,PASSWORD} and ALERT_TO are set (and the
    port is a number); otherwise the file backend."""
    env = os.environ if env is None else env
    if all(env.get(k) for k in SMTP_VARS):
        try:
            port = int(env["ALERT_SMTP_PORT"])
        except ValueError:
            return FileMailer(outbox)
        return SmtpMailer(env["ALERT_SMTP_HOST"], port, env["ALERT_SMTP_USER"], env["ALERT_SMTP_PASSWORD"],
                          env["ALERT_TO"], env.get("ALERT_FROM") or None)
    return FileMailer(outbox)


FROM_NAME = "datAutonomic"          # the name an email is from, unless alerts.smtp.from_name says another


def sender_of(address: str, name: str | None = None) -> str:
    """The From header: "<name> <address>". An address that already carries a name keeps it."""
    from email.utils import formataddr
    addr = str(address or "").strip() or "datautonomic@localhost"
    if "<" in addr:
        return addr
    return formataddr((str(name).strip() if name is not None and str(name).strip() else FROM_NAME, addr))


def build_message(subject: str, body: str, to: str, sender: str, from_name: str | None = None) -> EmailMessage:
    m = EmailMessage()
    m["Subject"], m["To"], m["From"] = subject, to or "datautonomic@localhost", sender_of(sender, from_name)
    m["Date"] = dt.datetime.now().astimezone().strftime("%a, %d %b %Y %H:%M:%S %z")
    m.set_content(body)
    return m
