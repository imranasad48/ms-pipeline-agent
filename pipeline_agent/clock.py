"""The workspace clock: what "now" means for schedule checks (missing, late, silent source).

    live    the wall clock (default)
    replay  an explicit, frozen "as-of" time, for a historical dataset or a test. It moves only
            when someone moves it (`pa clock set | advance`).

Stored in <workspace>/clock.yaml (tracked: it is a setting, like workspace.yaml). Times are naive
local times of the workspace's timezone, the same convention as file modification times and the
due times computed from a contract's schedule.

    pa clock show
    pa clock set 2026-11-28T23:59:59
    pa clock advance 6h          (also 30m, 2d, 1d12h)
    pa clock live
"""
from __future__ import annotations

import datetime as dt
import os
import re
from dataclasses import dataclass
from pathlib import Path

import yaml

FILE = "clock.yaml"
_PART = re.compile(r"(\d+(?:\.\d+)?)([dhms])")
_UNIT = {"d": "days", "h": "hours", "m": "minutes", "s": "seconds"}


class ClockError(ValueError):
    pass


@dataclass(frozen=True)
class Clock:
    mode: str = "live"                       # live | replay
    as_of: dt.datetime | None = None         # replay: the frozen time (naive, workspace timezone)
    set_at: str = ""

    @property
    def replay(self) -> bool:
        return self.mode == "replay"

    def now(self) -> dt.datetime:
        """The time schedule checks judge against (naive local)."""
        return self.as_of if self.replay and self.as_of is not None else dt.datetime.now().replace(microsecond=0)

    def describe(self) -> str:
        if self.replay:
            return f"REPLAY as of {self.as_of.isoformat(sep=' ')} (frozen; set {self.set_at or '?'})"
        return f"live (wall clock, {self.now().isoformat(sep=' ')})"

    def to_doc(self) -> dict:
        return {"mode": self.mode, "as_of": self.as_of.isoformat() if self.as_of else None,
                "now": self.now().isoformat(), "set_at": self.set_at}


def from_doc(doc: dict) -> Clock:
    """The clock the service handed out (to_doc): the container judges time exactly as the host does."""
    as_of = dt.datetime.fromisoformat(doc["as_of"]) if doc.get("as_of") else None
    return Clock(str(doc.get("mode") or "live"), as_of, doc.get("set_at"))


def day_of_run(loc) -> str:
    """"Today" for a run (ISO date): the workspace's day, wherever the run loads; the wall clock's
    outside a workspace. ``loc``: the run's locations (runtime/context.py)."""
    from . import workspace as W
    try:
        ws = W.load(loc.workspace) if getattr(loc, "workspace", None) else W.resolve_or_none()
        if ws is None:
            return dt.date.today().isoformat()
        from .internal_api import api_file
        if api_file(ws).exists() and not path(ws.root).exists() and not copy_path(ws.root).exists():
            raise ClockError("this load cannot see the workspace's clock, so it does not know what today is; "
                             "restart the workspace (pa down, pa up)")
        return load(ws.root).now().date().isoformat()
    except ClockError:
        raise                                                # a clock that cannot be read is never guessed around
    except Exception:                                        # noqa: BLE001  (no workspace: a bare run)
        return dt.date.today().isoformat()


def copy_path(ws_root) -> Path:
    """The clock as Airflow's container sees it: the container is given the workspace's own files one by
    one, not its folder, and state/internal is the folder it reads what the service tells it from. (A
    single file cannot be handed over: replacing it would leave the container with the old one.)"""
    return Path(ws_root) / "state" / "internal" / FILE


def share(ws_root) -> None:
    """Write the clock where a load in Airflow reads it (at every start of the service and every change)."""
    p = copy_path(ws_root)
    text = yaml.safe_dump({k: v for k, v in load(ws_root).to_doc().items() if k != "now"}, sort_keys=False)
    if p.is_file() and p.read_text() == text:
        return
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(".tmp")
    tmp.write_text(text)
    os.replace(tmp, p)


def path(ws_root) -> Path:
    return Path(ws_root) / FILE


def parse_time(text: str) -> dt.datetime:
    try:
        t = dt.datetime.fromisoformat(str(text).strip())
    except ValueError:
        raise ClockError(f"not a time: {text!r} (use YYYY-MM-DD or YYYY-MM-DDTHH:MM[:SS])") from None
    if t.tzinfo is not None:
        raise ClockError("give the time without an offset: it is read in the workspace's timezone")
    return t


def parse_duration(text: str) -> dt.timedelta:
    s = str(text).strip().lower().replace(" ", "")
    parts = _PART.findall(s)
    if not parts or "".join(a + b for a, b in parts) != s:
        raise ClockError(f"not a duration: {text!r} (use e.g. 30m, 6h, 2d, 1d12h)")
    return sum((dt.timedelta(**{_UNIT[u]: float(n)}) for n, u in parts), dt.timedelta())


def load(ws_root) -> Clock:
    try:
        own = path(ws_root)
        doc = yaml.safe_load((own if own.exists() else copy_path(ws_root)).read_text()) or {}
    except OSError:
        return Clock()
    if not isinstance(doc, dict) or doc.get("mode") != "replay" or not doc.get("as_of"):
        return Clock()
    return Clock("replay", parse_time(str(doc["as_of"])), str(doc.get("set_at") or ""))


def _write(ws_root, clock: Clock) -> Clock:
    p = path(ws_root)
    tmp = p.with_suffix(".tmp")
    tmp.write_text("# The workspace clock (pa clock show | set <time> | advance <duration> | live).\n"
                   "# replay: schedule checks judge against as_of instead of the wall clock.\n"
                   + yaml.safe_dump({"mode": clock.mode,
                                     "as_of": clock.as_of.isoformat() if clock.as_of else None,
                                     "set_at": clock.set_at}, sort_keys=False))
    os.replace(tmp, p)
    if copy_path(ws_root).parent.is_dir():
        share(ws_root)
    return clock


def _stamp() -> str:
    return dt.datetime.now().isoformat(timespec="seconds")


def set_time(ws_root, when: dt.datetime) -> Clock:
    return _write(ws_root, Clock("replay", when.replace(microsecond=0), _stamp()))


def advance(ws_root, by: dt.timedelta) -> Clock:
    cur = load(ws_root)
    if not cur.replay:
        raise ClockError("the clock is live; set a time first (pa clock set <time>)")
    return set_time(ws_root, cur.as_of + by)


def go_live(ws_root) -> Clock:
    return _write(ws_root, Clock("live", None, _stamp()))
