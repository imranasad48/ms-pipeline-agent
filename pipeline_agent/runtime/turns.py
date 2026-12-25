"""One landing of a source at a time (brief X8, stage A).

Every table that reads a source lands it (runtime/landing.py) before it is built, and one delivery
starts the loads of all of them together. A landing decides what is new, reads it, and adds it; two at
once decide the same and add it twice (a warehouse without row-level statements cannot refuse the
second). So a landing takes its source's TURN first, does all of it, and gives the turn back: the next
one then finds the delivery landed and adds nothing.

The turn is one row of the raw layer's own record (``_pa_turns``), so it is taken through the one
process that writes that record (storage/owner.py), whichever container or program the load runs in.

A holder says it is alive by counting ``beats`` up. Whoever waits takes the turn over only after the
count has stood still for STILL_S of the waiter's OWN time: no two clocks are ever compared, and time
in which the computer slept counts for neither. A holder that lost its turn finds out before it writes
(``still_mine``) and starts over.
"""
from __future__ import annotations

import secrets
import threading
import time

DDL = """
CREATE TABLE IF NOT EXISTS _pa_turns (
  name TEXT PRIMARY KEY, holder TEXT NOT NULL, who TEXT, beats INTEGER NOT NULL);
"""
BEAT_S = 5.0
STILL_S = 120.0
POLL_S = 1.0
SAY_EVERY_S = 60.0


class Lost(RuntimeError):
    """Another load took this source over while this one stood still; nothing more is written."""


def look(store, name: str) -> tuple | None:
    """(holder, who, beats) of the turn ``name`` now; None when nobody has it."""
    def q(con):
        if not con.execute("SELECT 1 FROM sqlite_master WHERE name='_pa_turns'").fetchone():
            return None
        r = con.execute("SELECT holder, who, beats FROM _pa_turns WHERE name=?", (name,)).fetchone()
        return tuple(r) if r else None
    try:
        return store.read(q, timeout_s=30)
    except FileNotFoundError:
        return None


class Turn:
    """``with Turn(store, "landing:rides", who="trips run r1", log=log) as t: ... t.still_mine()``"""

    def __init__(self, store, name: str, who: str = "", log=print):
        self.store, self.name, self.who, self.log = store, name, who, log
        self.holder = secrets.token_hex(8)
        self.waited_s = 0.0
        self._stop = threading.Event()
        self._beater = None

    def _try(self, instead_of: str | None = None) -> tuple | None:
        st = [["DELETE FROM _pa_turns WHERE name=? AND holder=?", [self.name, instead_of]]] if instead_of else []
        st.append(["INSERT OR IGNORE INTO _pa_turns VALUES (?,?,?,0)", [self.name, self.holder, self.who]])
        self.store.execute(st, ddl=DDL)
        return look(self.store, self.name)

    def __enter__(self) -> "Turn":
        t0 = time.monotonic()
        seen, since, said = None, t0, None
        now = self._try()
        while now is None or now[0] != self.holder:
            t = time.monotonic()
            if now is None:                                   # just given back
                now = self._try()
                continue
            if now != seen:
                seen, since = now, t
            if said is None or t - said >= SAY_EVERY_S:
                self.log(f"[extract] {self.name.split(':', 1)[-1]}: {now[1] or 'another load'} is reading the new files; "
                         "waiting for it")
                said = t
            if t - since >= STILL_S:                          # its process is gone
                self.log(f"[extract] {self.name.split(':', 1)[-1]}: {now[1] or 'the other load'} stopped without "
                         "finishing; this load goes on in its place")
                now = self._try(instead_of=now[0])
                continue
            time.sleep(POLL_S)
            now = look(self.store, self.name)
        self.waited_s = time.monotonic() - t0
        self._beater = threading.Thread(target=self._beat, name=f"turn-{self.name}", daemon=True)
        self._beater.start()
        return self

    def _beat(self) -> None:
        while not self._stop.wait(BEAT_S):
            try:
                self.store.execute([["UPDATE _pa_turns SET beats=beats+1 WHERE name=? AND holder=?",
                                     [self.name, self.holder]]], ddl=DDL)
            except Exception:                                 # noqa: BLE001  (the next beat, or still_mine, tells)
                pass

    def still_mine(self) -> None:
        """``Lost`` when another load has taken this turn over (asked right before anything is written)."""
        now = look(self.store, self.name)
        if now is None or now[0] != self.holder:
            raise Lost(f"{self.name}: another load took over while this one stood still; nothing was written by it")

    def __exit__(self, *_exc) -> None:
        self._stop.set()
        if self._beater is not None:
            self._beater.join(timeout=2 * BEAT_S)
        try:
            self.store.execute([["DELETE FROM _pa_turns WHERE name=? AND holder=?", [self.name, self.holder]]], ddl=DDL)
        except Exception:                                     # noqa: BLE001  (who waits takes it over after STILL_S)
            pass


def taken(store) -> list:
    """The names of the turns held now ([] when the record is not there)."""
    def q(con):
        if not con.execute("SELECT 1 FROM sqlite_master WHERE name='_pa_turns'").fetchone():
            return []
        return [r[0] for r in con.execute("SELECT name FROM _pa_turns")]
    try:
        return store.read(q, timeout_s=30)
    except FileNotFoundError:
        return []
