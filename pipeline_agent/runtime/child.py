"""One step of a load in a program of its own, so that whoever stops it, something is left that can say so.

A step that the operating system kills (memory ran out) cannot write down why it ended. So the task Airflow
starts does not do the work itself: it starts a copy of itself for the step and waits. When the step ends in
any way, the one that waited knows how: its answer, its error, or the signal that killed it, how long it
took and how much memory its largest program held. All of it goes into the system's own record
(runtime/metadata.py), so a failed first try has its reason there whatever the second one does.
"""
from __future__ import annotations

import json
import os
import signal
import sys
import time
import traceback

KILLED = "was killed by the operating system"


class StepFailed(RuntimeError):
    """The step ended with an error (the message is the step's own)."""


def run(work, log=print) -> dict:
    """Run ``work()`` in a copy of this program. {"answer": what happened, "code": the return code (-9: killed),
    "seconds", "peak_mb"}; answer: {"ok": true} | {"held": why} | {"error": text} | {} (it ended without a word)."""
    from .holds import Held
    out, back = os.pipe()
    sys.stdout.flush()
    sys.stderr.flush()
    began = time.monotonic()
    pid = os.fork()
    if pid == 0:
        code = 0
        try:
            os.close(out)
            try:
                work()
                doc = {"ok": True}
            except Held as ex:
                doc = {"held": str(ex)}
            except BaseException as ex:                        # noqa: BLE001  (told to the one that waits)
                traceback.print_exc()
                doc, code = {"error": f"{type(ex).__name__}: {ex}"}, 1
            with os.fdopen(back, "w") as fh:
                fh.write(json.dumps(doc))
            sys.stdout.flush()
            sys.stderr.flush()
        finally:
            os._exit(code)
    os.close(back)
    before = signal.getsignal(signal.SIGTERM)

    def stop(signum, frame):                                   # Airflow stops a task: its step stops with it
        try:
            os.kill(pid, signal.SIGTERM)
        except OSError:
            pass
        if callable(before):
            before(signum, frame)
    try:
        signal.signal(signal.SIGTERM, stop)
        mine = True
    except ValueError:                                         # not the main thread: nothing to pass on
        mine = False
    try:
        with os.fdopen(out) as fh:
            text = fh.read()
        _pid, status, use = os.wait4(pid, 0)
    finally:
        if mine:
            signal.signal(signal.SIGTERM, before if before is not None else signal.SIG_DFL)
    try:
        answer = json.loads(text)
    except ValueError:
        answer = {}
    peak = use.ru_maxrss / (1024 * 1024 if sys.platform == "darwin" else 1024)
    return {"answer": answer, "code": os.waitstatus_to_exitcode(status), "seconds": round(time.monotonic() - began, 1),
            "peak_mb": round(peak, 1)}


def killed_words(phase: str, got: dict) -> str:
    """How a step that was killed ended, for the record."""
    n = -int(got["code"])
    return (f"Killed: the {phase} step {KILLED} (return code -{n}) after {got['seconds']:g} seconds; its largest program "
            f"held {got['peak_mb']:g} MB. " + ("That is what happens when the computer runs out of memory."
                                               if n == signal.SIGKILL else "Something told it to stop."))


def run_phase(pipeline, phase: str, run_id: str, log=print, locations=None) -> dict:
    """One phase of a run, watched. Raises what the phase raised (as text), or that it was killed."""
    from . import context as C
    from . import metadata as M
    from .holds import Held
    from .storage import jobs as J
    at = M.utc_now()

    def step():
        J.start()
        try:
            pipeline.run_phase(phase, run_id, locations, origin="airflow")
        finally:
            try:
                M.record_jobs(C.for_run(C.resolve(locations), run_id).warehouse, pipeline.id, run_id, phase, J.so_far())
            except Exception as ex:                            # noqa: BLE001  (a count is not worth failing a load)
                log(f"[{phase}] what was asked of the warehouse could not be kept: {type(ex).__name__}: {str(ex)[:200]}")
    got = run(step, log)
    db = C.for_run(C.resolve(locations), run_id).warehouse
    answer, words = got["answer"], None
    if not answer:
        words = killed_words(phase, got) if got["code"] < 0 else (
            f"The {phase} step ended with return code {got['code']} and no word of its own")
        if hasattr(pipeline, "give_up"):
            pipeline.give_up(run_id, locations)
        if M.holds_load(db, pipeline.id, run_id):
            words += " " + M.WRITTEN
        if (M.run_status(db, pipeline.id, run_id) or "") != "succeeded":
            M.update_run(db, pipeline.id, run_id, status="failed", phase=phase, finished_at=M.utc_now(), error=words)
    M.record_phase(db, pipeline.id, run_id, phase, at, got["seconds"], got["peak_mb"],
                   words or answer.get("error") or ("held" if "held" in answer else ""))
    log(f"[{phase}] {got['seconds']:g} seconds, at most {got['peak_mb']:g} MB in one program")
    if "held" in answer:
        raise Held(answer["held"])
    if words or "error" in answer:
        raise StepFailed(words or answer["error"])
    return got
