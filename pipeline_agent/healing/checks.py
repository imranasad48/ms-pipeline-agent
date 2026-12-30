"""Steps 2 & 4 -- run a pipeline package + detection and return flat check results."""
from __future__ import annotations

import contextlib
import json
import os
import subprocess
import threading
from pathlib import Path

from pipeline_agent.detection.checks.context import Context
from pipeline_agent.detection.engine import run_date
from pipeline_agent.detection.manifest import ContractError, load_manifest

from .settings import RUNNER, Settings
from .verdict import FAIL, PASS


REPO = Path(__file__).resolve().parents[2]


def is_runtime_root(pipeline_root: Path, pid: str) -> bool:
    """A runtime pipeline staged with the real folder names (contracts/<pid>.yaml with orchestration)."""
    import yaml

    from ..contracts import shared as SH
    p = Path(pipeline_root) / "contracts" / f"{pid}.yaml"
    try:
        raw = SH.load(p)
    except (OSError, yaml.YAMLError):
        return False
    return isinstance(raw, dict) and "orchestration" in raw


def scope_of(work: Path, tag: str) -> str:
    """The test-area scope of the test load ``tag`` of the proposal working in ``work``. A part of that folder (``work/
    table_x``: another table that reads the source) has scopes of its own: loads that run side by side never share
    one, and every scope of a proposal begins with the proposal's name, so it is removed with it."""
    w = Path(work)
    return f"{w.parent.parent.name}__{w.name}__{tag}" if w.name != "work" and w.parent.name == "work" else f"{w.parent.name}__{tag}"


UNNAMED = "work__"          # the scopes of other tables before they had the proposal's name: nothing writes them any more


def trial(settings: Settings, work: Path, tag: str, own_files: bool = False):
    """The ADDRESS of the storage the test load ``tag`` writes: its own scope of the workspace's
    test area. Never live. Without a workspace (a bare repository), and for the agent's own
    self-test inside its sandbox (``own_files``: it holds no key and may write nowhere else), a
    file in the work folder."""
    root = getattr(settings, "workspace_root", None)
    if root is None or own_files:
        return Path(work) / f"{tag}_warehouse.db"
    from .. import workspace as W
    from ..runtime.storage import workspace as SW
    return SW.test(W.load(root), scope_of(work, tag)).address


def clean_trials(settings: Settings, proposal_id: str) -> list:
    """Remove every test-area scope a proposal used (it was rejected, replaced, or applied and verified)."""
    root = getattr(settings, "workspace_root", None)
    if root is None:
        return []
    from .. import workspace as W
    from ..runtime.storage import workspace as SW
    ws = W.load(root)
    from .. import timeline as TL
    with TL.span("test area: the proposal's scopes removed"):
        mine = [s for s in SW.scopes(ws) if s.startswith((f"{SW.scope_name(proposal_id)}__", UNNAMED))]
        for s in mine:
            try:
                SW.clean(ws, s)
            except Exception as ex:                           # noqa: BLE001  (cleaning never fails a decision)
                print(f"[test area] could not remove {s}: {type(ex).__name__}: {ex}")
    return mine


def clean_incident_trials(settings: Settings, incident_id: str) -> list:
    """Remove every test-area scope left by the attempts at one incident (brief X1, F4): an attempt
    cut short (the service stopped) leaves scopes that no proposal record points at. Called when a
    person closes the incident; a proposal still waiting for approval keeps its scopes."""
    root = getattr(settings, "workspace_root", None)
    if root is None or not str(incident_id).startswith("inc_"):
        return []
    from .. import workspace as W
    from ..runtime.storage import workspace as SW
    ws = W.load(root)
    prefix = SW.scope_name(f"p-{incident_id.replace('inc_', '')[:8]}-")
    waiting = set()
    try:
        from .proposals import list_proposals
        waiting = {SW.scope_name(p["proposal_id"]) for p in list_proposals(settings)
                   if p.get("status") in ("READY_FOR_APPROVAL", "TRIED_NOT_PROVEN")}
    except Exception:                                         # noqa: BLE001  (then keep nothing back but clean)
        pass
    mine = [s for s in SW.scopes(ws) if s.startswith(prefix) and s.split("__")[0] not in waiting]
    for s in mine:
        try:
            SW.clean(ws, s)
        except Exception as ex:                               # noqa: BLE001  (cleaning never fails a decision)
            print(f"[test area] could not remove {s}: {type(ex).__name__}: {ex}")
    return mine


def runner_argv(settings: Settings, pipeline_root: Path, pid: str, steps: list,
                data_root: Path, work: Path, tag: str, out: Path, rewrite: Path | None = None,
                own_files: bool = False) -> list:
    """The exact command used by baseline, validation AND the agent's self-test. A runtime
    pipeline runs through the runtime's runner (every declared check reported on its own)."""
    from ..runtime.storage import address_text
    if is_runtime_root(pipeline_root, pid):
        argv = [settings.python, "-m", "pipeline_agent.runtime", "run",
                "--pipelines", str(Path(pipeline_root) / "pipelines"), "--pid", pid,
                "--contracts", str(Path(pipeline_root) / "contracts"), "--data-root", str(data_root),
                "--warehouse", (str(work / f"{tag}_warehouse.db") if own_files else
                                address_text(trial(settings, work, tag))),
                "--scratch", str(work / f"{tag}_stage"), "--out", str(out)]
        if rewrite:                                 # a counterfactual read (runtime/rewrite.py)
            argv += ["--rewrite", str(rewrite)]
        if getattr(settings, "parse_cache", None):  # unchanged files are not parsed again by every test run
            argv += ["--cache", str(settings.parse_cache)]
        for r in settings.restricted_files:
            argv += ["--restricted", r]
        return argv
    return [settings.python, str(RUNNER), "--pipeline-root", str(pipeline_root), "--pid", pid,
            "--steps", ",".join(steps), "--data-root", str(data_root),
            "--warehouse", str(work / f"{tag}_warehouse.db"),
            "--staging-dir", str(work / f"{tag}_stage"), "--out", str(out)]


# ------------------------------------------------------------------ test loads side by side
# A proposal's test loads are processes of their own, each loading its own scope of the test area
# from its own copy of the files, so two that do not need each other's result can run at the same
# moment. What is proven does not change: the same loads run, on the same inputs, and every
# comparison waits for both of its sides. ``Settings.loads_at_once`` says how many (1: one after
# another, exactly as before brief T3).
_SLOTS: dict = {}
_SLOTS_LOCK = threading.Lock()


class Stopped(Exception):
    """A test load started ahead of need was told its result is not needed."""


def at_once(settings) -> int:
    return max(1, int(getattr(settings, "loads_at_once", 1) or 1))


class Places:
    """``n`` places for test loads. A load that can wait (``later``: the control beside a triage, the
    load of all files beside a validation) lets the loads the verdict waits for go first: it does
    not ask for a place in its first ``LATER_S`` seconds, nor while one of those is waiting."""
    LATER_S = 3.0

    def __init__(self, n: int):
        self.free, self.first, self.cond = n, 0, threading.Condition()

    def take(self, stop=None, later: bool = False) -> None:
        import time
        if later:
            end = time.monotonic() + self.LATER_S
            while time.monotonic() < end:
                if stop is not None and stop.wait(0.2):
                    raise Stopped()
                if stop is None:
                    time.sleep(0.2)
        with self.cond:
            if not later:
                self.first += 1
            try:
                while self.free <= 0 or (later and self.first > 0):
                    self.cond.wait(0.5)
                    if stop is not None and stop.is_set():
                        raise Stopped()
                self.free -= 1
            finally:
                if not later:
                    self.first -= 1
                    self.cond.notify_all()

    def give(self) -> None:
        with self.cond:
            self.free += 1
            self.cond.notify_all()


_LATER = threading.local()


@contextlib.contextmanager
def can_wait():
    """Test loads this thread starts inside the block let the others go first (``Places``)."""
    _LATER.on = True
    try:
        yield
    finally:
        _LATER.on = False


@contextlib.contextmanager
def slot(settings, stop=None):
    """One of the ``loads_at_once`` places a test load runs in. ``stop``: an event that ends the wait."""
    n = at_once(settings)
    with _SLOTS_LOCK:
        places = _SLOTS.setdefault(n, Places(n))
    if stop is not None and stop.is_set():
        raise Stopped()
    places.take(stop, later=bool(getattr(_LATER, "on", False)))
    try:
        if stop is not None and stop.is_set():
            raise Stopped()
        yield
    finally:
        places.give()


def together(settings, *jobs) -> list:
    """The results of ``jobs`` (callables, each one test load), in their order. Run side by side
    when the settings allow it; every job is finished before this returns, also when one raised."""
    if at_once(settings) <= 1 or len(jobs) < 2:
        return [j() for j in jobs]
    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(max_workers=len(jobs)) as ex:
        futures = [ex.submit(j) for j in jobs]
    return [f.result() for f in futures]


class Ahead:
    """Test loads started before their result is asked for. ``start`` begins a load whose inputs are
    already fixed; ``run`` (given to a proof in place of run_pipeline) returns that load's result
    when the proof asks for exactly it, and runs anything else then and there. With one load at a
    time nothing is started ahead: a load is then never run that a failed step would have spared."""

    def __init__(self, settings, run):
        import inspect
        self.settings, self._run, self._started = settings, run, {}
        try:
            self._stoppable = "stop" in inspect.signature(run).parameters
        except (TypeError, ValueError):
            self._stoppable = False

    @staticmethod
    def _key(pipeline_root, pid, data_root, tag, rewrite) -> tuple:
        plan = Path(rewrite).read_bytes() if rewrite else b""
        return (str(pipeline_root), pid, str(data_root), tag, plan)

    def start(self, settings, pipeline_root, pid, steps, data_root, work, tag, rewrite=None,
              later: bool = False) -> None:
        """``later``: the load lets the others take their places first (``Places``)."""
        if at_once(self.settings) <= 1:
            return
        box, stop = {}, threading.Event()
        more = {"stop": stop} if self._stoppable else {}

        def go():
            try:
                with (can_wait() if later else contextlib.nullcontext()):
                    box["result"] = self._run(settings, pipeline_root, pid, steps, data_root, work, tag,
                                              rewrite=rewrite, **more)
            except BaseException as e:                        # noqa: BLE001  (raised where the result is asked)
                box["error"] = e
        t = threading.Thread(target=go, name=f"test-load-{tag}", daemon=True)
        self._started[self._key(pipeline_root, pid, data_root, tag, rewrite)] = (t, box, stop)
        t.start()

    def run(self, settings, pipeline_root, pid, steps, data_root, work, tag, rewrite=None) -> dict:
        had = self._started.pop(self._key(pipeline_root, pid, data_root, tag, rewrite), None)
        if had is None:
            self.wait(tag)                                    # never two loads into one scope
            return self._run(settings, pipeline_root, pid, steps, data_root, work, tag, rewrite=rewrite)
        t, box, _stop = had
        t.join()
        if "error" in box:
            raise box["error"]
        return box["result"]

    def started(self, tag: str) -> bool:
        return any(k[3] == tag for k in self._started)

    def wait(self, tag: str | None = None) -> None:
        """Until every load started ahead (of this tag, or any) has ended; its result is dropped."""
        for key in [k for k in self._started if tag is None or k[3] == tag]:
            self._started.pop(key)[0].join()

    def drop(self, tag: str | None = None) -> None:
        """Every load started ahead (of this tag, or any) whose result was not asked for is ended:
        nothing of it is used, and its scope goes with the proposal's others."""
        mine = [self._started.pop(k) for k in [k for k in self._started if tag is None or k[3] == tag]]
        for _t, _box, stop in mine:
            stop.set()
        for t, _box, _stop in mine:
            t.join()


def _child(argv: list, env: dict, timeout: float, stop):
    """The test load's process run to its end (as subprocess.run), or ended when ``stop`` is set."""
    if stop is None:
        return subprocess.run(argv, capture_output=True, text=True, env=env, timeout=timeout)
    import time
    proc = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env)
    deadline = time.monotonic() + timeout
    while True:
        try:
            out, err = proc.communicate(timeout=1.0)
            return subprocess.CompletedProcess(argv, proc.returncode, out, err)
        except subprocess.TimeoutExpired:
            late = time.monotonic() > deadline
            if not late and not stop.is_set():
                continue
            subprocess.run(["pkill", "-P", str(proc.pid)], capture_output=True)   # what it started (dbt) first
            proc.kill()
            proc.communicate()
            if late:
                raise subprocess.TimeoutExpired(argv, timeout) from None
            raise Stopped() from None


def run_pipeline(settings: Settings, pipeline_root: Path, pid: str, steps: list,
                 data_root: Path, work: Path, tag: str, rewrite: Path | None = None, stop=None) -> dict:
    """Run the pipeline in a subprocess into its own scope of the test area (emptied first).
    ``stop``: an event; when it is set the load is ended (``Stopped``): its result is not needed."""
    from ..runtime.storage import open_storage
    from .. import timeline as TL
    work.mkdir(parents=True, exist_ok=True)
    out = work / f"{tag}_result.json"
    out.unlink(missing_ok=True)
    with slot(settings, stop), TL.span("test load", tag=tag, pipeline=pid):
        with TL.span("test area: emptied", tag=tag):
            if is_runtime_root(pipeline_root, pid):
                from ..dbt import cleaned as CL
                area = open_storage(trial(settings, work, tag))
                area.destroy()
                CL.release_dead(area.sibling("cleaned"))      # never two loads into one scope: a claim here is a stopped load's
            else:
                (work / f"{tag}_warehouse.db").unlink(missing_ok=True)
        env = {**os.environ, "PYTHONDONTWRITEBYTECODE": "1",
               "PYTHONPATH": str(REPO) + (os.pathsep + os.environ["PYTHONPATH"] if os.environ.get("PYTHONPATH") else "")}
        proc = _child(runner_argv(settings, pipeline_root, pid, steps, data_root, work, tag, out, rewrite),
                      TL.env_for(tag, env), 900, stop)
    if not out.exists():
        return {"results": {f"step:{s}": FAIL for s in steps},
                "errors": {"runner": (proc.stderr or proc.stdout)[-800:]}}
    res = json.loads(out.read_text())
    res.setdefault("checks", [])            # runtime: each check's rows, failing rows, sample, message
    return res


def detection_failures(settings: Settings, manifest_path: Path, day) -> set:
    """Detection check ids ('<source>:<check>') firing for the case's day, source-level only."""
    from .. import timeline as TL
    cfg = settings.detection_config()
    ctx = Context(settings.data_root, settings.warehouse_db, cfg)
    try:
        m = load_manifest(manifest_path, cfg)
    except ContractError as e:          # a patched contract that is not valid v2 is a failure
        print(f"[detection] {e}")
        return {"contract:invalid"}
    with TL.span("detection: the case's day, on the files"):
        return {f"{i.source_id}:{i.check_id}" for i in run_date([m], day, ctx)
                if i.check_family != "run_health"}
