"""Where a pipeline run reads and writes: resolved by the runtime, never by generated code.

A run needs five locations: the data root (read-only), the contracts folder (the pipeline's own
contract and any contract whose sources it reads), the ADDRESS of the storage it loads into (a
local warehouse file, or what names tables elsewhere: pipeline_agent/runtime/storage), a scratch folder for
the hand-over between phases, and the restricted file-name patterns no component may open.

Resolution, first match wins:
  1. an explicit RunLocations passed in (tests, the in-process runner);
  2. the runner's environment, set by ``python -m pipeline_agent.runtime run`` for a test run into a
     scratch warehouse (generation jobs, healing): PA_RT_DATA_ROOT, PA_RT_CONTRACTS, PA_RT_WAREHOUSE,
     PA_RT_SCRATCH and PA_RT_RESTRICTED (one pattern per line);
  3. the active workspace (pipeline_agent/workspace.py): its data root, contracts/, warehouse and
     state/runtime/. Inside the Airflow containers that is the workspace mounted by the generated
     compose file (PA_WORKSPACE, PA_DATA_ROOT, PA_WAREHOUSE).
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

PHASES = ("extract", "transform", "validate", "load")
LOAD_MODES = ("full_refresh", "incremental")
ENV = {"data_root": "PA_RT_DATA_ROOT", "contracts": "PA_RT_CONTRACTS", "warehouse": "PA_RT_WAREHOUSE",
       "scratch": "PA_RT_SCRATCH", "restricted": "PA_RT_RESTRICTED"}
OPTIONAL_ENV = {"holds": "PA_RT_HOLDS", "rewrite": "PA_RT_REWRITE", "workspace": "PA_RT_WORKSPACE",
                "cache": "PA_RT_CACHE", "requests": "PA_RT_REQUESTS"}


@dataclass(frozen=True)
class RunLocations:
    data_root: Path
    contracts: Path
    warehouse: object              # a storage address: a Path (local file) or a "<backend>://" string
    scratch: Path
    restricted: tuple = field(default=())
    holds: Path | None = None       # the held loads (runtime/holds.py); None: nothing is ever held
    rewrite: Path | None = None     # a counterfactual plan for a test run (runtime/rewrite.py)
    workspace: Path | None = None   # the workspace whose readiness rule applies (pipeline_agent/readiness.py)
    cache: Path | None = None       # parsed files and built periods kept between runs (runtime/cache.py)
    requests: Path | None = None    # reprocessing asked for by a person (runtime/incremental.py)
    as_live: bool = False           # a try that adds to the table the try before it left, as live loads do

    def env(self) -> dict:
        """The runner environment that resolves to these locations in a child process."""
        return {ENV["data_root"]: str(self.data_root), ENV["contracts"]: str(self.contracts),
                ENV["warehouse"]: _address_text(self.warehouse), ENV["scratch"]: str(self.scratch),
                ENV["restricted"]: "\n".join(self.restricted),
                **{OPTIONAL_ENV[k]: str(getattr(self, k)) for k in OPTIONAL_ENV if getattr(self, k)}}


def address(text):
    """A storage address from an argument or an environment variable: a path stays a Path."""
    from .storage import is_address
    return text if is_address(text) else Path(text).resolve()


def _address_text(addr) -> str:
    from .storage import address_text
    return address_text(addr)


def from_env() -> RunLocations | None:
    if not os.environ.get(ENV["contracts"]):
        return None
    missing = [v for k, v in ENV.items() if k != "restricted" and not os.environ.get(v)]
    if missing:
        raise RuntimeError(f"incomplete runtime environment: {', '.join(missing)} not set")
    return RunLocations(
        data_root=Path(os.environ[ENV["data_root"]]), contracts=Path(os.environ[ENV["contracts"]]),
        warehouse=address(os.environ[ENV["warehouse"]]), scratch=Path(os.environ[ENV["scratch"]]),
        restricted=tuple(p for p in os.environ.get(ENV["restricted"], "").splitlines() if p.strip()),
        **{k: Path(os.environ[v]) for k, v in OPTIONAL_ENV.items() if os.environ.get(v)})


def from_workspace(ws=None) -> RunLocations:
    from .. import workspace as W
    ws = ws or W.resolve()
    ws.apply_timezone()
    return RunLocations(data_root=ws.data_root, contracts=ws.contracts, warehouse=ws.warehouse,
                        scratch=ws.state / "runtime", restricted=ws.restricted_files,
                        holds=ws.state / "internal" / "holds.json", workspace=ws.root,
                        cache=cache_dir(ws), requests=ws.state / "internal" / "backfill")


def cache_dir(ws) -> Path:
    """Where a workspace keeps parsed files and built periods between runs: inside state/runtime,
    the one state folder the Airflow containers may write, so runs in Airflow and on the host share
    it (a pipeline id never starts with an underscore, so it cannot collide with a run's scratch)."""
    return ws.state / "runtime" / "_cache"


def resolve(explicit: RunLocations | None = None) -> RunLocations:
    return explicit or from_env() or from_workspace()


# A run can be told to load into the workspace's TEST AREA by its id alone: "test~<scope>~<rest>".
# That is how a try goes through Airflow (a generation job's first run) without any other channel:
# the tasks of that run resolve their storage to the scope, and nothing they do touches live.
TEST_RUN = "test~"


def test_run_id(scope: str, run_id: str) -> str:
    return f"{TEST_RUN}{scope}~{run_id}"


def test_scope_of(run_id: str | None) -> str | None:
    if not run_id or not str(run_id).startswith(TEST_RUN):
        return None
    scope = str(run_id)[len(TEST_RUN):].split("~", 1)[0]
    return scope or None


def for_run(loc: RunLocations, run_id: str | None) -> RunLocations:
    """The locations of this run: as given, except that a test run of a workspace loads into its
    scope of the test area (and is neither held nor asked to reprocess: it is a try)."""
    scope = test_scope_of(run_id)
    if not scope or not loc.workspace:
        return loc
    import dataclasses

    from .. import workspace as W
    from .storage import open_storage
    from .storage import workspace as SW
    # the scope's storage of the SAME layer: a dbt pipeline's raw landing stays in raw
    layer = open_storage(loc.warehouse).layer
    return dataclasses.replace(loc, warehouse=SW.test(W.load(loc.workspace), scope, layer=layer).address,
                               holds=None, requests=None)
