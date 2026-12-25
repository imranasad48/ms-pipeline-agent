"""Shared run context handed to every check."""
from __future__ import annotations

import datetime as dt
from dataclasses import dataclass, field
from pathlib import Path

from ..stats import Stats


@dataclass
class Context:
    data_root: Path
    warehouse_db: object            # the address of the storage run-health reads (runtime/storage)
    config: dict
    now: dt.datetime = field(default_factory=lambda: dt.datetime.now(dt.timezone.utc))
    stats: Stats = field(default_factory=Stats)
    cache: dict = field(default_factory=dict)   # profiles / key sets reused across days
    # The runtime's clock (pipeline_agent/clock.py), naive local time. None (replay tools,
    # calibration): every expected file of the day asked about counts as due.
    as_of: dt.datetime | None = None
    replay: bool = False                        # as_of is a frozen replay time, not the wall clock
    # Files that are not ready to be read (pipeline_agent/readiness.py): {rel: Readiness}. They are
    # not profiled; freshness reports the ones whose tolerance has passed as incomplete.
    arriving: dict = field(default_factory=dict)

    limits: dict = field(default_factory=dict)  # what the deliveries before each file say (recent.py): never pushed out
    facts_dir: Path | None = None               # where the numbers read from each file are kept (recent.py)

    def cfg(self, spec) -> dict:
        """The config for one source: package defaults + workspace thresholds (global and this
        source's own) + learned values under 'learned'."""
        from ..config import source_config
        return source_config(self.config, spec.source_id)
