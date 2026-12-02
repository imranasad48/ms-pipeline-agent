"""The runtime library every generated pipeline is built on (docs/runtime.md).

It owns everything a pipeline used to write for itself: where data, warehouse and scratch space
are (context.py), reading sources through detection's readers (sources.py), running every declared
validation check (checks.py), the atomic load (load.py), run metadata in the warehouse
(metadata.py) and the Airflow DAG (dag.py). A pipeline module only declares its transform and any
custom checks on a ``Pipeline`` object (pipeline.py).

Names are imported lazily so that parsing a DAG file (runtime.dag) does not import pandas.
"""
__all__ = ["Pipeline", "SourceError", "ValidationFailed"]


def __getattr__(name):
    if name in ("Pipeline", "ValidationFailed"):
        from . import pipeline
        return getattr(pipeline, name)
    if name == "SourceError":
        from .sources import SourceError
        return SourceError
    raise AttributeError(name)
