"""The source catalog lives in pipeline_agent/profiling/catalog.py (shared with `pa profile` and
generation); re-exported here for the dashboard."""
from ..profiling.catalog import build_catalog, manifest_patterns, suggest_id, withheld  # noqa: F401
