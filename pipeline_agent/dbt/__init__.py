"""dbt as the transformation layer: the second kind of pipeline (docs/dbt.md).

Python lands each source in the raw layer exactly as delivered; dbt builds the cleaned tables (one
per source, typed) and the ready tables (the ones people use). This package holds the system's
macros (lib/), the generator of a workspace's dbt project (project.py), where and how dbt builds
(engine.py) and the pipeline object that runs it through the runtime's four phases (pipeline.py).
dbt itself is a program this system starts; it is never imported.
"""
from .pipeline import DbtPipeline  # noqa: F401
