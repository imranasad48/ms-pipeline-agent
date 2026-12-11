"""Pipeline trips: built by dbt from the models beside this file, under contracts/trips.yaml (docs/dbt.md)."""
from pipeline_agent.dbt import DbtPipeline

pipeline = DbtPipeline("trips", __file__)
