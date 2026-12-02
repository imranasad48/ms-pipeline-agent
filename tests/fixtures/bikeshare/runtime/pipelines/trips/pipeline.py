"""Rides, one row per ride, with the capacity of the start dock as the same day's dock feed observed it."""
from pipeline_agent.runtime import Pipeline

pipeline = Pipeline("trips")


@pipeline.transform
def build(sources):
    rides = sources.read("rides", with_file=True)
    docks = sources.read("dock_feed", with_file=True)
    capacity = (docks.sort_values("observed_at")
                     .drop_duplicates(["_period", "dock_id"], keep="last")
                     [["_period", "dock_id", "capacity"]]
                     .rename(columns={"dock_id": "dock_from", "capacity": "start_dock_capacity"}))
    table = rides.merge(capacity, on=["_period", "dock_from"], how="left")
    table = table.rename(columns={"_period": "ride_date"}).drop(columns=["_source_file"])
    return table[["ride_ref", "bike_ref", "dock_from", "dock_to", "started_at", "minutes", "fare_eur",
                  "ride_date", "start_dock_capacity"]]


@pipeline.check("capacity_known_when_dock_observed_that_day")
def capacity_known(table, sources):
    docks = sources.read("dock_feed", with_file=True)
    seen = set(zip(docks["_period"], docks["dock_id"]))
    observed = table.apply(lambda r: (r["ride_date"], r["dock_from"]) in seen, axis=1)
    return table[observed & table["start_dock_capacity"].isna()]
