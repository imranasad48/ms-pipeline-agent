"""The everyday pages: Home, Data, Health, Activity, Governance, Settings.

Written for the person the system is for: someone who runs a business, not a data platform. They
say, in plain words, what the data is, whether it is healthy and what is waiting for a decision.
The technical pages (pipelines, incidents, proposals, jobs, the detailed health pages, policy,
business, the governance audit) stay where they were and are reached with "Engineer view".

Nothing here asks a warehouse anything: every page is drawn from what the service already keeps
on this machine (the state store, the storages' local read copies, the run record, the contracts
and the dbt project).
"""
