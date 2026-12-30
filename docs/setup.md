# The setup conversation

From "tell me about your data" to running pipelines, for a person who knows the business and no
data engineering. Code: `pipeline_agent/setup/` (the steps) and `pipeline_agent/dashboard/ui/setuppage.py`
(the page).

## Starting it

    pa init ~/work/my_company          # a workspace; --data-root DIR may be given now or said in the conversation
    cd ~/work/my_company && pa up      # then open http://localhost:8099/

A workspace with no pipelines opens on the setup conversation instead of Home. In a workspace that
has pipelines, Settings has "Start again: Open the setup conversation", which offers the sources in
the folder that no table reads yet. A workspace made without `--data-root` starts no Airflow until
the person confirms what to build; the build starts it.

## The five steps

| step | what the person does | what the system does | what changes |
|---|---|---|---|
| 1 Connect | names a folder (or a database file) on this computer; chooses the storage | lists the sources it can read, and what it cannot read with the reason; runs the storage test | `workspace.yaml`: `data_root`, `storage` |
| 2 Explain | describes the business; corrects any line by typing | profiles the sources (fixed rules), the setup agent puts them into words, the rules keep only what the profile supports | nothing |
| 3 Decide | answers five cards, each with a default | shows what the data says beside each | nothing |
| 4 Preview | drops or renames a proposed table | shows raw, cleaned and ready-to-use tables with real rows | nothing |
| 5 Build | presses "Build my pipelines" | one generation job per table (validated and first run in the test area, installed, loaded), then the names and the decisions are applied | contracts, pipelines, tables, names, settings |

The person can go back, leave and return: everything is in `<workspace>/state/setup/session.json`.
Every answer and confirmation is appended to `<workspace>/setup/record.jsonl` (who, through what,
when) and shown under Governance.

## Folders, files that come later, and the clock (brief AC, stage 5)

* **Folders with one layout are one source.** Dated text files (csv, tsv, txt, jsonl) that differ only in one folder of
  their path and begin with the same header line are offered as one source; the folder becomes a column (`parts` in the
  contract). "Keep them apart" undoes it. Workbooks and undated files stay apart: one line does not tell their layout.
* **The folder is looked at again** whenever the page is opened. What came or went is said; new sources are put into
  words only when "Read them" is pressed (no agent runs by itself).
* **How often a source comes** is measured from the dates of its files; what the owner says instead is kept, shown on the
  card and written into the contract.
* **Whose clock it is.** Where a time is written without a zone, the page asks. "I do not know it" is an answer: the
  contract says `unknown`, the times stay as written and are not compared with the time elsewhere.

What the owner said is written into a new contract by the platform (`generation/told.py`), not asked of an agent.
Afterwards it is changed on the source's page ("How it is delivered"): the change is tried on all files and approved like
any other ([contract.md](contract.md)).

## Rules decide, AI explains

The setup agent is a contained Claude Agent SDK session on the subscription sign-in (as generation
and healing are): it reads its staging folder and the data root except restricted names, writes one
answer file, has no network. Its answer is checked field by field (`setup/agent.py`, `check_*`):

- a source's identifying columns must be one of the profile's candidate keys;
- a link must be one of the profile's references;
- a column must exist in the source; a table may only be built from connected sources;
- a business alert must be a valid rule of an existing kind on a proposed table's own columns;
- every text is one short line; a reply that states a figure the profile does not hold is not shown.

What does not hold is dropped and listed in the engineer view. When the agent says nothing, the
page shows what the files themselves show (ids as words, the first candidate key, the links found).

## What each decision is

| card | setting | options offered |
|---|---|---|
| When should I call a file late? | `thresholds.yaml`, `sources.<id>.freshness.late_tolerance_hours` | 1 hour after it is due (the default: nothing written); the end of the day it is due (24 h minus the hour it is due, per source); hours per source |
| If the same record arrives twice | treatment policy, kinds `duplicates.key` and `duplicates.row` | propose a fix (default), ask, record, block |
| If a new column appears in a file | treatment policy, kind `schema.new_column` | ask (default), propose, record |
| Real-world problems to tell you about | business rules (`business.py`), kinds `limit`, `later_than`, `past_date` | each candidate on or off; added after its table is loaded |
| How should I reach you? | `workspace.yaml` `alerts.enabled`, `alerts.digest_time` | email at once on or off; the morning summary on or off, and its time |

A source whose contract states its own `lateness_tolerance_hours` keeps it (the contract wins, as
everywhere); the build asks the generation agent not to declare one.

## Not available yet (said on the page in one line each)

Dashboards are drawn in Grafana, which comes with the system (nothing to connect); a person asks for one
once the tables load.


Warehouses other than BigQuery and this computer; other
databases, cloud folders and web services as sources; monthly and quarterly files; keeping one copy
of a repeated record, or loading a new column, without asking; adding your own alert from the setup
page; messages other than email.

## Tests

`tests/setup/` runs the whole conversation on the bike-share fixture from an empty workspace to
loaded tables on local storage, with stand-ins for both agents and no network.
