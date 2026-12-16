"""The setup conversation: from "tell me about your data" to running pipelines.

A person without a data engineer connects their data, describes the business in their own words,
reads back what the system understood, makes a few decisions, looks at what will be built, and
confirms. Five steps (dashboard/ui/setuppage.py shows them; the address is /setup):

    1 Connect   where the data comes from (a folder or a database file on this computer) and where
                the tables are kept (this computer, or BigQuery)                    survey.py
    2 Explain   the person's own words; the deterministic profile of the data; what the system
                understood per source, correctable by typing                       agent.py
    3 Decide    a few decisions, each an existing setting with a default           decisions.py
    4 Preview   the tables that will be built, with real sample rows               agent.py, survey.py
    5 Build     the existing generation path, one table after another              build.py

RULES DECIDE, AI EXPLAINS. Everything said about the data is the deterministic profile's
(profiling/profile.py) or was read from the data by the same readers detection uses. The setup
agent (agent.py: a contained Claude Agent SDK session, like the generation and healing agents)
proposes words: names, meanings, what a row is, which proposed key and links are meant, which
tables to build, which business alerts are worth having. Its answer is a file; every field of it is
checked against the profile before a person sees it, and what does not hold is dropped. A person
confirms each step. What is then applied is applied by deterministic code through the paths that
exist: the generation job (validated and first run in the test area, then installed and loaded),
names.py, treatment.py, business.py, notify_settings.py and thresholds.yaml.

Nothing is built or changed before the person confirms it (flow.py), and every answer and
confirmation is recorded in the decision record (session.py: <workspace>/setup/record.jsonl, shown
under Governance).
"""
