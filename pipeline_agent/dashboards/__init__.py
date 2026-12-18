"""Dashboards the system makes for a person who has no analyst (brief X3).

AI decides WHAT is worth showing (the dashboard agent writes a structured definition); fixed rules
write the query (runtime/storage/charts.py), decide WHETHER a chart may be shown and check its numbers
(checks.py). AI never writes SQL here.

definition.py  the definition, its schema and the store in <workspace>/dashboards
catalog.py     what a chart may read: the live ready tables, their columns, the data map's links
checks.py      the fixed checks every chart passes before anyone sees it
serve.py       one chart's rows for the reporting endpoint, cached until the tables' next load
"""
