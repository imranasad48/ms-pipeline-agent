"""Questions a person might ask of a table, written by fixed rules (brief X4, 3.3). ONE writer, used
by the setup conversation and the "Ask for a dashboard" page.

A table's name is used only where any noun phrase is grammatical as it stands, singular or plural,
("in Ride ledger", "to Station readings"), so no plural is ever guessed: never "How many ride ledger".
Column names are used only after "of" or as the thing a question picks ("Which station ...").
"""
from __future__ import annotations


def _clean(name: str) -> str:
    return " ".join(str(name or "").replace("_", " ").split())


def per_week(table: str) -> str:
    return f"How many records are added to {_clean(table)} each week?"


def total_of(amount: str, table: str, over_time: bool) -> str:
    return f"What is the sum of {_clean(amount).lower()} in {_clean(table)}" + (", month by month?" if over_time else "?")


def average_of(amount: str, table: str) -> str:
    return f"What is the average of {_clean(amount).lower()} in {_clean(table)}, and how does it change over time?"


def most_often(kind: str, table: str) -> str:
    return f"Which {_clean(kind).lower()} comes up most often in {_clean(table)}?"


def how_many(table: str) -> str:
    return f"How many records are in {_clean(table)}?"


def unique(questions) -> list:
    seen, out = set(), []
    for q in questions:
        if q not in seen:
            seen.add(q)
            out.append(q)
    return out
