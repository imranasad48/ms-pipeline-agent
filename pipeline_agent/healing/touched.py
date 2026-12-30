"""Does a rewritten model touch certain columns? (brief AC, stage 4)

Compared piece by piece (one expression of a select list, one condition), not line by line. A name that is worked out
from one of the columns counts as the column, whatever it is called. Defining a name again from something else (one more
part of a union) does not read it. A piece that decides which rows are kept touches every column, because a row left out
takes its values along. Where this cannot tell, it says that the columns are touched."""
from __future__ import annotations

import re
from collections import Counter

TOKEN = re.compile(r"\{\{.*?\}\}|\{%.*?%\}|'(?:[^']|'')*'|\"[^\"]*\"|`[^`]*`|[A-Za-z_]\w*|\d+(?:\.\d+)?|\S", re.S)
COMMENT = re.compile(r"--[^\n]*|/\*.*?\*/|\{#.*?#\}", re.S)
STARTS = {"select", "from", "where", "group", "order", "having", "qualify", "limit", "union", "join", "on", "with", "window",
          "left", "right", "inner", "full", "cross", "intersect", "except"}
KEEPS_ROWS = {"where", "having", "qualify", "limit", "on", "join", "left", "right", "inner", "full", "cross", "group",
              "intersect", "except"}


def pieces(sql: str) -> list:
    """[(the word that opened this part of the query, the piece's tokens)]."""
    tokens = TOKEN.findall(COMMENT.sub(" ", sql))
    out, now, word, stack = [], [], "", []

    def end():
        if now:
            out.append((word, tuple(now)))
            now.clear()
    for k, t in enumerate(tokens):
        low, query = t.lower(), not stack or stack[-1] is not None
        if t == "(":
            inner = k + 1 < len(tokens) and tokens[k + 1].lower() in ("select", "with")
            now.append(t)
            if inner:
                end()
            stack.append(word if inner else None)
        elif t == ")":
            was = stack.pop() if stack else None
            if was is not None:
                end()
                word = was
            now.append(t)
        elif t == "," and query:
            end()
        elif low in STARTS and query and not (low in ("left", "right") and k + 1 < len(tokens) and tokens[k + 1] == "("):
            end()
            word = low
        else:
            now.append(t)
    end()
    return out


def _reads(tokens: tuple) -> tuple:
    """(the names a piece reads, the name it gives)."""
    name = ""
    if len(tokens) > 2 and tokens[-2].lower() == "as":
        tokens, name = tokens[:-2], tokens[-1]
    return {n.lower() for t in tokens if t[:1] != "'" for n in ([t.strip('"`')] if t[:1] in '"`' else re.findall(r"[A-Za-z_]\w*", t))}, name.strip('"`').lower()


def touches(before: str, after: str, columns) -> bool:
    """Does what differs between two versions of a model read one of ``columns``, or decide which rows are kept?"""
    old, new = pieces(before), pieces(after)
    names, grown = {str(c).lower() for c in columns}, True
    while grown:
        grown = False
        for _, toks in {*old, *new}:
            read, gives = _reads(toks)
            if gives and gives not in names and read & names:
                names.add(gives)
                grown = True
    a, b = Counter(old), Counter(new)
    for word, toks in {*(a - b), *(b - a)}:
        if word in KEEPS_ROWS or (word == "from" and (word, toks) not in a) or (word == "select" and toks[0].lower() == "distinct"):
            return True
        if _reads(toks)[0] & names:
            return True
    return False
