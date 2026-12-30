# What every kind of check promises

A kind of finding exists only as an entry of `KINDS` in `pipeline_agent/detection/kinds.py`; the test
`tests/ac/test_s3_promises.py` fails when a kind lacks a part. Every entry says

* **what it needs**, and **whether it can run** for a source, with the reason when it cannot;
* **what it expects and where that comes from**: the contract, the history, an answer, an approved change;
* **how it takes "this is fine"**: what the answer covers (`bound`), whether a later file lies inside it (`covers`),
  and the sentence the Rules page shows (`says`). An answer never covers more than was seen;
* **what it expects after an approved change**: `expected` (what the change was made for is not reported again),
  `contract` (the contract says it from then on) or `unchanged`;
* for the kinds no answer can make right (the system's own work): why, and when such a finding is over.

| kinds | what an answer covers |
|---|---|
| rows, empty values, usual ranges, repeated rows, padding | the limit reaches as far as the accepted delivery |
| references, allowed lists, spellings, typing mistakes | the named values; a person can tick which of them |
| type of a column | the kinds of value seen; for text, how it is written |
| layout | the layout of that file |
| new, missing, renamed column | that column |
| repeated keys, unreadable lines, records out of order | the share seen |
| late files | the hours seen |
| a missing, broken or cut file | that one file |
| repeated content | that content, until it changes |
| a source that is silent | the silence after that file, until another comes |
| dates outside the period, gaps, stuck values | the distance, the length seen |
| a check that cannot run | that reason and those checks |
| steps of time that are missing | the share of steps seen |
| a changed mix of values | that mix |
| a figure a table works out | up to the size seen |

Answers are lines in `<workspace>/policy/normal.jsonl` (`pipeline_agent/normal.py`), hold from the period they were
given for, and can be taken back on the Rules page. Who can give one:

* **a person**, for every kind: by closing the finding with a note, or with "This is fine from now on" on a closed one;
* **an approved fix**, for the layout, type and spelling it was made for; taken back when the change does not hold;
* **the system** ("nothing to change"), only for limits, the type of a column and spellings. For every other kind its
  explanation is kept: the same in the next delivery is told and closed with it, without another agent run, until a
  person says that it is fine.

A day on which a file does not come is a matter of the source's schedule, not of an answer: the answer covers that
file, and a new rhythm is a change of the contract.
