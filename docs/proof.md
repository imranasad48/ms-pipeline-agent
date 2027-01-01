# The test of a change

Every change the agent proposes is tried in the test area. The trial is evidence for the person who decides; it never ends in
silence. There are three outcomes (`healing/judge.py`). None of them says that a change is right for the business.

| Outcome | When | What a person can do |
| --- | --- | --- |
| Tested (`READY_FOR_APPROVAL`) | Every table that reads the source builds and loads all the files with it, what failed passes, and what differs is what the change declares. | Approve with one click, or reject. |
| Tried (`TRIED_NOT_PROVEN`) | All the files load with the change, and there is an objection: the trial could not show the fault, or a rule of the test objects. | See the exact objection and every table that reads the source before and after. Approve it in the Engineer view by typing `approve all the same` (or `pa heal apply <id> --tried "approve all the same"`), which is recorded; send it back in other words; or reject it. |
| Failed (`FAILED_VALIDATION`) | It does not build or load with every table that reads the source, or it breaks a rule no approval can lift. | Read the reason; send it back in other words. It can never be approved. |

No objection is: another order of the columns; cells that could not be read, seen for the first time because the file can be read now
(the page says how many); and what the owner answered to the finding (how a value is to be read, that a key is taken away, that a
column may be empty). When the owner answered that unusual values are to stay as delivered, the finding is still there after the
change, and is meant to be: the agent quotes their words (`stays` in `decision.json`), they must be words of that answer, and it does
not hold for a change that says it takes rows out or alters values.

## What it costs

Beside the change its page says what it does to the tables (`healing/consequences.py`, `consequences.json`): rows gone, come and
changed, in which columns, totals before and after, and for a rule that sets rows aside how many rows of which files with which
amounts. When such rows are counted by a total, a chart or an alert, that is said first. The same rule is held against every file
that comes while the change waits.

## The second look

Another run of the agent (`healing/reviewer.py`) is given the change without its author's remarks, how its test went, what it costs,
the finding and the owner's words, and not the diagnosis. It can only read, and writes a note for the owner: the cost, and the reasons
against the change if it sees any. It decides nothing. When it does not come, the page says so.

## Approving

An approval stands on the test that was shown while the files of the change, the contracts, the delivered files and the day are the
same (`healing/asbefore.py`). Otherwise every table is loaded once more first; the page says so and shows how it ended. A change that
then does not pass is not installed, is worked out again, and is not offered again as it was. The agent reads which changes for the
same finding were refused, and why (`case/refused.json`); one the owner refused says so on its page when it comes again.

## What a trial is made of

1. **The files of the finding**, with the pipeline as it is, with the change, and with the pipeline as it is without those files.
2. **The table as it is, plus the new files.** When the files alone show nothing, the table is loaded without them and they are then
   added, the way every load in use adds a delivery. What fails there has to pass with the change (`added:` in the record).
3. **A check for what a person reports.** Where no check had failed, the agent first writes the person's statement as a check of the
   table. The system puts that check alone into the pipeline as it is and loads all the files: there it must fail. With the change it
   must pass. It stays in the contract, so the same problem cannot come back unseen (`shown:` in the record).
4. **All the files**, loaded with the change and compared with the table in use, for every table that reads the source.

## A new or replaced table

It is loaded without its newest delivery, and that delivery is then added to it (`generation/onemore.py`). A table that loads once
and not again is refused, and the reason says so. Where the sources have no second delivery yet, or without the newest one the
history does not load, everything is loaded at once and the report says that nothing could be added.

## What the agent says

`decision.json` of a repair and `notes.json` of a new table may hold `decisions` (what only the owner can decide) and `warnings` (what
no check can show). Both are shown word for word: on the review page, on the page of the finding whatever became of it, on the page of
the build and on the page of the table.

The notes of a table describe it as it is. They may also hold `boundaries`: where the calculation divides time (the day a week
begins on, the months of a season), one sentence for each line that was drawn; the self-test of a new table asks for them
when a model does that. A repair reads the notes in `case/notes.json` and hands in `agent_out/notes.json` when a sentence is no
longer true after its change; they take over when the change is approved (`state/notes/<table>.json`). A change approved without
them is named beside the notes, with its date.

## When a build fails twice for one reason

A build is tried a second time by itself. It is not when another table of the same source already stopped for that reason, nor
when the person's "Try again" ends as the try before it did. Two tries that stop for one reason say so.

## Comparing a column that changed its type

Values of another type are held against each other as what they say: 12, 12.0 and "12" are one, "0012" is another. So a key that
changes its type still names the same rows, and the page says "with the same values" where only the type changed.
