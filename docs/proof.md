# The proof of a change

Every change the agent proposes is tried in the test area. The trial is evidence for the person who decides; it never ends in
silence. There are three outcomes.

| Outcome | When | What a person can do |
| --- | --- | --- |
| Proven (`READY_FOR_APPROVAL`) | What was wrong is right with the change, and nothing that was right is worse. | Approve with one click, or reject. |
| Tried, not proven (`TRIED_NOT_PROVEN`) | All the files load with the change and every check of every table passes, but the trial could not show the fault, or a rule of the proof objects. | See the exact objection and every table that reads the source before and after. Approve it in the Engineer view by typing `approve without proof` (or `pa heal apply <id> --unproven "approve without proof"`), which is recorded; send it back in other words; or reject it. |
| Failed (`FAILED_VALIDATION`) | It does not build or load, or it breaks a rule no approval can lift. | Read the reason; send it back in other words. It can never be approved. |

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

## When a build fails twice for one reason

A build is tried a second time by itself. It is not when another table of the same source already stopped for that reason, nor
when the person's "Try again" ends as the try before it did. Two tries that stop for one reason say so.

## Comparing a column that changed its type

Values of another type are held against each other as what they say: 12, 12.0 and "12" are one, "0012" is another. So a key that
changes its type still names the same rows, and the page says "with the same values" where only the type changed.
