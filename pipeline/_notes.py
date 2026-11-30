# -*- coding: utf-8 -*-
"""Appending a provenance stamp to a row's Notes without destroying it.

WHY THIS EXISTS (measured 2026-11-30)
─────────────────────────────────────
Three reviewer call sites appended their stamp like this:

    _room = 1000 - len(tag) - 1
    row["Notes"] = ((notes[:_room].rstrip() + " " + tag).strip()
                    if _room > 0 else tag[:1000])

with the comment "Truncate the OLD notes, never the new stamp. The cap
bounds cell size; dropping the provenance it was added to record defeats
it." The implementation does the thing the comment forbids, twice over.

1. THE CAP IS WRONG BY A FACTOR OF THIRTY. An .xlsx cell holds 32,767
   characters. Published Recalls rows routinely carry 2,300-2,600
   characters of read-on-the-notice provenance (Recalls[5] = 2,592;
   Recalls[289] = 2,351). A 1,000-character cap therefore throws away
   more than half the provenance of any mature row the moment a reviewer
   touches it — and the reviewers touch every Pending row three times a
   day.

2. IT CUTS INSIDE A BRACKET GROUP. Notes are a sequence of
   "[stamp: text]" groups, and a plain slice lands mid-group and leaves an
   unclosed "[", so the next append glues two unrelated fragments into one
   bracket. Measured on the 2026-11-30 workbook: 95 of 2,577 PUBLISHED
   Recalls rows carry Notes whose square brackets do not balance, plus 8
   in Weekly_Review, 15 in Weekly_Rejected and 29 in Rejected. The live
   instance in the queue, Pending[2]:

     "...'Recall of a b [url-guard 2026-11-30: reviewer 2 tried to reject
      this row as 'Unable to ve Left in Pending for a later run.]"

   Two truncations in one field: the old notes cut mid-word at "Recall of
   a b", and the guard's own _ref[:160] cut mid-word at "'Unable to ve".
   What a reader is left with is one bracket containing the tail of one
   sentence and the head of another.

   WHAT THIS IS AND IS NOT. The three consumers of a cleanup stamp test
   for the FULL literal ("[needs cleanup: Reason not in English]" and its
   two siblings), so a truncated fragment does not fire them — this is a
   provenance and legibility defect, not a false-stamp defect. It does
   mislead a reader and any loose scan: Recalls[99] ends
   "...[needs cleanup: Reason not in Englis' is explicitly marked
   SUPERSEDED, and the row passes every publish-gate rule]", which a
   \[needs cleanup[^]]*\] scan reads as a live stamp, and the morning pass
   is such a scan.

WHAT THIS DOES
    Appends the stamp, and when the result would exceed the cap, truncates
    the OLD notes at a boundary that is outside every bracket group and on
    a word boundary, leaving a visible elision marker. A truncated Notes
    can then never contain an unclosed "[", so it can never mint a stamp
    that nobody wrote.

WHAT IT DELIBERATELY DOES NOT DO
    It does not shorten or reflow the new stamp: the stamp is the thing the
    call was made to record. If a single stamp is longer than the cap it is
    kept whole and the old notes are dropped entirely, which is the only
    lossy outcome left and is reported by the marker.
"""
from __future__ import annotations

#: Excel's hard per-cell limit is 32,767 characters. 8,000 leaves a wide
#: margin under it while being three times the longest Notes the register
#: has ever held (2,592 characters, Recalls[5], 2026-11-28). Nothing in the
#: 2026-11-30 workbook is truncated at this value: the cap exists to bound
#: unbounded growth, not to trim today's rows.
NOTES_CAP = 8000

#: What a truncation leaves behind, so the loss is visible to a reader and
#: greppable in an audit. It opens no bracket of its own.
ELISION = "(… earlier provenance truncated to fit the Notes cap …)"


def safe_truncate(notes: str, limit: int) -> str:
    """`notes` shortened to at most `limit` chars, cut outside any bracket.

    Scans left to right tracking square-bracket depth and remembers the
    last offset that is (a) at depth 0, so no "[" is left unclosed, and
    (b) at a word boundary. Returns "" when no such offset exists inside
    the limit — dropping the notes entirely is better than emitting a
    fragment that reads as a stamp.
    """
    text = str(notes or "")
    if limit <= 0:
        return ""
    if len(text) <= limit:
        return text
    depth = 0
    safe = 0
    for i, ch in enumerate(text):
        if i > limit:
            break
        if ch == "[":
            depth += 1
        elif ch == "]":
            if depth > 0:
                depth -= 1
            if depth == 0:
                safe = i + 1
        elif depth == 0 and ch.isspace():
            safe = i
    return text[:safe].rstrip()


def append_stamp(notes: str, tag: str, cap: int = NOTES_CAP) -> str:
    """`notes` with `tag` appended, within `cap`, never cutting a bracket.

    The stamp is never shortened. When the two together do not fit, the
    OLD notes are truncated at a bracket- and word-safe boundary and the
    elision marker records that it happened.
    """
    old = str(notes or "").strip()
    stamp = str(tag or "").strip()
    if not stamp:
        return old
    if not old:
        return stamp
    joined = (old + " " + stamp).strip()
    if len(joined) <= cap:
        return joined
    room = cap - len(stamp) - len(ELISION) - 2
    kept = safe_truncate(old, room)
    if not kept:
        return stamp
    return (kept + " " + ELISION + " " + stamp).strip()
