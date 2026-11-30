# -*- coding: utf-8 -*-
"""Morning fix pass 2026-11-30 — data half.

THREE EDITS, each the data side of a code defect fixed the same morning.

1. PENDING HELD TWO ROWS FOR ONE fsai.ie URL (Pending[2], Pending[3]).
   Reviewer 2 indexes the queue url_to_idx[url] = i, one slot per URL, so
   the earlier copy was invisible to it — it could not be corrected,
   promoted or refused, while reviewer 3 held it and the offline promoter
   reported it every morning.  tests/test_pending_holds_one_row_per_url.py
   was RED on main because of it.

   BOTH COPIES ARE ARCHIVED, not one. The recall is ALREADY PUBLISHED:
   Recalls[123], FSA (UK) alert FSA-PRIN-53-2026 of 2026-11-18, "Card
   Factory recalls Red and White Candy Canes because they may contain
   pieces of metal", Company and Brand "Card Factory", Pathogen "Pieces Of
   Metal".  The FSAI notice is the Irish regulator's notice of the same
   Card Factory recall, and this pipeline has already ruled on it twice:
   the daily-global review archived it on 2026-11-22 as "DUPLICATE of the
   published FSA PRIN-53-2026 row" (Rejected[4167]) and the
   repromotion-guard archived it again (Weekly_Rejected[962]).  Publishing
   it now would double-count one recall in the weekly and monthly totals
   and would reverse a recorded editorial decision on this pass's own
   initiative.  So it is archived with that decision named, which leaves it
   re-promotable by hand if George judges the Irish notice worth its own
   row.

   The 2026-11-29 pass's note on these rows — "THE NOTICE NAMES NO
   RECALLING FIRM AND NONE IS INVENTED" — is not contradicted here. The
   firm on the published row comes from the FSA notice, not the FSAI one.

2. THE DDGS GAP-FINDER RE-MINTED A SPLIT AGENCY HEADLINE (Pending[4]).
       Company = Brand = 'Specialist toddler milk'   (a FOOD, not a firm)
       Product          = 'due to the presence of ...'
       Date             = empty
   The recall behind it is ALREADY PUBLISHED as Recalls[7] — Nestlé New
   Zealand Limited, Alfamino Junior 1+ Years (Unflavoured) 400 g tin, batch
   53440017Y1, cereulide, 2026-11-27 — repaired by hand by the 2026-11-28
   pass from a row of exactly this shape.  The extractor was not fixed
   then, so it minted the row again at 2026-11-30T00:11:43Z from MPI's
   media-release URL while the published row carries MPI's per-recall URL.
   Fixed in pipeline/gap_finder_tavily.py today ("due" was in no list in
   _FUNCTION_WORD_PRODUCT) and pinned by
   tests/test_morning_fix_2026_11_30.py.  The row is archived as the
   duplicate it is; tests/test_an_agency_headline_is_not_a_firm_and_a_food
   was RED on main because of it.

3. A TRUNCATION ARTEFACT IN Recalls[99] IS DE-BRACKETED.  Its Notes quote
   an archive row's text, and inside that quotation sits
   "[needs cleanup: Reason not in Englis" — a sentence the old 1,000-char
   Notes slice cut mid-word, leaving an unclosed "[".  Any scan of the
   shape \\[needs cleanup[^]]*\\] reads it as a live cleanup stamp, and the
   morning pass is such a scan.  The quoted words are kept verbatim; only
   the brackets around the fragment become parentheses, so the quotation
   can no longer be mistaken for a stamp.  Not one data field changes.
   The writer that produced it is fixed in pipeline/_notes.py today.

4. CFIA RA-83022 IS QUEUED through tools/add_manual_row.py from
   tools/rows_2026_11_30.json — the wrongly-rejected Cold Grind turmeric
   recall; see that file's Notes for what was read where.

5. FOUR JAPANESE RECALLS PUBLISHED TODAY ARE QUEUED from the same file.
   The CAA food database carried five notices with keisaibi 2026/11/30 —
   rcl 36209 to 36213 — while the register's newest CAA (JP) row was rcl
   36201 of 2026-11-26.  Four are in scope and are taken: an unapproved
   additive (TBHQ), a pest (rice weevil), E. coli over Japan's raw-oyster
   standard, and foreign material (vinyl).  rcl 36211 is a best-before
   misprint, which is labelling, and is NOT taken.  Each row's Notes carry
   the detail page's own Japanese verbatim, the taio-kaishibi, the RCL
   reference, and why each romanisation is what it is.  --override-terminal
   below is for RA-83022 only; none of the four CAA URLs appears in any
   sheet, so no archived verdict exists for the flag to override.

Archives are append-only: nothing is deleted anywhere below. Pending is a
queue, so a row leaving it is written into Rejected in the same pass.
"""
from __future__ import annotations

import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
JSON = ROOT / "docs" / "data" / "recalls.json"
ROWS_JSON = ROOT / "tools" / "rows_2026_11_30.json"

TODAY = "2026-11-30"

FSAI_URL = ("https://www.fsai.ie/news-and-alerts/food-alerts/"
            "recall-of-a-batch-of-card-factory-candy-canes")
MPI_URL = ("https://www.mpi.govt.nz/news/media-releases/"
           "specialist-toddler-milk-recalled-due-to-the-presence-of-cereulide")

FSAI_NOTE = (
    "[morning fix pass %s: ARCHIVED AS A DUPLICATE OF A PUBLISHED ROW. The "
    "recall is in Recalls as FSA (UK) alert FSA-PRIN-53-2026 of 2026-11-18, "
    "'Card Factory recalls Red and White Candy Canes because they may "
    "contain pieces of metal', Company and Brand 'Card Factory', Pathogen "
    "'Pieces Of Metal'. This FSAI (IE) notice is the Irish regulator's "
    "notice of the same Card Factory recall. This pipeline has already "
    "ruled on it twice: the daily-global review archived it on 2026-11-22 "
    "as 'DUPLICATE of the published FSA PRIN-53-2026 row' and the "
    "repromotion-guard archived it again. Publishing it would double-count "
    "one recall in the weekly and monthly totals, so the earlier decision "
    "stands and is named here rather than reversed. Two copies of this row "
    "were in Pending, differing only in Company — fsai.ie is keyed on "
    "CONTENT, which includes Company, so filling the firm minted a second "
    "identity and reviewer 2 could see only one of them. Both copies are "
    "archived. Re-promotable by hand if the Irish notice is judged to "
    "warrant its own row.]" % TODAY)

MPI_NOTE = (
    "[morning fix pass %s: ARCHIVED AS A DUPLICATE OF A PUBLISHED ROW AND AS "
    "A SPLIT-HEADLINE EXTRACTION ARTEFACT. The recall is in Recalls dated "
    "2026-11-27 — Nestle New Zealand Limited, 'Nestle brand Alfamino Junior "
    "1+ Years (Unflavoured), 400 g tin, batch 53440017Y1, use-by "
    "10.12.2027', Pathogen 'Cereulide (B. cereus toxin)', on MPI's own "
    "per-recall URL under /food-safety-home/food-recalls-and-complaints/"
    "recalled-food-products/. This row carries MPI's media-release URL for "
    "the same recall, so neither the URL key nor the content key could "
    "match it against the published row. Its fields are an agency headline "
    "cut at the word 'recalled': Company and Brand read 'Specialist toddler "
    "milk', which is a food and not a firm, Product reads 'due to the "
    "presence of ...', and Date is empty. The 2026-11-28 pass repaired a "
    "row of exactly this shape into the published row; the extractor was "
    "not fixed then and minted it again at 2026-11-30T00:11:43Z. Fixed "
    "today in pipeline/gap_finder_tavily.py. NO FIELD IS CORRECTED HERE: "
    "the recall is already published and this copy is archived as it "
    "stands.]" % TODAY)

#: The exact corrupted fragment in Recalls[99], and its de-bracketed form.
#: Word for word the same text; only the two brackets change, plus an
#: ellipsis marking the cut the old writer made mid-word.
BAD_FRAGMENT = "[needs cleanup: Reason not in Englis"
FIXED_FRAGMENT = "(needs cleanup: Reason not in Englis…"


def _archive_pending(wb, url_keys, note_by_key, reason_by_key):
    """Move every Pending row whose normalised URL is in `url_keys` into
    Rejected, stamped. Returns (moved, [descriptions])."""
    from pipeline.merge_master import _normalize_url_for_dedup as _k
    from pipeline._notes import append_stamp

    pen = wb["Pending"]
    rej = wb["Rejected"]
    pen_h = [c.value for c in pen[1]]
    rej_h = [c.value for c in rej[1]]
    i_url = pen_h.index("URL")
    i_notes = pen_h.index("Notes")

    keep_rows, moved = [], []
    for r in range(2, pen.max_row + 1):
        vals = [pen.cell(r, c + 1).value for c in range(len(pen_h))]
        if all(v in (None, "") for v in vals):
            continue
        key = _k(str(vals[i_url] or ""))
        if key not in url_keys:
            keep_rows.append(vals)
            continue
        vals[i_notes] = append_stamp(str(vals[i_notes] or ""),
                                     note_by_key[key])
        moved.append((dict(zip(pen_h, vals)), reason_by_key[key]))

    # Append to Rejected, never overwrite
    for row, reason in moved:
        out = []
        for h in rej_h:
            if h == "Status":
                out.append("rejected")
            elif h == "RejectedBy":
                out.append("morning fix pass %s" % TODAY)
            elif h == "RejectedAt":
                out.append(TODAY)
            elif h in ("RejectReason", "RejectionReason"):
                out.append(reason)
            else:
                out.append(row.get(h, ""))
        rej.append(out)

    # Rewrite Pending with the survivors
    for r in range(pen.max_row, 1, -1):
        pen.delete_rows(r)
    for vals in keep_rows:
        pen.append(vals)
    return len(moved), [r for _, r in moved]


def main() -> int:
    import openpyxl
    from pipeline.merge_master import _normalize_url_for_dedup as _k

    wb = openpyxl.load_workbook(XLSX)

    # ── 1 + 2: archive the duplicate queued rows ─────────────────────────
    k_fsai, k_mpi = _k(FSAI_URL), _k(MPI_URL)
    moved, reasons = _archive_pending(
        wb,
        {k_fsai, k_mpi},
        {k_fsai: FSAI_NOTE, k_mpi: MPI_NOTE},
        {k_fsai: ("morning fix pass %s: archived — DUPLICATE of the "
                  "published FSA-PRIN-53-2026 row (2026-11-18, Card "
                  "Factory Red and White Candy Canes, pieces of metal); "
                  "consistent with the daily-global review of 2026-11-22 "
                  "and the repromotion-guard" % TODAY),
         k_mpi: ("morning fix pass %s: archived — DUPLICATE of the "
                 "published MPI row of 2026-11-27 (Nestle New Zealand "
                 "Limited, Alfamino Junior 1+ Years, cereulide) reached "
                 "at MPI's per-recall URL; this copy is a split agency "
                 "headline with no Date" % TODAY)})
    print("PENDING_ARCHIVED=%d" % moved)
    for r in reasons:
        print("   - %s" % r[:120])

    # ── 3: de-bracket the truncation artefact ────────────────────────────
    patched = 0
    for name in wb.sheetnames:
        ws = wb[name]
        hdr = [c.value for c in ws[1]]
        if "Notes" not in hdr:
            continue
        col = hdr.index("Notes") + 1
        for r in range(2, ws.max_row + 1):
            cur = ws.cell(r, col).value
            if not isinstance(cur, str) or BAD_FRAGMENT not in cur:
                continue
            ws.cell(r, col).value = cur.replace(BAD_FRAGMENT, FIXED_FRAGMENT)
            patched += 1
            print("   de-bracketed truncation artefact: %s row %d"
                  % (name, r))
    print("NOTES_DEBRACKETED=%d" % patched)

    wb.save(XLSX)
    wb.close()

    # ── 4: queue the recovered CFIA recall ───────────────────────────────
    # --override-terminal, deliberately. The archives carry a permanent
    # verdict on this URL — "URL agent: Hazard is non-permitted color, not a
    # microbial pathogen" — and that verdict is the defect this pass is
    # fixing, not a decision to respect. Both CFIA notices were read in full
    # this morning (RA-83022 and the RA-78452 it links); what was read where
    # is written out field by field in tools/rows_2026_11_30.json.
    proc = subprocess.run(
        [sys.executable, str(ROOT / "tools" / "add_manual_row.py"),
         str(ROWS_JSON), "--override-terminal"],
        cwd=str(ROOT), capture_output=True, text=True)
    sys.stdout.write(proc.stdout)
    sys.stderr.write(proc.stderr)
    if proc.returncode != 0:
        raise SystemExit("add_manual_row exited %d" % proc.returncode)

    # Mark the archive copies of the queued URL as SUPERSEDED (append-only)
    import json as _json
    urls = {_k(r["URL"]) for r in
            _json.loads(ROWS_JSON.read_text(encoding="utf-8"))}
    wb = openpyxl.load_workbook(XLSX)
    sup = 0
    stamp = ("[SUPERSEDED morning fix pass %s — the recall at this URL is "
             "queued with fields read on CFIA RA-83022 today; this archive "
             "copy was discarded on a hazard-scope reason that is wrong for "
             "this register] " % TODAY)
    for name in ("Weekly_Rejected", "Rejected"):
        if name not in wb.sheetnames:
            continue
        ws = wb[name]
        hdr = [c.value for c in ws[1]]
        col = next((hdr.index(c) + 1
                    for c in ("RejectionReason", "RejectReason")
                    if c in hdr), None)
        if col is None or "URL" not in hdr:
            continue
        for r in range(2, ws.max_row + 1):
            if _k(str(ws.cell(r, hdr.index("URL") + 1).value or "")) not in urls:
                continue
            cur = str(ws.cell(r, col).value or "")
            if stamp.strip() in cur:
                continue
            ws.cell(r, col).value = stamp + cur
            if "Reviewed" in hdr:
                ws.cell(r, hdr.index("Reviewed") + 1).value = "SUPERSEDED"
            sup += 1
    wb.save(XLSX)
    wb.close()
    print("ARCHIVE_SUPERSEDED=%d" % sup)

    from pipeline.merge_master import mirror_json_from_xlsx
    print("recalls.json re-mirrored: %d rows"
          % mirror_json_from_xlsx(XLSX, JSON))
    return 0


if __name__ == "__main__":                              # pragma: no cover
    raise SystemExit(main())
