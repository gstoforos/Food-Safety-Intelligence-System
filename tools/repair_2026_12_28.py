# -*- coding: utf-8 -*-
"""Morning fix pass 2026-12-28 — three Pending rows, no row leaves Recalls.

A. BLV (CH) / recallswiss notice 1225, "Cinnamon Powder der Marke TRS",
   lead above the legal maximum. ARCHIVED as a duplicate. The same recall
   is already PUBLISHED in Recalls at admin.ch/newnsb/Jkelbg0yBRXO (Barkat
   Cash & Carry GmbH, TRS, Zimtpulver 100 g, lot 2026030, MHD 31.03.2029,
   Pathogen "Lead (heavy metal)"), added by the morning fix pass of
   2026-12-27 — whose own Notes record that "the recall is also carried on
   the FSVO recall register as recallswiss notice 1225". Yesterday's pass
   published from blv.admin.ch and left the recallswiss twin in Pending.
   The two URLs are different hosts with different id schemes (a BLV
   message id and an FSVO recall number), so no URL normalisation joins
   them and merge_master's dedup cannot see the pair; the recallswiss
   fragment branch in _normalize_url_for_dedup is correct and untouched.
   Cost of leaving it: reviewer 1 tried to reject this row SEVEN times
   between 2026-12-25 and 2026-12-28 as "heavy metals, not a microbial
   pathogen", and _url_guard.reject_refusal refused every one of them —
   correctly, heavy metals are in scope — while the offline enricher could
   not fill Pathogen ("no hazard term in the row's own text": the hazard is
   the German "Blei-Gehalt"). A row that cannot be published and cannot be
   rejected is re-read by three agents every day.

B. "FDA (via Google News)", Date 2026-12-21, Company empty, Product AND
   Reason both the Google News item title "Packaged Salad Recalled Over
   Listeria Risk—Check Your Fridge - Martha Stewart". ARCHIVED. Read on the
   row's own FDA URL today (fda.gov/safety/recalls-market-withdrawals-
   safety-alerts/ready-pac-foods-inc-recalls-four-salad-kits-due-possible-
   health-risk-listeria-monocytogenes): it is the READY PAC FOODS, INC.
   (Irwindale, Calif.) recall of four salad kits — Marketside Southwest
   Chopped Kit 10.3 oz, Marketside Bacon Ranch Crunch Kit 9.8 oz, Ready Pac
   Bistro Fresh Mex Chopped Kit 10.5 oz, Ready Pac Bistro Queso Crunch
   Salad Kit 24 oz — with use-by dates from 12/27/2023 to 2/19/2024,
   secondary to the Rizo-Lopez Foods cheese recall, published 8 February
   2024. That is not the recall the headline describes and it is two years
   outside the 24-hour window. The recall the headline DOES describe —
   organicgirl Baby Spring Mix 16 oz, Listeria monocytogenes, from a
   Washington State Department of Agriculture sample — has been published
   in Recalls since 2026-12-19 under its own FDA URL
   (organicgirl-recalls-limited...). Nothing is missing from the register.

C. Ministero della Salute (IT), Cucina Nostrana Srl Unipersonale, sardines
   in tomato sauce, Date 2026-12-17, scraped today. Pathogen read
   "Istamina exceeding limit" and Reason "Istamina levels exceeded the
   regulatory limits in the product." — the Italian hazard noun left in
   both. The publish gate blocked it on the Pathogen ("matches no word any
   subscriber alert can reach"), which is right: tools/alert_vocab.py keys
   this hazard as "Histamine / scombrotoxin" and the register publishes
   that spelling on 31 rows. Translated to the register's own spelling,
   originals kept in Notes. Nothing is added: the ministry PDF is behind a
   JavaScript validation screen from this sandbox and was NOT read, so the
   row says exactly what it already said, in English.

NOT changed, and why: the fourth Pending row — Ifex Group Srl, "Capon
magro", Reason "Incorrect expiration date", Pathogen empty, also scraped
today. As written the ground is a date-marking error, which is labelling
and out of scope; but an incorrect expiry date on a chilled ready-to-eat
seafood salad can be a safety matter, the ministry PDF could not be read
from this sandbox, and a row is not rejected on a notice nobody read. Left
in Pending for reviewer 2. Operator's call.

Idempotent: every edit is keyed on the row's URL and skipped once applied.
"""
from __future__ import annotations

import re
import sys
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
STAMP = "morning fix 2026-12-28"

SWISS = "recallswiss.admin.ch/customer-access/#recalls/1225"
READYPAC = "ready-pac-foods-inc-recalls-four-salad-kits"
SARDINES = "sarde%20veneziana%20porz%20cn"

ARCHIVE_REASON = {
    SWISS: (
        "[%s] DUPLICATE of a row already PUBLISHED in Recalls. The FSVO "
        "recall register carries this recall as recallswiss notice 1225; the "
        "same recall is published from BLV's own public warning at "
        "blv.admin.ch/de/newnsb/Jkelbg0yBRXO (Barkat Cash & Carry GmbH, TRS "
        "Zimtpulver 100 g, lot 2026030, MHD 31.03.2029, lead above the legal "
        "maximum), added 2026-12-27. The hazard is IN SCOPE and is published "
        "there as \"Lead (heavy metal)\" — this row is archived as the second "
        "address of one recall, not as an out-of-scope hazard. The two hosts "
        "use different id schemes, so merge_master's URL dedup cannot pair "
        "them. Reviewer 1 attempted rejection on 2026-12-25, twice on "
        "2026-12-26, three times on 2026-12-27 and once on 2026-12-28, each "
        "time on the ground that lead is not a microbial pathogen, and "
        "_url_guard.reject_refusal correctly refused all seven." % STAMP),
    READYPAC: (
        "[%s] The URL resolves to a DIFFERENT RECALL, two years outside the "
        "window. Read on the row's own FDA page today: Ready Pac Foods, Inc. "
        "(Irwindale, Calif.), four salad kits (Marketside Southwest Chopped "
        "Kit 10.3 oz; Marketside Bacon Ranch Crunch Kit 9.8 oz; Ready Pac "
        "Bistro Fresh Mex Chopped Kit 10.5 oz; Ready Pac Bistro Queso Crunch "
        "Salad Kit 24 oz), use-by 12/27/2023 to 2/19/2024, secondary to the "
        "Rizo-Lopez Foods cheese recall, published 8 February 2024. The row's "
        "Product and Reason are both the Google News item title \"Packaged "
        "Salad Recalled Over Listeria Risk—Check Your Fridge - Martha "
        "Stewart\", and the recall that title describes — organicgirl Baby "
        "Spring Mix 16 oz, Listeria monocytogenes, WSDA sample — is PUBLISHED "
        "in Recalls at 2026-12-19 under fda.gov/.../organicgirl-recalls-"
        "limited. Reviewer 1 rejected this row on 2026-12-25 and 2026-12-26 "
        "as \"No official regulator URL found\"; reject_refusal refused both "
        "because FDA is an authority host, and the 2026-09-25 livelock "
        "escalation then advanced the row to pending_gap_v2. Pinned by "
        "tests/test_morning_fix_2026_12_28.py." % STAMP),
}

TRANSLATE = {
    "Pathogen": ("Istamina exceeding limit", "Histamine / scombrotoxin"),
    "Reason": ("Istamina levels exceeded the regulatory limits in the product.",
               "Histamine levels exceeded the regulatory limits in the product."),
}


def _k(u) -> str:
    return str(u or "").strip().lower()


def _append_note(notes: str, text: str) -> str:
    notes = str(notes or "").strip()
    if text in notes:
        return notes
    return (notes + " " + text).strip() if notes else text


def main() -> int:
    import openpyxl

    wb = openpyxl.load_workbook(XLSX)
    pend, rej = wb["Pending"], wb["Rejected"]
    ph = [c.value for c in pend[1]]
    rh = [c.value for c in rej[1]]

    already = {_k(rej.cell(r, rh.index("URL") + 1).value)
               for r in range(2, rej.max_row + 1)}

    moved = fixed = 0
    for r in range(pend.max_row, 1, -1):
        url = _k(pend.cell(r, ph.index("URL") + 1).value)
        if not url:
            continue

        key = next((k for k in ARCHIVE_REASON if k in url), None)
        if key:
            row = {k: pend.cell(r, i + 1).value for i, k in enumerate(ph)}
            if url not in already:
                row["Status"] = "rejected"
                row["RejectedBy"] = STAMP
                row["RejectedAt"] = date.today().isoformat()
                row["RejectReason"] = ARCHIVE_REASON[key]
                rej.append([row.get(k) for k in rh])
                already.add(url)
            pend.delete_rows(r)
            moved += 1
            print("  Pending:%d archived -> Rejected (%s)" % (r, key[:38]))
            continue

        if SARDINES in url:
            notes = str(pend.cell(r, ph.index("Notes") + 1).value or "")
            did = False
            for field, (old, new) in TRANSLATE.items():
                col = ph.index(field) + 1
                cur = str(pend.cell(r, col).value or "").strip()
                if cur == old:
                    pend.cell(r, col).value = new
                    notes = _append_note(
                        notes, '[original %s (it): "%s"]' % (field.lower(), old))
                    did = True
            if did:
                notes = _append_note(notes, (
                    '[%s: the Italian hazard noun "istamina" was left in both '
                    'Pathogen and Reason, so the publish gate could reach no '
                    'subscriber alert word for the row. Translated to the '
                    'spelling tools/alert_vocab.py keys and the register '
                    'publishes on 31 rows. The ministry PDF is behind a '
                    'JavaScript validation screen from this sandbox and was '
                    'NOT read: no lot, weight, date or limit is added, and '
                    'the row states only what it already stated.]' % STAMP))
                pend.cell(r, ph.index("Notes") + 1).value = notes
                fixed += 1
                print("  Pending:%d Istamina -> Histamine / scombrotoxin" % r)

    wb.save(XLSX)
    wb.close()
    print("repair_2026_12_28: archived=%d translated=%d" % (moved, fixed))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
