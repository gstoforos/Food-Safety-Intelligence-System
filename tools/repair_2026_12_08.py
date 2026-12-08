# -*- coding: utf-8 -*-
"""Morning fix pass 2026-12-08.

WHAT WAS WRONG
==============
1. THE ONE ROW PUBLISHED IN THE LAST 26 h WAS IN FRENCH, and eight tests
   were red on main because of it. RappelConso fiche 24313 (Aussitot Bon,
   Listeria monocytogenes, Tier 1) was promoted to Recalls by the OFFLINE
   promoter at 2026-12-08T04:27Z with BOTH cleanup stamps on it. That gate
   has no model, so it did what it is meant to do: publish the real recall
   and stamp it for this pass.

     Product  "pavés de saumon herbes & epices 220g"   (wholly French)
     Reason   "Detection of Listeria monocytogenes dans la matière
               première"                                (HALF-translated,
               the same shape as fiche 24197 on 2026-11-28)

   The fiche was read on rappel.conso.gouv.fr before a word was translated;
   everything written below is the fiche's own.

2. AN FDA IMPORT-ALERT PAGE WAS LIVE IN PENDING, for the second time.
   Product "16-138", Company "Import", Pathogen "Listeria monocytogenes",
   Tier 1, Date empty, URL accessdata.fda.gov/cms_ia/importalert_1185.html.
   The page was read today: heading "Import Alert 16-138", type DWPE,
   published 09/02/2026, "Various seafood products", a Red List of firms in
   Burma, Thailand and Vietnam, and NO Listeria anywhere on it. The hazard
   on the row is not on the page.

   The identical URL is ALREADY in Rejected, rejected by reviewer 1 as "The
   URL is for a general import alert on seafood products" — wording that
   matches no marker in merge_master._TERMINAL_REJECTION_MARKERS, so the
   verdict was retryable and a gap finder queued the URL again. The row held
   two tests red on main (test_a_product_name_is_not_a_reference_code and
   test_product_is_not_only_identifiers, both on Product "16-138").

   The SHAPE is fixed in code, not here: the cms_ia path and the bare IRES
   search root are now refused in all four copies of the generic-URL
   vocabulary (pipeline/_url_filters.py, merge_master._GENERIC_URL_PATTERNS,
   pipeline/_gap_finder_guards.py, review/url_validator.py), pinned by
   tests/test_morning_fix_2026_12_08.py. This script only archives the live
   row, with an operator verdict written in the machine shape
   _latest_operator_verdict() can read, so it is terminal and the URL cannot
   come back a third time.

3. FOUR DECEMBER 7 FRENCH RECALLS WERE IN NONE OF THE FIVE SHEETS. Queued
   through tools/add_manual_row.py from tools/manual_rows_2026_12_08.json,
   which carries the per-fiche reading. Fiches 24289, 24291, 24292, 24302.

NO ROW LEAVES Recalls and no archive verdict is rewritten. The Weekly_Rejected
row for fiche 24304 is deliberately NOT annotated: any text containing
"morning fix" makes an archived rejection TERMINAL through
merge_master._is_human_rejection, which would kill the live Pending copy of a
row whose scope is George's decision. That one is reported, not touched.
"""
from __future__ import annotations

import sys
from pathlib import Path
from typing import Dict

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
JSON = ROOT / "docs" / "data" / "recalls.json"
ROWS_JSON = ROOT / "tools" / "manual_rows_2026_12_08.json"

STAMPS = ("[needs cleanup: Product not in English]",
          "[needs cleanup: Reason not in English]")

# ── 1. fiche 24313 ────────────────────────────────────────────────────────
FICHE = "24313"
FR_PRODUCT_MARK = "pav"          # the row is found by URL; this only reports
EN_PRODUCT = ("Salmon steaks with herbs and spices, 220 g "
              "(Pavés de Saumon Herbes & Epices 220g); GTIN "
              "3701565401093; lots 4146-26328 (use-by 10/12/2026) and "
              "4146-26330 (use-by 12/12/2026)")
EN_REASON = "Detection of Listeria monocytogenes in the raw material."
FR_REASON_TAIL = "dans la matière première"
NOTE_24313 = (
    "[morning fix 2026-12-08: Product and Reason put into English from the "
    "fiche itself, read today at https://rappel.conso.gouv.fr/fiche-rappel/"
    "24313/interne. Printed on that page: 'Fiche réf. 2026-12-0085 • "
    "Version 1', date '07/12/2026', Catégorie 'Alimentation', "
    "Sous-catégorie 'Produits de la pêche et d'aquaculture', H1 "
    "'Pavés de Saumon Herbes & Epices 220g', 'Nom de la marque: "
    "Aussitôt Bon', 'Origine de la fiche: TAKE EAT EASY TAKE EAT EASY', "
    "'Noms des modèles ou références: Pavés de Saumon "
    "Herbes & Epices 220g', GTIN '3701565401093', lot '4146-26328' with DLC "
    "'10/12/2026' and lot '4146-26330' with DLC '12/12/2026', "
    "commercialisation 'du 26/11/2026 au 07/12/2026', Motif 'Détection "
    "de Listeria monocytogenes dans la matière première', Risques "
    "'Listeria monocytogenes (agent responsable de la listériose)', "
    "Nature juridique 'Volontaire (sans arrêté préfectoral)', "
    "Zone 'France entière', Distributeurs 'Grand frais / Fresh / Mon "
    "marché', 'Produit à conserver au réfrigérateur'. The "
    "GTIN, the two lots and the two use-by dates are the fiche's own; nothing "
    "else is added. The fiche's 'Origine de la fiche' is TAKE EAT EASY, so "
    "the firm behind this recall is Take Eat Easy and 'Aussitôt Bon' is "
    "the BRAND; Company is left as published rather than rewritten, and the "
    "firm name is recorded here. Cleanup stamps removed.]")

# ── 2. the FDA import alert ───────────────────────────────────────────────
IA_URL_MARK = "cms_ia/importalert_1185"
IA_VERDICT = (
    "operator review 2026-12-08: REJECTED — not a recall notice — "
    "https://www.accessdata.fda.gov/cms_ia/importalert_1185.html was read on "
    "2026-12-08. It is FDA Import Alert 16-138, a standing Detention Without "
    "Physical Examination instruction published 09/02/2026 covering 'Various "
    "seafood products' from a Red List of firms in Burma, Thailand and "
    "Vietnam. It names no recalled product, no lot, no date and no Listeria "
    "— the row's Pathogen 'Listeria monocytogenes' and Tier 1 are not on "
    "the page, and its Product '16-138' is the alert number. Reviewer 1 had "
    "already rejected this same URL once ('The URL is for a general import "
    "alert on seafood products'); that wording is not terminal, so a gap "
    "finder re-queued it. The shape is now refused in all four copies of the "
    "generic-URL vocabulary (morning fix 2026-12-08). R3: an import alert is "
    "not the regulator's own per-recall URL.")
IA_NOTE = (
    " [archived by the morning fix pass 2026-12-08 after reading the page; "
    "see tools/repair_2026_12_08.py and tests/test_morning_fix_2026_12_08.py]")

# ── 3. the two Swiss chlorpyrifos rows ────────────────────────────────────
#
# Both sat in Pending with Pathogen EMPTY and the publish gate refusing them
# for it, while their own Notes carry the FSVO title that names the
# substance. The enricher's RULES table knew the word "pesticid" and not the
# substance name; that is fixed in pipeline/enrich_pending_offline.py and the
# enricher is run from this script so the fill is the module's own work.
#
# Their Product and Reason are put into English FIRST, from the FSVO title
# already on the row, so they do not publish in German the moment the
# promoter runs and pick up a fresh cleanup stamp. No page is fetched: the
# recallswiss notices are hash-routed and unreadable to this pass, and
# nothing is written that is not in the row's own title.
SWISS = {
    "1210": (
        "Happy Harvest Express, variety: bulgur & quinoa, 250 g",
        "Recalled over residues of chlorpyrifos.",
        "ALDI SUISSE ruft das Produkt \u00abHappy Harvest Express, "
        "Sortierung: Bulgur & Quinoa Grammatur 250g\u00bb wegen "
        "R\u00fcckst\u00e4nden von Chlorpyrifos zur\u00fcck"),
}
#: The TRS row's URL is a /newnsb/ permalink rather than a recallswiss id, so
#: it is matched on its own URL tail.
SWISS_BY_URL = {
    "w8izncefcnyp": (
        "Toor Dal, TRS brand",
        "Public warning: chlorpyrifos in Toor Dal of the TRS brand.",
        "\u00d6ffentliche Warnung: Chlorpyrifos in Toor Dal der Marke TRS"),
}
SWISS_NOTE = (
    "[morning fix 2026-12-08: Product and Reason put into English from the "
    "FSVO title already on this row \u2014 no page was fetched, the "
    "recallswiss notices are hash-routed. Pathogen is left to "
    "pipeline/enrich_pending_offline, whose RULES table now knows the "
    "substance name and not only the word \"pesticide\"; the fill is that "
    "module's own work. Nothing is added to either field that the title does "
    "not say: no quantity, no limit and no \"exceeding limit\", because no "
    "number is printed on the row.]")


def _cells(ws) -> Dict[str, int]:
    head = [str(c.value) for c in ws[1]]
    return {name: head.index(name) + 1 for name in head}


def _strip_stamps(notes: str) -> str:
    for stamp in STAMPS:
        notes = notes.replace(stamp, "")
    return " ".join(notes.split())


def translate_24313(wb) -> int:
    ws = wb["Recalls"]
    col = _cells(ws)
    hits = 0
    for r in range(2, ws.max_row + 1):
        url = str(ws.cell(r, col["URL"]).value or "")
        if f"/fiche-rappel/{FICHE}/" not in url.lower():
            continue
        hits += 1
        product = str(ws.cell(r, col["Product"]).value or "")
        reason = str(ws.cell(r, col["Reason"]).value or "")
        notes = str(ws.cell(r, col["Notes"]).value or "")
        if "[morning fix 2026-12-08" in notes:
            print(f"  fiche {FICHE}: already repaired by this script")
            return hits
        bits = [_strip_stamps(notes), NOTE_24313,
                f"[original product: {product}]"]
        if FR_REASON_TAIL in reason:
            bits.append(f"[original Reason (fr): \"{reason}\"]")
            ws.cell(r, col["Reason"]).value = EN_REASON
        else:
            print(f"  fiche {FICHE}: Reason is not the half-translated "
                  f"French any more ({reason!r}) — left as it is")
        ws.cell(r, col["Product"]).value = EN_PRODUCT
        ws.cell(r, col["Notes"]).value = " ".join(b for b in bits if b)
        if "LastUpdated" in col:
            ws.cell(r, col["LastUpdated"]).value = "2026-12-08"
    if hits != 1:
        raise SystemExit(
            f"expected exactly 1 Recalls row for fiche {FICHE}, found "
            f"{hits} — main has moved under this repair; nothing written")
    return hits


def archive_import_alert(wb) -> int:
    """Move the live import-alert row out of Pending into Rejected."""
    if "Pending" not in wb.sheetnames or "Rejected" not in wb.sheetnames:
        return 0
    pend, rej = wb["Pending"], wb["Rejected"]
    pcol, rcol = _cells(pend), _cells(rej)
    victims = [r for r in range(2, pend.max_row + 1)
               if IA_URL_MARK in str(pend.cell(r, pcol["URL"]).value or "").lower()]
    for r in reversed(victims):
        row = {name: pend.cell(r, idx).value for name, idx in pcol.items()}
        out = rej.max_row + 1
        for name, idx in rcol.items():
            rej.cell(out, idx).value = row.get(name)
        notes = str(row.get("Notes") or "")
        if "morning fix pass 2026-12-08" not in notes:
            notes = (notes + IA_NOTE).strip()
        if "Notes" in rcol:
            rej.cell(out, rcol["Notes"]).value = notes
        for name, value in (("Status", "rejected"),
                            ("RejectedBy", "operator review"),
                            ("RejectedAt", "2026-12-08"),
                            ("RejectReason", IA_VERDICT)):
            if name in rcol:
                rej.cell(out, rcol[name]).value = value
        pend.delete_rows(r, 1)
    return len(victims)


def english_swiss_rows(wb) -> int:
    """English the two BLV rows from the FSVO title already on them."""
    if "Pending" not in wb.sheetnames:
        return 0
    pend = wb["Pending"]
    pcol = _cells(pend)
    done = 0
    for r in range(2, pend.max_row + 1):
        url = str(pend.cell(r, pcol["URL"]).value or "").lower()
        spec = None
        for rid, s in SWISS.items():
            if f"recalls/{rid}" in url:
                spec = s
        for tail, s in SWISS_BY_URL.items():
            if tail in url:
                spec = s
        if spec is None:
            continue
        product, reason, title_de = spec
        old_product = str(pend.cell(r, pcol["Product"]).value or "")
        notes = _strip_stamps(str(pend.cell(r, pcol["Notes"]).value or ""))
        pend.cell(r, pcol["Product"]).value = product
        if not str(pend.cell(r, pcol["Reason"]).value or "").strip():
            pend.cell(r, pcol["Reason"]).value = reason
        if "[morning fix 2026-12-08" not in notes:
            notes = " ".join([notes, SWISS_NOTE,
                              f"[original product: {old_product}]",
                              f"[original Reason (de): \"{title_de}\"]"]).strip()
        pend.cell(r, pcol["Notes"]).value = notes
        done += 1
    return done


def queue_manual_rows() -> int:
    """Run tools/add_manual_row.py in-process on today's JSON."""
    import importlib
    mod = importlib.import_module("tools.add_manual_row")
    argv = sys.argv
    sys.argv = ["add_manual_row", str(ROWS_JSON)]
    try:
        return int(mod.main() or 0)
    finally:
        sys.argv = argv


def main() -> int:
    import openpyxl
    from pipeline.merge_master import mirror_json_from_xlsx

    wb = openpyxl.load_workbook(XLSX)
    translated = translate_24313(wb)
    archived = archive_import_alert(wb)
    swiss = english_swiss_rows(wb)
    wb.save(XLSX)
    wb.close()
    print(f"FICHE_24313_TRANSLATED={translated}  IMPORT_ALERT_ARCHIVED={archived}"
          f"  SWISS_ENGLISHED={swiss}")

    rc = queue_manual_rows()
    if rc:
        # A row refused by the near-duplicate rule is an accepted outcome and
        # is reported in the morning message; anything else is a defect this
        # pass must look at, so the exit status is surfaced either way.
        print(f"NOTE: add_manual_row exited {rc} — see its per-row "
              f"verdict lines above")

    # The enricher's own repair of the two hazards that were already on the
    # rows. Run as the module, so this script hides nothing by hand.
    from pipeline.enrich_pending_offline import main as enrich_main
    argv = sys.argv
    sys.argv = ["enrich_pending_offline", "--apply", "--xlsx", str(XLSX)]
    try:
        erc = enrich_main()
    finally:
        sys.argv = argv
    if erc:
        raise SystemExit(f"enrich_pending_offline exited {erc}")

    print(f"recalls.json re-mirrored: {mirror_json_from_xlsx(XLSX, JSON)} rows")
    return 0


if __name__ == "__main__":                              # pragma: no cover
    raise SystemExit(main())
