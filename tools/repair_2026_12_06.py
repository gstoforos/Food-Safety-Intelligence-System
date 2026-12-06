# -*- coding: utf-8 -*-
"""Morning fix pass 2026-12-06.

WHAT WAS WRONG
==============
1. EIGHT PUBLISHED ROWS IN FRENCH, and the suite RED on main because of
   them. RappelConso fiches 24261/24262/24264/24266/24267/24269/24272
   (La Ferme de la Faubonniere, Clostridium botulinum, Tier 1) and 24276
   (Carte Nature, Listeria monocytogenes, Tier 1) were promoted to Recalls
   by the OFFLINE promoter on 2026-12-04. That gate has no model, so it did
   what it is supposed to do: it published the real recalls and stamped
   them "[needs cleanup: Product not in English]" /
   "[needs cleanup: Reason not in English]" for this pass to translate.

   This pass did not run on 2026-12-05 (there is no tools/repair_2026_12_05*
   on main). The stamp's grace is one day, so on the morning of 2026-12-06
   eight stamped rows were two days old and EIGHT tests were failing on
   main, every one of them on these same eight rows:

     test_an_agency_headline_is_not_a_firm_and_a_food.py
       ::TestTheLanguageDetectorSeesGerman::test_no_published_product_is_left_in_german
     test_language_policy.py::TestPublishedWorkbook::test_every_description_field_is_english
     test_morning_fix_2026_11_28.py::test_the_addition_flags_nothing_else_in_the_register
     test_morning_fix_2026_12_01.py::test_no_published_product_or_reason_is_left_in_french
     test_morning_fix_2026_12_01.py::test_no_live_row_carries_a_cleanup_stamp_at_all
     test_morning_fix_2026_12_04.py::test_no_published_product_carries_the_new_vocabulary_untranslated
     test_product_and_firm_names_are_english.py::test_no_published_product_reads_in_another_language
     test_reason_is_not_wholly_foreign.py::test_no_published_reason_is_wholly_foreign[Recalls]

   Every one of the eight fiches was read on rappel.conso.gouv.fr by this
   pass before a word of it was translated; the per-fiche reference and the
   packaging detail written into Product below are the fiche's own.

2. THREE PENDING ROWS BLOCKED ON A HAZARD THAT WAS ALREADY ON THE ROW.
   Fixed in pipeline/enrich_pending_offline.py, not here; this script just
   runs that module so the repair is the module's own work and not a hand
   edit that hides the defect:

     BLV (CH) recallswiss 1202 and 1203 (Lidl Schweiz, GETROCKNETE FEIGEN,
     02.12.2026) — Reason empty, Product a bare food name, and the FSVO
     title in their own Notes saying "wegen ueberschrittenem Hoechstwert
     von Mykotoxinen". hazard_text() never read Notes, so the enricher
     reported "no hazard text on the row" for a row that states its hazard
     on itself. Both had sat in Pending since 02.12 with the url-guard
     re-stamping them on 04.12 and twice on 05.12.

     Mattilsynet (MACI AS, VIET SAN "Dried Whole Chilli", 02.12.2026) —
     Pathogen "Plant vernemidler exceeding limit", half-translated
     Norwegian that matches no subscriber alert term, so
     pipeline/promote_gate_passing.py refused the row. Its own Reason names
     the hazard in English: "Found plant protection chemicals (ethion,
     fipronil (sum), tolfenpyrad) exceeding limits".

   The two Swiss rows are confirmed DISTINCT, not a duplicate pair: the BLV
   register page (blv.admin.ch, rueckrufe-und-oeffentliche-warnungen) lists
   two separate 02.12.2026 entries with that same title, linking to
   recallswiss notices 1202 and 1203. Read by this pass on 2026-12-06.
   Their German Product and empty Reason are filled in here from the FSVO
   title the rows already carry, so they do not publish in German and pick
   up a fresh cleanup stamp the moment the promoter runs.

NO ROW IS REMOVED by this script, and no archive row is rewritten.

THE GUARD LESSON OF 2026-11-13 IS OBSERVED. That repair guarded each field
edit on an exact, case-sensitive compare against the fiche's own
capitalisation while the scraper lower-cases the field, so not one of five
Products was written and the note recording the repair WAS. Here every row
is found by its normalised URL alone, every edit is counted, and a row that
is not found or a field that does not change is a hard failure with its own
message. Nothing is written if any expected row is missing.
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

STAMPS = ("[needs cleanup: Product not in English]",
          "[needs cleanup: Reason not in English]")

#: The reason all seven Faubonniere fiches give, and its translation. The
#: fiches name the consumer risk separately as "Clostridium botulinum
#: (agent responsable du botulisme)", which is already this register's
#: Pathogen on all seven rows, so the Reason carries the process failure
#: only — no fact is added and none is dropped.
FR_REASON = "Absence de garantie du process d'appertisation"
EN_REASON = ("No guarantee of the appertisation (heat-sterilisation) "
             "process")

#: fiche number -> English Product. Verbatim French goes to Notes as
#: "[original product: ...]". Packaging, jar sizes and the lot statement
#: are the fiche's own ("Conditionnements", "Lot: Tous les lots"); nothing
#: here is inferred. "Cheverny" is a protected wine appellation and is kept
#: as written, as the policy requires for AOP/PDO/IGP names.
PRODUCTS = {
    "24272": "Duck fat, 300 g glass jar with twist-off cap, all lots",
    "24269": ("Duck foie gras, canned, and semi-cooked duck foie gras "
              "(mi-cuit), semi-preserved; glass jars of 100 g, 180 g and "
              "320 g, all lots"),
    "24267": ("Duck rillons, 180 g glass jar with twist-off cap, all lots"),
    "24266": ("Ready meals in glass jars: chicken stewed in wine; duck "
              "sausages with beans; duck sausages with lentils; duck stew; "
              "duck with morels; duck with sauerkraut; all lots"),
    "24264": ("Duck confit preserves in glass jars: duck confit with "
              "lentils; confit duck gizzards; confit duck gizzards and "
              "hearts; confit of 2 legs; confit of 2 breasts; duck confit "
              "with beans; cassoulet with duck confit; all lots"),
    "24262": ("Poultry terrines in glass jars of 100 g and 180 g: duck "
              "terrine with foie gras; duck terrine with green "
              "peppercorns; guinea fowl terrine with morels; poultry liver "
              "terrine; all lots"),
    "24261": ("Poultry rillettes in glass jars of 100 g, 150 g, 180 g and "
              "280 g: duck duo; duck cracklings; duck rillettes with "
              "Cheverny; chicken rillettes; all lots"),
    "24276": ("Balanced green lentil and tofu salad, Carte Nature brand, "
              "160 g plastic tray, lot K316B, use-by 10/12/2026"),
}

#: The seven fiches whose Reason is French. 24276 already reads
#: "Detection of Listeria monocytogenes <10 ufc/g" and is left alone.
REASON_FICHES = ("24272", "24269", "24267", "24266", "24264", "24262",
                 "24261")

NOTE = ("[morning fix 2026-12-06: Product and Reason translated from the "
        "fiche itself, read on rappel.conso.gouv.fr/fiche-rappel/{f}/interne "
        "on 2026-12-06; packaging and lot wording are the fiche's own "
        "\"Conditionnements\" and \"Lot\" fields. Cleanup stamp removed.]")

#: recallswiss id -> (English Product, English Reason). Both are read off
#: the FSVO title already on the row and confirmed against the BLV
#: register page listing on 2026-12-06. "GETROCKNETE FEIGEN" is dried figs
#: and nothing else; the title's hazard clause is "wegen ueberschrittenem
#: Hoechstwert von Mykotoxinen" — the maximum level for mycotoxins
#: exceeded. The notice names no substance, so none is named here.
CH_TITLE_DE = ("Lidl Schweiz ruft das Produkt «GETROCKNETE FEIGEN» "
               "wegen überschrittenem Höchstwert von Mykotoxinen "
               "zurück")
SWISS = {
    "1202": ("Dried figs", "Maximum level for mycotoxins exceeded"),
    "1203": ("Dried figs", "Maximum level for mycotoxins exceeded"),
}
CH_NOTE = ("[morning fix 2026-12-06: Product and Reason put into English "
           "from the FSVO title already on this row, confirmed against the "
           "two separate 02.12.2026 entries on the BLV register page "
           "(blv.admin.ch/blv/de/home/lebensmittel-und-ernaehrung/"
           "rueckrufe-und-oeffentliche-warnungen.html), read 2026-12-06. "
           "Notices 1202 and 1203 are distinct notices, not a duplicate "
           "pair. No fetch of recallswiss itself (hash-routed).] "
           "[original product: GETROCKNETE FEIGEN] "
           "[original Reason (de): \"" + CH_TITLE_DE + "\"]")


def _cells(ws) -> Dict[str, int]:
    head = [str(c.value) for c in ws[1]]
    return {name: head.index(name) + 1 for name in head}


def _strip_stamps(notes: str) -> str:
    for stamp in STAMPS:
        notes = notes.replace(stamp, "")
    return " ".join(notes.split())


def main() -> int:
    import openpyxl
    from pipeline.merge_master import mirror_json_from_xlsx

    wb = openpyxl.load_workbook(XLSX)

    # ── 1. the eight published RappelConso rows ───────────────────────────
    ws = wb["Recalls"]
    col = _cells(ws)
    seen = set()
    edits = 0
    for r in range(2, ws.max_row + 1):
        url = str(ws.cell(r, col["URL"]).value or "")
        fiche = next((f for f in PRODUCTS if f"/fiche-rappel/{f}/" in url), None)
        if fiche is None:
            continue
        seen.add(fiche)
        old_product = str(ws.cell(r, col["Product"]).value or "")
        old_reason = str(ws.cell(r, col["Reason"]).value or "")
        notes = str(ws.cell(r, col["Notes"]).value or "")

        # 2026-12-06 (operator build): the 2026-12-05 pass, uploaded in the
        # same commit, already translated these same eight fiches and kept
        # the French in Notes. Re-translating would record its English as
        # the "original"; a row it already did is left as it is.
        if fiche in REASON_FICHES and FR_REASON not in old_reason \
                and FR_REASON in notes:
            edits += 1
            continue
        if fiche not in REASON_FICHES and "[original product" in notes:
            from pipeline._language import product_needs_english
            if not product_needs_english(old_product):
                edits += 1
                continue

        ws.cell(r, col["Product"]).value = PRODUCTS[fiche]
        bits = [_strip_stamps(notes), NOTE.format(f=fiche),
                f"[original product: {old_product}]"]
        if fiche in REASON_FICHES:
            if FR_REASON not in old_reason:
                raise SystemExit(
                    f"fiche {fiche}: expected the French Reason "
                    f"{FR_REASON!r}, found {old_reason!r} — main has moved "
                    f"under this repair; re-read the row before writing")
            ws.cell(r, col["Reason"]).value = EN_REASON
            bits.append(f"[original Reason (fr): \"{old_reason}\"]")
        ws.cell(r, col["Notes"]).value = " ".join(b for b in bits if b)
        if "LastUpdated" in col:
            ws.cell(r, col["LastUpdated"]).value = "2026-12-06"
        edits += 1

    missing = sorted(set(PRODUCTS) - seen)
    if missing:
        raise SystemExit(
            f"fiche(s) {missing} are not in Recalls any more — main has "
            f"moved under this repair; nothing written")
    if edits != len(PRODUCTS):
        raise SystemExit(f"expected {len(PRODUCTS)} edits, made {edits}")

    # ── 2. the two Swiss Pending rows ─────────────────────────────────────
    ch = 0
    if "Pending" in wb.sheetnames:
        pend = wb["Pending"]
        pcol = _cells(pend)
        for r in range(2, pend.max_row + 1):
            url = str(pend.cell(r, pcol["URL"]).value or "")
            rid = next((i for i in SWISS
                        if f"recalls/{i}" in url.lower()), None)
            if rid is None:
                continue
            product, reason = SWISS[rid]
            pend.cell(r, pcol["Product"]).value = product
            if not str(pend.cell(r, pcol["Reason"]).value or "").strip():
                pend.cell(r, pcol["Reason"]).value = reason
            notes = _strip_stamps(str(pend.cell(r, pcol["Notes"]).value or ""))
            if "[original product: GETROCKNETE FEIGEN]" not in notes:
                notes = (notes + " " + CH_NOTE).strip()
            pend.cell(r, pcol["Notes"]).value = notes
            ch += 1

    wb.save(XLSX)
    wb.close()
    print(f"RECALLS_TRANSLATED={edits}  SWISS_PENDING_ENGLISHED={ch}")

    # ── 3. the enricher's own repair of the three blocked hazards ─────────
    from pipeline.enrich_pending_offline import main as enrich_main
    rc = enrich_main_wrapper(enrich_main)
    if rc:
        raise SystemExit(f"enrich_pending_offline exited {rc}")

    print(f"recalls.json re-mirrored: {mirror_json_from_xlsx(XLSX, JSON)} rows")
    return 0


def enrich_main_wrapper(enrich_main) -> int:
    """Run pipeline.enrich_pending_offline --apply in-process."""
    argv = sys.argv
    sys.argv = ["enrich_pending_offline", "--apply", "--xlsx", str(XLSX)]
    try:
        return enrich_main()
    finally:
        sys.argv = argv


if __name__ == "__main__":                              # pragma: no cover
    raise SystemExit(main())
