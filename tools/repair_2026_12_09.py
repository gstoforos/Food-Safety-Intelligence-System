# -*- coding: utf-8 -*-
"""Morning fix pass 2026-12-09.

WHAT WAS WRONG
==============
1. EIGHT TESTS WERE RED ON MAIN, and seven of them for one row. RappelConso
   fiche 24314 (E.Leclerc Océane, Listeria monocytogenes, Tier 1) was
   promoted to Recalls by the OFFLINE promoter on 2026-12-08 with BOTH
   cleanup stamps on it — that gate has no model, so it published the real
   recall and stamped it for this pass.

     Product  "ballotine belle époque / de dinde"   (wholly French)
     Reason   "Présence Listeria monocytogenes"     (wholly French)

   The fiche was read on rappel.conso.gouv.fr before a word was translated.

2. THE EIGHTH RED TEST WAS A RECALL BOTH PUBLISHED AND REJECTED, and it
   named the real defect of the morning. Weekly_Rejected held a row added at
   06:20 TODAY by gap_finder/fi for

     https://www.ruokavirasto.fi/elintarvikkeet/ohjeita-kuluttajille/
       takaisinvedot-2023-/k-supermarket-tapiolan-kalapihveissa-nitriittisuolaa/

   stamped "no-authority-url: no official Ruokavirasto press-release URL in
   the source article (news-only discovery)" — with Ruokavirasto's OWN
   per-recall URL in the row's own URL column, and the same recall already
   published in Recalls since 2026-11-26.

   THE CAUSE is pipeline/gap_finder/countries/fi.py. Its
   authority_item_url_regex required the SINGULAR Finnish stem
   "takaisinveto"; Ruokavirasto publishes every per-recall page under the
   PLURAL index segment "takaisinvedot-2023-", and "takaisinvedot" does not
   contain "takaisinveto". So the gate refused the authority's own recall
   page for every Finnish notice whose slug did not happen to repeat the
   singular word.

   A SWEEP OF ALL 48 COUNTRY CONFIGS against the 392 published rows that sit
   on their own authority's domain found the same shape in three countries,
   19 rows refused by their own country's item regex:

     es  11 rows  /alertas/<year>_<n> — the regex knew only the legacy
                  AECOSAN path "alertas_alimentarias"
     fi   2 rows  the plural index segment above
     at   1 row   AGES's ENGLISH product-warning path
     (the remaining 5 are index or news-detail URLs on published rows, a
      different and older defect — reported, not touched)

   All three configs are fixed, with tests/test_morning_fix_2026_12_09.py
   holding the rule for every country at once.

3. THE RECALL THAT DEFECT LOST. Ruokavirasto's notice of 03.12.2026,
   "Hyväksymätöntä uuselintarviketta ravintolisissä" — THERA Nordic Oy
   recalling all batches of Rezcue and Healia for sinkkikarnosiini (zinc
   carnosine), an unapproved novel food — was queued by gap_finder/fi on
   05.12, refused by the same gate, and is in NO sheet of this register.
   Restored here from the Ruokavirasto page itself. Its hazard needed
   vocabulary at both gates it has to pass (pipeline/_publish_gate.py and
   tools/alert_vocab.py); both were added today.

4. JAPANESE RECALLS FROM THE LAST 24 h WERE MISSING. The CAA food listing
   carried ten notices with 掲載日 2026/12/08 and 2026/12/09
   (rcl=00000036253 to 00000036263); the register held two. Of the eight
   absent, three are out of AFTS scope (two best-before mislabellings and
   one undeclared allergen) and five are in scope. Each was read on its own
   CAA detail page.

   ONE of those five is added here (rcl=00000036261, nitrile-glove
   fragments). FOUR ARE NOT.

   THE FOURTH, rcl=00000036262 (DOCE MANIA, "清涼飲料 XAROPE DE GROSELHA",
   掲載日 09/12), is in scope and verified and still could not be published,
   for a reason worth naming. Its 回収理由 is three findings: the syrup was
   made and sold "清涼飲料水製造業の許可がないにも関わらず" — with no license
   for soft-drink manufacture — plus "表示にない着色料の検出" and
   "原料原産地名欠落". The publish gate refused it as

     Pathogen 'Uninspected product (hazard not assessed)' contradicts
     Reason (['uninspected'] vs ['allergen'])

   because classify_hazard read "a coloring agent not declared on the label"
   as an ALLERGEN and as nothing else — allergen-only being out of scope,
   the one reading that removes the row. Half of that is fixed today: the
   chemical class now knows the colorant nouns, so the Reason classifies
   ['allergen', 'chemical'] (pinned in
   tests/test_morning_fix_2026_12_09.py). The other half is NOT fixed: a
   compound Pathogen naming both findings, in the form the register
   already uses for "Chlorpyrifos (pesticide residue) and unauthorized dye
   E 122", is collapsed back to 'Uninspected product (hazard not assessed)'
   by normalize_pathogen, so the chemical half cannot be carried on the row
   at all and the contradiction stands. Changing the canonicaliser or the
   contradiction rule is more than this pass should decide on one syrup, so
   the recall is reported with its URL for George and the defect is named.

   THE OTHER THREE are deliberately out: their hazard is a bare
   microbiological COUNT —

     rcl=00000036256  NATUR, Takekimi gelato, 掲載日 08/12
                      "規格基準を上回る細菌数が確認されたため"
     rcl=00000036258  足利本店, salmon offcuts, 掲載日 09/12
                      "大腸菌群陽性"
     rcl=00000036260  薄墨羊羹, wasanbon + smooth pudding, 掲載日 09/12
                      "一般生菌数約570000と結果がでたため"

   — and "Coliform / total bacterial count" is a hygiene indicator rather
   than an organism, listed as an OPEN POLICY QUESTION for the operator in
   tests/test_curator_scope_2026_09_09.py (KNOWN_OPEN) and refused by
   classify_hazard with that ledger entry named in pipeline/_publish_gate.py
   at the sulphite-reducing-anaerobe note. add_manual_row refused all three
   as "pathogen_out_of_scope: 'Coliform / total bacterial count'", which is
   the gate doing its job. This pass does NOT add vocabulary to overrule an
   operator decision that has not been taken: the three are reported in the
   morning message with their facts and URLs for George to rule on. The two
   MFDS (KR) rows already published with that Pathogen (2026-03-27) predate
   the policy note and are what makes the question live.

5. NINE FRENCH RECALLS OF 04/12/2026 WERE MISSING, and they are the
   producer's own half of an appertization failure this register already
   carries at one remove. Recalls holds La Ferme de Charlin (02/12) and
   La ferme d'Aurélie (03/12), and the Charlin fiche names the
   non-compliant establishment in its own motif: "Délices de Sologne".
   Délices de Sologne's five own fiches (24282, 24284, 24286, 24287, 24288
   — Clostridium botulinum, all lots, France entière) and la fleur aux becs'
   four (24257-24260) were never collected, while nine OTHER fiches of the
   same day are in Recalls. Backfilled; each fiche was read.

NO ROW LEAVES Recalls and no archive verdict is rewritten. The two archive
rows are annotated, not deleted: archives are append-only. The THERA archive
row is annotated SUPERSEDED, which merge_master tests BEFORE _is_human_
rejection, so the annotation cannot block the live row this pass restores.
The manual rows are queued FIRST for the same reason.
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
ROWS_JSON = ROOT / "tools" / "manual_rows_2026_12_09.json"

STAMPS = ("[needs cleanup: Product not in English]",
          "[needs cleanup: Reason not in English]",
          "[needs cleanup: Company/Brand not in English]")

# ── 1. fiche 24314 ────────────────────────────────────────────────────────
FICHE = "24314"
EN_PRODUCT = ("Ballotine “Belle Époque” / turkey ballotine, "
              "sold at the service delicatessen counter; GTIN "
              "0207648000000; sold between 17/11/2026 and 03/12/2026")
EN_REASON = "Presence of Listeria monocytogenes."
NOTE_24314 = (
    "[morning fix 2026-12-09: Product and Reason put into English from the "
    "fiche itself, read today at https://rappel.conso.gouv.fr/fiche-rappel/"
    "24314/interne. Printed on that page: 'Fiche réf. 2026-12-0086 "
    "• Version 1', date '08/12/2026', Catégorie 'Viandes', "
    "'Nom de la marque du produit: Sans marque', 'Noms des modèles ou "
    "références: BALLOTINE BELLE ÉPOQUE / DE DINDE', "
    "Conditionnement 'Au rayon charcuterie coupe', GTIN '0207648000000', "
    "Lot 'Vendu entre le 17/11/2026 et le 3/12/2026', commercialisation "
    "'Du 17/11/2026 au 03/12/2026', Motif 'Présence Listeria "
    "monocytogenes', Risques 'Listeria monocytogenes (agent responsable de "
    "la listériose)', 'Origine de la fiche: SUD LOIRE DISTRIBUTION "
    "E.LECLERC SUD LOIRE DISTRIBUTION SAS', Distributeurs 'E.Leclerc "
    "Océane', Zone 'LOIRE-ATLANTIQUE (44)'. The slash in the fiche's "
    "own reference line is kept as two references rather than resolved into "
    "one, because the fiche does not say which it is. No lot number is "
    "printed — the Lot column holds the selling period — and none "
    "is invented. 'Belle Époque' is kept as written, a product-line "
    "name. The firm behind the recall is SUD LOIRE DISTRIBUTION E.LECLERC; "
    "Company is left as published rather than rewritten, and the firm name "
    "is recorded here. Cleanup stamps removed.]")

# ── 2. the two Finnish archive rows ───────────────────────────────────────
#
# Both carry a ruokavirasto.fi per-recall URL the fi item regex refused.
# Neither is deleted and neither verdict is rewritten: the annotation says
# which copy wins, which is what
# tests/test_a_recall_is_not_both_published_and_rejected.py asks for.
FI_KSUPER_MARK = "k-supermarket-tapiolan-kalapihveissa-nitriittisuolaa"
FI_KSUPER_NOTE = (
    " [morning fix 2026-12-09: SUPERSEDED — duplicate of a PUBLISHED "
    "recall. The same Ruokavirasto notice of 25.11.2026 is in Recalls since "
    "2026-11-26, added by the daily-global review from this very URL, and "
    "the published copy wins. This archive row was written at 06:20 today by "
    "gap_finder/fi/rules.py, which re-discovered the recall and refused it "
    "as 'no-authority-url … (news-only discovery)' although Ruokavirasto's "
    "own per-recall URL is in this row's URL column. The cause was the "
    "singular 'takaisinveto' stem in the fi item regex and is fixed today in "
    "pipeline/gap_finder/countries/fi.py, so the loop that produced this row "
    "is closed at source. Kept, not deleted — archives are "
    "append-only.]")
FI_THERA_MARK = "hyvaksymatonta-uuselintarviketta-ravintolisissa"
FI_THERA_NOTE = (
    " [morning fix 2026-12-09: SUPERSEDED — this rejection was WRONG "
    "and the recall is now published. The row was refused as "
    "'no-authority-url: no official Ruokavirasto press-release URL in the "
    "source article (news-only discovery)' on 2026-12-05 while "
    "Ruokavirasto's own per-recall URL sat in its URL column; the cause was "
    "the singular 'takaisinveto' stem in the fi item regex, fixed today in "
    "pipeline/gap_finder/countries/fi.py and held by "
    "tests/test_morning_fix_2026_12_09.py. The recall — THERA Nordic "
    "Oy, Rezcue and Healia, all batches, sinkkikarnosiini (zinc carnosine) "
    "as an unapproved novel food — was read on the Ruokavirasto notice "
    "itself today and queued into Pending through tools/add_manual_row.py. "
    "Kept, not deleted — archives are append-only.]")


def _cells(ws) -> Dict[str, int]:
    head = [str(c.value) for c in ws[1]]
    return {name: head.index(name) + 1 for name in head}


def _strip_stamps(notes: str) -> str:
    for stamp in STAMPS:
        notes = notes.replace(stamp, "")
    return " ".join(notes.split())


def translate_24314(wb) -> int:
    ws = wb["Recalls"]
    col = _cells(ws)
    hits = 0
    for r in range(2, ws.max_row + 1):
        url = str(ws.cell(r, col["URL"]).value or "")
        if f"/fiche-rappel/{FICHE}/" not in url.lower():
            continue
        hits += 1
        notes = str(ws.cell(r, col["Notes"]).value or "")
        if "[morning fix 2026-12-09" in notes:
            print(f"  fiche {FICHE}: already repaired by this script")
            return hits
        product = str(ws.cell(r, col["Product"]).value or "")
        reason = str(ws.cell(r, col["Reason"]).value or "")
        bits = [_strip_stamps(notes), NOTE_24314,
                f"[original product: {product}]",
                f"[original Reason (fr): \"{reason}\"]"]
        ws.cell(r, col["Product"]).value = EN_PRODUCT
        ws.cell(r, col["Reason"]).value = EN_REASON
        ws.cell(r, col["Notes"]).value = " ".join(b for b in bits if b)
        if "LastUpdated" in col:
            ws.cell(r, col["LastUpdated"]).value = "2026-12-09"
    if hits != 1:
        raise SystemExit(
            f"expected exactly 1 Recalls row for fiche {FICHE}, found "
            f"{hits} — main has moved under this repair; nothing written")
    return hits


def annotate_finnish_archive(wb) -> int:
    """Say which copy wins on the two refused Ruokavirasto archive rows."""
    done = 0
    for sheet in ("Weekly_Rejected", "Rejected"):
        if sheet not in wb.sheetnames:
            continue
        ws = wb[sheet]
        col = _cells(ws)
        if "Notes" not in col or "URL" not in col:
            continue
        for r in range(2, ws.max_row + 1):
            url = str(ws.cell(r, col["URL"]).value or "").lower()
            note = None
            if FI_KSUPER_MARK in url:
                note = FI_KSUPER_NOTE
            elif FI_THERA_MARK in url:
                note = FI_THERA_NOTE
            if note is None:
                continue
            notes = str(ws.cell(r, col["Notes"]).value or "")
            if notes.lower() in ("", "nan", "none"):
                notes = ""
            if "morning fix 2026-12-09" in notes:
                continue
            ws.cell(r, col["Notes"]).value = (notes + note).strip()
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

    # Queued BEFORE the archive annotation: the SUPERSEDED marker is read
    # ahead of _is_human_rejection, but the order is made explicit anyway so
    # a later edit to that precedence cannot silently kill the restored row
    # (the AESAN 2026_75 incident of 2026-10-27, in add_manual_row's own
    # docstring).
    rc = queue_manual_rows()
    if rc:
        # A row refused by the near-duplicate rule is an accepted outcome and
        # is reported in the morning message; anything else is a defect this
        # pass must look at, so the exit status is surfaced either way.
        print(f"NOTE: add_manual_row exited {rc} — see its per-row "
              f"verdict lines above")

    wb = openpyxl.load_workbook(XLSX)
    translated = translate_24314(wb)
    annotated = annotate_finnish_archive(wb)
    wb.save(XLSX)
    wb.close()
    print(f"FICHE_24314_TRANSLATED={translated}  FI_ARCHIVE_ANNOTATED={annotated}")

    print(f"recalls.json re-mirrored: {mirror_json_from_xlsx(XLSX, JSON)} rows")
    return 0


if __name__ == "__main__":                              # pragma: no cover
    raise SystemExit(main())
