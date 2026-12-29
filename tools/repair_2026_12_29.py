"""Morning fix 2026-12-29.

Every data edit of today's pass, in the order it is applied. Re-runnable:
each step is keyed on the row's own URL and skips a row already repaired.

1. THREE FRENCH PRODUCTS PUBLISHED UNTRANSLATED (fiches 24449, 24506,
   24393, all 28/12/2026). They are why twelve tests fail on main this
   morning: ten of the twelve are the language and cleanup-stamp guards
   firing on these three rows. Translated from each fiche, read today; the
   brand names, the AOP protected name and the packaging wording are kept
   as the fiche prints them, and the French original goes into Notes.

2. TWO PUBLISHED ROWS CITING A NEWS SITE INSTEAD OF THEIR REGULATOR, which
   is the twelfth failing test (test_morning_fix_2026_12_27b, added two
   days ago and red since) — AND BOTH ARE STALE TWINS OF A ROW THAT WAS
   ALREADY REPAIRED. That is the real finding, and it is not what the test
   failure looks like: the 2026-12-27 pass read both official notices and
   corrected both rows IN PLACE, URL and Date, correctly. Those corrected
   rows are in Recalls today —

     COMESA     2026-03-23  comesacompetition.org/wp-content/uploads/
                            2026/03/Consumer-alert-on-Unsafe-Infant-Milk.pdf
     ANMAT (AR) 2026-01-05  argentina.gob.ar/noticias/
                            retiro-del-mercado-nestle-argentina-sa

   — and beside each sits an UNREPAIRED copy of the same recall, carrying
   the pre-repair Notes and the news URL:

     COMESA     2026-03-26  capitalfm.co.ke/...
     ANMAT (AR) 2026-01-07  chequeado.com/...

   So the 12-27 repair did not fail; the upload path duplicated the rows it
   repaired, and the stale copy is what the test has been reporting. Every
   report has been counting each of these two recalls TWICE.

   Repointing the stale copies at the authority URL — the obvious reading
   of the test failure, and what this script did on its first run this
   morning — makes it worse: it produced two Recalls rows on one ANMAT URL,
   which test_pending_holds_one_row_per_url and test_auxico_regression
   caught together. The repair is to retire the stale copy and keep the
   repaired one.

   Both stale copies are therefore ARCHIVED to Rejected as DUPLICATE,
   naming the row that survives. Rows leave Recalls, so the commit message
   says remove-rows. ISO weeks W02 and W13 and the closed months 2026-M01
   and 2026-M03 each lose one row.

3. THE AGGREGATOR-HEADLINE ROW IN PENDING, archived. "FDA (via Google
   News)", 2026-12-21, Product and Reason both "Packaged Salad Recalled
   Over Listeria Risk—Check Your Fridge - Martha Stewart". Its URL is
   FDA's Ready Pac Foods notice of 8 February 2024 — a different firm and
   a different recall, two years outside the window — and the recall the
   headline describes (organicgirl 16 oz Baby Spring Mix) has been in
   Recalls since 2026-12-19 under its own FDA URL. Nothing in the pipeline
   could retire it: reviewer 1 cannot see a pending_gap_v2 row, and the
   confirm agent holds it for a missing firm that must never be filled in.
   Rule 6h now refuses it at the gate; this archives the row itself.

4. THE SWISS CINNAMON ROW IN PENDING, archived as the duplicate it is.
   BLV (CH) 2026-12-22, "BARKAT CASH + CARRY GmbH", "Cinnamon Powder der
   Marke TRS", recallswiss notice 1225, Pathogen empty — nine reviewer-1
   rejections refused by the url-guard since 2026-12-25, all nine
   correctly, because heavy metals are in scope. The recall is PUBLISHED
   already: Recalls, BLV (CH), 2026-12-23, "Barkat Cash & Carry GmbH",
   Pathogen "Lead (heavy metal)", under the FSVO's other URL for the same
   notice. With the German spelling of lead now in the offline enricher,
   merge_master._near_dup_key matches the two rows exactly; this step
   records that and archives the copy.

5. THE SARDINE ROW IN PENDING, repaired. Ministero della Salute 17/12/2026,
   Cucina Nostrana Srl Unipersonale. Re-queued this morning by the Italian
   gap finder with the same three defects yesterday's pass corrected in the
   workbook, because the correction lived in the data and not in the code:
     * Pathogen "Istamina exceeding limit" — Italian, and no alert word
       reaches it. The enricher now reads "istamin"; set to "Histamine".
     * Reason "(Recall ID 234)" — an invented reference. No 234 appears on
       the notice, in its file name or in its URL; it is the extractor's
       format example filled with an ascending digit run. merge_master's
       placeholder floor now catches three-digit runs; stripped here.
     * Product "Sardines in tomato sauce" — not what the notice describes.
       Corrected to the product yesterday's pass established from the
       notice's own file name and three independent reports.

6. THE FOUR MAISON GINISTY RECALLS MISSED YESTERDAY, queued through
   tools/add_manual_row.py: RappelConso fiches 24515-24518 of 28/12/2026,
   Motif "VS insuffisante". See tools/rows_2026_12_29.json.
"""
from __future__ import annotations

import json
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
JSON_OUT = ROOT / "docs" / "data" / "recalls.json"
ROWS_JSON = ROOT / "tools" / "rows_2026_12_29.json"
TAG = "morning fix 2026-12-29"

LIVE_SHEETS = ("Recalls", "Weekly_Review", "Pending")


def _k(u) -> str:
    return re.sub(r"^https?://(www\.)?", "",
                  str(u or "").strip().rstrip("/").lower())


# ── 1. the three untranslated French products ───────────────────────────
TRANSLATIONS = {
    "rappel.conso.gouv.fr/fiche-rappel/24449/interne": (
        "P'tit Baptiste dry cured sausage with Fourme d'Ambert AOP "
        "(saucisson sec P'tit Baptiste à la fourme d'Ambert AOP)",
        "[original product: \"Saucisson sec P'tit Baptiste à la fourme "
        "d'Ambert AOP\" (fr)] [translated 2026-12-29 from the fiche; the "
        "brand name P'tit Baptiste and the protected name Fourme d'Ambert "
        "AOP are kept as the fiche prints them]"),
    "rappel.conso.gouv.fr/fiche-rappel/24506/interne": (
        "Saint Nectaire Fermier (farmhouse Saint-Nectaire cheese), "
        "unwrapped or film-wrapped, sold at the service counter or "
        "self-service",
        "[original product: \"Saint Nectaire Fermier\" (fr)] [translated "
        "2026-12-29 from the fiche, Conditionnement \"Sans conditionnement "
        "ou sous film au rayon traditionnel ou en libre service\"; the "
        "protected name Saint Nectaire is kept as the fiche prints it]"),
    "rappel.conso.gouv.fr/fiche-rappel/24393/interne": (
        "Pheasant ballotine with cognac (ballottine de faisan au cognac), "
        "vacuum-packed",
        "[original product: \"BALLOTTINE DE FAISAN AU COGNAC\" (fr)] "
        "[translated 2026-12-29 from the fiche, Conditionnement "
        "\"Sous-vide\"]"),
}

#: The live cleanup stamp reviewer 3 and the offline promoter write.
_STAMP = re.compile(r"\s*\[needs cleanup:[^\]]*\]")


def _translate_products(wb) -> int:
    n = 0
    for name in LIVE_SHEETS:
        if name not in wb.sheetnames:
            continue
        ws = wb[name]
        h = [c.value for c in ws[1]]
        if not {"URL", "Product", "Notes"} <= set(h):
            continue
        iu, ip, inn = (h.index(c) + 1 for c in ("URL", "Product", "Notes"))
        for r in range(2, ws.max_row + 1):
            key = _k(ws.cell(r, iu).value)
            if key not in TRANSLATIONS:
                continue
            product, note = TRANSLATIONS[key]
            cur_note = str(ws.cell(r, inn).value or "")
            if str(ws.cell(r, ip).value or "") != product:
                ws.cell(r, ip).value = product
            cur_note = _STAMP.sub("", cur_note)
            if "translated 2026-12-29" not in cur_note:
                cur_note = (cur_note.strip() + " " + note).strip()
            ws.cell(r, inn).value = re.sub(r"\s{2,}", " ", cur_note)[:3000]
            n += 1
            print(f"  {name}:{r}: translated + stamp removed ({key[-18:]})")
    return n


# ── 2. the two stale twins in Recalls ───────────────────────────────────
#
# Keyed on the news host, which only the stale copy carries.
# {stale key: why it is archived, naming the row that survives}
RECALLS_DUPLICATES = {
    "capitalfm.co.ke/news/2026/03/nutricia-recalls-aptamil-brands-over-toxin-contamination": (
        "DUPLICATE of the published row COMESA 2026-03-23 — the same "
        "recall, under the Commission's own warning notice "
        "comesacompetition.org/wp-content/uploads/2026/03/"
        "Consumer-alert-on-Unsafe-Infant-Milk.pdf (ref. CCC/CP/CA/03/2026, "
        "23 March 2026, read again today: section A names Nutricia Aptamil "
        "Nutribiotik 2 (800 g) batches 20260911 and 20261209 and Nutricia "
        "Aptajunior Nutribiotik 3 (800 g) batch 20261209, hazard cereulide, "
        "all COMESA member states). This copy was left behind unrepaired "
        "when the 2026-12-27 pass corrected that row's URL and Date, and it "
        "still cites capitalfm.co.ke, a news site the Source does not own. "
        "Archived so the recall is counted once."),
    "chequeado.com/el-explicador/la-anmat-ordeno-el-retiro-preventivo-de-leches-de-formula-para-bebes-cuales-son-los-lotes-afectados": (
        "DUPLICATE of the published row ANMAT (AR) 2026-01-05 — the same "
        "recall, under ANMAT's own notice argentina.gob.ar/noticias/"
        "retiro-del-mercado-nestle-argentina-sa (5 January 2026, read again "
        "today: the possible presence of the toxin cereulide in a raw "
        "material, covering Nestle NAN Optipro 1 c/HMO 400 g and 800 g and "
        "Alfamino 400 g with their lots). This copy was left behind "
        "unrepaired when the 2026-12-27 pass corrected that row's URL and "
        "Date, and it still cites chequeado.com, a fact-checking site the "
        "Source does not own. Archived so the recall is counted once."),
}


def _archive_recalls_duplicates(wb) -> int:
    """Move each stale twin out of Recalls into Rejected. Deletes no data.

    The survivor is named in the rejection reason, so the archive records
    which row replaced which — the whole point of an append-only archive.
    """
    rej = wb["Rejected"]
    hr = [c.value for c in rej[1]]
    removed = 0
    for name in ("Recalls", "Weekly_Review"):
        if name not in wb.sheetnames:
            continue
        ws = wb[name]
        h = [c.value for c in ws[1]]
        if "URL" not in h:
            continue
        iu = h.index("URL") + 1
        drop = [(r, _k(ws.cell(r, iu).value))
                for r in range(2, ws.max_row + 1)
                if _k(ws.cell(r, iu).value) in RECALLS_DUPLICATES]
        for r, key in drop:
            row = {hh: ws.cell(r, i + 1).value for i, hh in enumerate(h) if hh}
            out = []
            for hh in hr:
                if hh == "RejectionReason":
                    out.append(RECALLS_DUPLICATES[key])
                elif hh == "RejectedBy":
                    out.append(TAG)
                elif hh == "Status":
                    out.append("DUPLICATE")
                elif hh == "Notes":
                    out.append((str(row.get("Notes") or "").strip()
                                + f" [archived by {TAG} from {name}: stale "
                                  f"twin of a row repaired on 2026-12-27]"
                                ).strip()[:3000])
                else:
                    out.append(row.get(hh, ""))
            rej.append(out)
            print(f"  {name}:{r}: archived as DUPLICATE ({key[:34]})")
        for r, _key in sorted(drop, reverse=True):
            ws.delete_rows(r)
            removed += 1
    return removed


# ── 5. the sardine row ──────────────────────────────────────────────────
SARDINES_URL_PART = "Richiamo%2026491_26492_26493_26494%20Sarde%20veneziana"
SARDINES_PRODUCT = ("Sarde alla veneziana (Venetian-style sardines with "
                    "sweet-and-sour onions), 250 g trays, lots 26491, 26492, "
                    "26493 and 26494")
SARDINES_PATHOGEN = "Histamine"
SARDINES_REASON = "Histamine above the regulatory limit"
SARDINES_NOTE = (
    "[morning fix 2026-12-29: re-queued by the Italian gap finder with the "
    "three defects corrected on 2026-12-28, because that correction was "
    "written into the workbook and not into the code. Pathogen was "
    "\"Istamina exceeding limit\" — Italian, and no alert word reached it; "
    "the offline enricher now reads \"istamin\". Reason carried \"(Recall "
    "ID 234)\", which appears nowhere on the notice, in its file name or "
    "in its URL — the extractor's format example filled with an ascending "
    "digit run; merge_master's placeholder floor now catches three-digit "
    "runs. Product was \"Sardines in tomato sauce\", which the notice does "
    "not describe] [original pathogen: \"Istamina exceeding limit\" (it)] "
    "[original reason (it): \"Istamina\"]")


def _fix_sardines(wb) -> int:
    n = 0
    for name in LIVE_SHEETS:
        if name not in wb.sheetnames:
            continue
        ws = wb[name]
        h = [c.value for c in ws[1]]
        if not {"URL", "Product", "Pathogen", "Reason", "Notes"} <= set(h):
            continue
        cols = {c: h.index(c) + 1
                for c in ("URL", "Product", "Pathogen", "Reason", "Notes")}
        for r in range(2, ws.max_row + 1):
            if SARDINES_URL_PART not in str(ws.cell(r, cols["URL"]).value or ""):
                continue
            ws.cell(r, cols["Product"]).value = SARDINES_PRODUCT
            ws.cell(r, cols["Pathogen"]).value = SARDINES_PATHOGEN
            ws.cell(r, cols["Reason"]).value = SARDINES_REASON
            cur = str(ws.cell(r, cols["Notes"]).value or "")
            if "morning fix 2026-12-29" not in cur:
                ws.cell(r, cols["Notes"]).value = (
                    cur.strip() + " " + SARDINES_NOTE).strip()[:3000]
            n += 1
            print(f"  {name}:{r}: sardine row repaired")
    return n


# ── 3 + 4. the two Pending rows that must leave Pending ─────────────────
#
# Archived, never deleted: each is appended to Rejected with the reason it
# was archived for, exactly as every other archived row is, and the Pending
# copy is dropped. Rejected is append-only, so a later pass can read why.
ARCHIVE = {
    "fda.gov/safety/recalls-market-withdrawals-safety-alerts/ready-pac-foods-inc-recalls-four-salad-kits-due-possible-health-risk-listeria-monocytogenes": (
        "Product and Reason are one Google News headline, so the row "
        "describes no recall; its URL is FDA's Ready Pac Foods notice of 8 "
        "February 2024 — a different firm, a different recall, two years "
        "outside the window — and the recall the headline describes "
        "(organicgirl 16 oz Baby Spring Mix, Listeria monocytogenes) has "
        "been published in Recalls since 2026-12-19 under its own FDA URL. "
        "Refused by publish-gate rule 6h as of 2026-12-29."),
    "recallswiss.admin.ch/customer-access/#recalls/1225": (
        "DUPLICATE of the published row BLV (CH) 2026-12-23, \"Barkat Cash "
        "& Carry GmbH\", cinnamon powder (Zimtpulver) 100 g lot 2026030, "
        "Pathogen \"Lead (heavy metal)\", URL "
        "blv.admin.ch/de/newnsb/Jkelbg0yBRXO — the FSVO's other URL for "
        "this same notice. With the German spelling of lead now in "
        "pipeline/enrich_pending_offline.py the Pathogen fills as \"Lead "
        "(heavy metal)\" and merge_master._near_dup_key matches the two "
        "rows exactly; the key returned \"\" while Pathogen was empty, "
        "which is why nine reviewer-1 passes argued about scope instead. "
        "Heavy metals are in scope and the url-guard was right to refuse "
        "every one of those nine rejections."),
}


def _archive_pending(wb) -> int:
    pend = wb["Pending"]
    rej = wb["Rejected"]
    hp = [c.value for c in pend[1]]
    hr = [c.value for c in rej[1]]
    iu = hp.index("URL") + 1
    drop = []
    for r in range(2, pend.max_row + 1):
        key = _k(pend.cell(r, iu).value)
        if key in ARCHIVE:
            drop.append((r, key))
    for r, key in drop:
        row = {h: pend.cell(r, i + 1).value for i, h in enumerate(hp) if h}
        out = []
        for h in hr:
            if h == "RejectionReason":
                out.append(ARCHIVE[key])
            elif h == "RejectedBy":
                out.append(TAG)
            elif h == "Status":
                out.append("rejected")
            elif h == "Notes":
                out.append((str(row.get("Notes") or "").strip()
                            + f" [archived by {TAG}]").strip()[:3000])
            else:
                out.append(row.get(h, ""))
        rej.append(out)
        print(f"  Pending:{r}: archived to Rejected ({key[-26:]})")
    for r, _ in sorted(drop, reverse=True):
        pend.delete_rows(r)
    return len(drop)


def main() -> int:
    import openpyxl
    wb = openpyxl.load_workbook(XLSX)
    print(f"{TAG}: repairing {XLSX}")
    t = _translate_products(wb)
    u = _archive_recalls_duplicates(wb)
    s = _fix_sardines(wb)
    a = _archive_pending(wb)
    wb.save(XLSX)
    wb.close()

    from pipeline.merge_master import mirror_json_from_xlsx
    mirror_json_from_xlsx(XLSX, JSON_OUT)

    print(f"\ntranslated={t} recalls_duplicates={u} sardines={s} pending_archived={a}")

    # 6. the four missed RappelConso recalls, through the real code path.
    print(f"\n{TAG}: queueing tools/rows_2026_12_29.json")
    rc = subprocess.call([sys.executable, str(ROOT / "tools" / "add_manual_row.py"),
                          str(ROWS_JSON), "--xlsx", str(XLSX)])
    if rc != 0:
        print(f"add_manual_row.py exited {rc}")
        return rc
    print(f"{TAG}: done")
    return 0


if __name__ == "__main__":                              # pragma: no cover
    raise SystemExit(main())
