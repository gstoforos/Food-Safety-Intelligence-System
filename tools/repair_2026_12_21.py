# -*- coding: utf-8 -*-
"""Morning fix 2026-12-21.

THE ONE THAT MATTERED
---------------------
It is not in this script. The W51 weekly report that shipped at 04:27 UTC
this morning said its period was "18 Nov - 20 Dec 2026 - 33 days", called
itself a bridge edition, and put -77% in the per-day comparison the 11:00
subscriber email prints. W51 is Mon 14 - Sun 20 December: seven days.

The cause was one row, and it was CORRECT. The 2026-12-20 pass fixed a
Ruokavirasto row whose Date said 2026-12-18 when the notice is headed
"Paivitys 18.11.2026", so the Date became 2026-11-18. The row keeps the
`report_week` stamp W51 it was promoted under — that is what the stamp is
FOR: merge_master.compute_report_week() attributes a late-arriving row to
the report that first published it, however old the row's own Date.
_display_window() then derived the period header from min(Date) across the
stamped rows, widening a seven-day week by thirty-two days.

Fixed in docs/build_weekly_report_afts.py, not here: the widening now
applies only to BRIDGE_WEEK_END (2026-09-06), the one week that really does
cover ten days. No row was touched for it, because no row was wrong.

WHAT THIS SCRIPT DOES
---------------------
1. FOUR PUBLISHED PRODUCTS IN TWO LANGUAGES AT ONCE.
   Measured on this morning's register: four Recalls rows carry a RASFF
   subject with the notifying country's national text, a run of four or five
   slashes, and then the English text — all in the published Product field.
   The newest went live on 18 December:

     Obecnosc bakterii Salmonella z grupy O:8 (C2-C3) w probkach skorek z
     szyjek drobiowych////Presence of Salmonella bacteria from group O:8
     (C2-C3) in poultry meat cuts

   split_bilingual() refused the split because it required
   looks_non_english() to confirm the discarded half, and detect_language()
   needs two function-word hits from a fixed list that Polish and Italian
   subjects clear only by luck. product_needs_english() missed the same four
   rows for the same reason, so no [needs cleanup] stamp was ever written and
   the Morning Fix never saw them. Both are fixed in pipeline/_language.py:
   a run of four or more slashes is itself the language boundary.

   Here the four live rows get the English half, with the regulator's full
   bilingual subject kept in Notes as [original product: ...]. The RASFF
   row format is untouched: Company and Brand still read
   "Notification 2026.xxxxx".

2. PENDING: two rows whose own text was not in English.
   * Fodevarestyrelsen (DK) chamomile tea. Pathogen read "Pyrrolizidin
     alkaloider exceeding limit" - Danish - and NO subscriber alert can
     reach it; the English "Pyrrolizidine alkaloids exceeding limit" is
     already in tools/alert_vocab.py and reaches the "Pyrrolizidine
     alkaloids" alert, so the vocabulary needed nothing and the translation
     was the whole fix. Reason carried an untranslated Danish sentence in
     the middle of two English ones. Product said bare "Chamomile"; the
     notice, read 2026-12-21, names Clipper Chamomile tea, 20 bags, lot
     L14 135, best before 10.11.2028.
   * Ministero della Salute (IT) lithium drops. Reason was wholly in
     Italian. www.salute.gov.it served this run a bot-protection
     interstitial instead of the PDF, so the Italian was translated as
     written and NOTHING was added to the row: no fact here comes from
     anywhere but the row's own Reason.

   Both then pass the publish gate, so promote_gate_passing publishes them.

NOT CHANGED, DELIBERATELY
-------------------------
* The Ruokavirasto row's W51 stamp. See above: the stamp is right.
* Pending "Alcoholic aperitif" (Tantan Srl, 11 Dec). Its hazard reads
  "Possible microbial alteration with fermentation" and no alert reaches it.
  Spoilage of an alcoholic aperitif is quality, which is out of scope, so
  inventing a vocabulary term for it would publish an out-of-scope row.
  Left in Pending for the operator.
* docs/2026-W52.html, the OPEN week. Built and committed by the 04:27
  offline promote because offline-enrich-and-promote.yml passes
  --this-week-end "$(date +%F)" and anchor_for() maps any day to ITS week's
  Sunday, so the week containing today is always built. It is not in
  weekly-index.json and reads "No recalls". Long-standing - W50 appeared on
  Mon 7 Dec and W51 on Mon 14 Dec the same way - and changing the week
  selection would move what the index and the latest-pointer see, which is
  not a change to make in the same pass as a weekly-header fix.

Held by tests/test_morning_fix_2026_12_21.py.
"""
from __future__ import annotations

import sys
from pathlib import Path
from typing import Dict

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
TODAY = "2026-12-21"
STAMP = f"morning fix {TODAY}"

STAMPS = ("[needs cleanup: Product not in English]",
          "[needs cleanup: Company/Brand not in English]",
          "[needs cleanup: Reason not in English]")

# ── 1. Published RASFF rows: the English half of a bilingual subject ──────
#
# Keyed on the notification URL, which is unique in Recalls. The value is
# the English half exactly as the regulator wrote it. This is a CROSS-CHECK,
# not the instruction: the sweep below takes its value from
# split_bilingual(), and refuses to write if the two disagree on any of the
# four Products measured this morning.
EXPECTED_PRODUCT: Dict[str, str] = {
    "rasff-window/screen/notification/894016":
        "Presence of Salmonella bacteria from group O:8 (C2-C3) in poultry "
        "meat cuts; country of origin: Poland",
    "rasff-window/screen/notification/888277":
        "exceedance of the maximum permitted level (MPL) for ochratoxin A "
        "in dried raisins; country of origin: Uzbekistan",
    "rasff-window/screen/notification/880636":
        "Possible fungal contamination in a food supplement for pediatric "
        "subjects",
    "rasff-window/screen/notification/865251":
        "Ochratoxin A levels exceeding limits in dried white figs",
}

import re  # noqa: E402  — used by the divider sweep below

# A run of four or more slashes: the divider a regulator leaves when it
# concatenates its national subject with the English one.
_DIVIDER = re.compile(r"/{4,}")

_DIVIDER_NOTE = (
    "This field carried the notifying country's national subject, a run of "
    "4-5 slashes and then the English subject, all in one value. "
    "split_bilingual() refused the split because it demanded "
    "looks_non_english() on the discarded half and the Polish/Italian "
    "function-word lists do not reach two hits; product_needs_english() "
    "missed it for the same reason, so no cleanup stamp was ever written. "
    "A 4+-slash run is now a language boundary on its own "
    "(pipeline/_language.py). RASFF row format untouched: Company and Brand "
    "still read 'Notification <id>'")

# ── 2. Pending rows whose own text was not in English ────────────────────
PENDING_FIXES: Dict[str, Dict[str, str]] = {
    "tilbagekald-kamille-the": {
        "Product": ("Clipper Chamomile tea (CT Chamomile 20est NRC), 20 tea "
                    "bags, lot L14 135, best before 10.11.2028"),
        "Pathogen": "Pyrrolizidine alkaloids exceeding limit",
        "Reason": ("High content of pyrrolizidine alkaloids (PA) in the "
                   "product. Foods with a high content of pyrrolizidine "
                   "alkaloids can be harmful to you if you eat or drink "
                   "them often. It is important to limit our intake of "
                   "these substances."),
        "_note": ("Pathogen was Danish ('Pyrrolizidin alkaloider'), which no "
                  "subscriber alert can reach; the English term is already "
                  "in tools/alert_vocab.py, so the translation was the whole "
                  "fix and the vocabulary needed nothing. Reason carried an "
                  "untranslated Danish sentence between two English ones. "
                  "Product said bare 'Chamomile'; product name, lot and "
                  "best-before read off the Fodevarestyrelsen notice "
                  "2026-12-21"),
        "_orig": ('[original reason (da): "Fodevarer med et hojt indhold af '
                  'pyrrolizin alkaloider kan vaere skadelige for dig, hvis '
                  'du spiser eller drikker dem ofte."] '
                  '[original pathogen (da): "Pyrrolizidin alkaloider '
                  'exceeding limit"]'),
    },
    "Gocce%20di%20Litio%20spray": {
        "Reason": ("Withdrawal of the product from the market because of the "
                   "presence of an unauthorized substance (lithium) in food "
                   "supplements."),
        "_note": ("Reason was wholly in Italian. www.salute.gov.it served "
                  "this run a bot-protection interstitial instead of the "
                  "recall PDF, so the Italian was translated exactly as the "
                  "row carried it and no fact was added from anywhere else"),
        "_orig": ('[original reason (it): "Ritiro dal mercato del prodotto '
                  'per presenza di una sostanza non autorizzata (litio) in '
                  'integratori alimentari."]'),
    },
}


def _cells(ws) -> Dict[str, int]:
    head = [str(c.value) for c in ws[1]]
    return {name: head.index(name) + 1 for name in head}


def _strip_stamps(notes: str) -> str:
    if notes.strip().lower() in ("", "nan", "none"):
        return ""
    for stamp in STAMPS:
        notes = notes.replace(stamp, "")
    return " ".join(notes.split())


def _find(ws, col, marker: str):
    marker = marker.lower()
    return [r for r in range(2, ws.max_row + 1)
            if marker in str(ws.cell(r, col["URL"]).value or "").strip().lower()]


def _apply(ws, col, r, spec: Dict[str, str], note: str, orig: str) -> bool:
    notes = str(ws.cell(r, col["Notes"]).value or "")
    if STAMP in notes:
        return False
    bits = [_strip_stamps(notes)]
    wrote = False
    for field in ("Source", "Company", "Brand", "Product", "Pathogen",
                  "Reason"):
        if field not in spec:
            continue
        old = str(ws.cell(r, col[field]).value or "")
        new = str(spec[field])
        if old != new:
            bits.append(f"[original {field.lower()}: {old}]")
            ws.cell(r, col[field]).value = new
            wrote = True
    if not wrote:
        return False
    if orig:
        bits.append(orig)
    bits.append(f"[{STAMP}: {note}]")
    ws.cell(r, col["Notes"]).value = " ".join(b for b in bits if b)
    if "LastUpdated" in col:
        ws.cell(r, col["LastUpdated"]).value = TODAY
    return True


def fix_bilingual_fields(wb) -> int:
    """Every field in every sheet that carries a 4+-slash language divider.

    Driven by split_bilingual() rather than a table, because the defect is a
    SHAPE and the brief is to fix every instance of it. Each write is
    guarded three ways: the splitter must return something, that something
    must carry no divider of its own, and it must be substantial. The four
    Products measured this morning are also checked against EXPECTED_PRODUCT
    below, so the splitter and this script cannot drift apart unnoticed.
    """
    from pipeline._language import split_bilingual

    done = 0
    for name in ("Recalls", "Pending", "Weekly_Review", "Weekly_Rejected"):
        if name not in wb.sheetnames:
            continue
        ws = wb[name]
        col = _cells(ws)
        if "Notes" not in col:
            continue
        for r in range(2, ws.max_row + 1):
            url = str(ws.cell(r, col["URL"]).value or "") if "URL" in col else ""
            spec: Dict[str, str] = {}
            for field in ("Product", "Company", "Brand", "Reason", "Pathogen"):
                if field not in col:
                    continue
                value = str(ws.cell(r, col[field]).value or "")
                if not _DIVIDER.search(value):
                    continue
                english = split_bilingual(value)
                if not english or _DIVIDER.search(english) or len(english) < 20:
                    raise SystemExit(
                        f"{name}:{r} {field}: split_bilingual() returned "
                        f"{english!r} for a divider string — refusing to "
                        f"write a value this script cannot vouch for")
                if field == "Product":
                    for marker, expected in EXPECTED_PRODUCT.items():
                        if marker in url.lower() and english != expected:
                            raise SystemExit(
                                f"{name}:{r} Product: split_bilingual() "
                                f"returns {english!r}, this script expects "
                                f"{expected!r} — refusing to write")
                spec[field] = english
            if spec and _apply(ws, col, r, spec, _DIVIDER_NOTE, ""):
                done += 1
                print(f"  {name}:{r} {'+'.join(spec)} -> English half "
                      f"({url[-24:]})")
    return done


def fix_pending_language(wb) -> int:
    """Two Pending rows translated against the row's own text / the notice."""
    ws = wb["Pending"]
    col = _cells(ws)
    done = 0
    for marker, spec in PENDING_FIXES.items():
        hits = _find(ws, col, marker)
        if len(hits) > 1:
            raise SystemExit(
                f"expected at most 1 Pending row for {marker!r}, found "
                f"{len(hits)} — main has moved; nothing written")
        if not hits:
            print(f"  Pending: {marker} not present (already promoted) — skipped")
            continue
        if _apply(ws, col, hits[0], spec, spec["_note"], spec.get("_orig", "")):
            done += 1
            print(f"  Pending: {marker} translated")
    return done



# ── 3. Pending rows blocked on a field the authority page supplies ────────
#
# Each value below was read off the regulator's own notice in this run. A
# field the notice does not give stays EMPTY — nothing here is inferred.
PENDING_FROM_NOTICE: Dict[str, Dict[str, str]] = {
    # Tier 1 botulism row that has sat in Pending since 14 Dec with Company
    # empty and a news HEADLINE in both Product and Reason ("...- AOL.co.uk").
    # FDA notice read 2026-12-21. The register already publishes this hazard
    # from this regulator: Prime Food Processing dried herring (2026-06-04),
    # Terra Medi Hellas Meze herring (2026-05-14), Shining Sea Ma Cohen's
    # kippered herring (2026-05-08), Prime Food Processing dried croaker
    # (2026-02-05) — all Clostridium botulinum, all "uneviscerated".
    "zenith-foods-llc-issues-alert-uneviscerated-bakreu-dried-goby": {
        "Date": "2026-12-11",
        "Source": "FDA",
        "Company": "Zenith Foods LLC",
        "Brand": "Bakreu",
        "Product": ("BAKREU Dried Goby, 250 g plastic package, production "
                    "date 06/19/2026"),
        "Reason": ("The product was found to be improperly eviscerated. "
                   "Uneviscerated fish have been linked to outbreaks of "
                   "botulism because Clostridium botulinum spores "
                   "concentrate in the viscera. No illnesses reported."),
        "_note": ("Company was empty and Product and Reason both held the "
                  "news headline the row was discovered through. Company, "
                  "brand, pack size, production date and the reason read off "
                  "the FDA notice 2026-12-21. Date is the FDA publish date "
                  "(company announcement 2026-12-09), the convention every "
                  "other uneviscerated-fish row in this register follows. "
                  "Source said 'FDA (via Google News)' — a DISCOVERY CHANNEL, "
                  "which the publish gate refuses and rightly: the notice on "
                  "the row's own URL is the FDA's own, so the regulator is "
                  "FDA and the channel stays in Notes, where the gap finder "
                  "already recorded it. Distribution: nationwide, retail"),
        "_orig": "",
    },
    # Date empty, so the gate refused it. FDA notice read 2026-12-21: the
    # company announcement and the FDA publish date are both 19 December —
    # INSIDE this sweep's window, and the only in-scope recall of the window
    # the register did not hold.
    "organicgirl-recalls-limited-quantity-16-ounce-baby-spring-mix": {
        "Date": "2026-12-19",
        "Product": ("organicgirl Baby Spring Mix, NET WT 16 oz (454 g), UPC "
                    "0 95203 00124 0, product code B224329-002BO7S, use-by "
                    "Dec 21 2026; 400 cases"),
        "Brand": "organicgirl",
        "Reason": ("Potential contamination with Listeria monocytogenes. "
                   "Distributed in CA, WA, OR, IA, ID and PA."),
        "_note": ("Date was empty and Product and Reason both held the "
                  "notice's headline. Date, pack size, UPC, product code, "
                  "use-by, case count and distribution read off the FDA "
                  "notice 2026-12-21; company announcement and FDA publish "
                  "date are both 2026-12-19. Tier is left as scraped — "
                  "pipeline/_pathogen_scope.enforce_tier1() forces Listeria "
                  "monocytogenes to Tier 1 at promote time"),
        "_orig": "",
    },
    # Pathogen empty. FSAI's listing and its alert page, read 2026-12-21,
    # both carry the truncated slug "...-Pork-Apple-Sau" — that is FSAI's own
    # URL, not a scraper truncation, so R3 is satisfied as it stands.
    "recall-of-a-batch-of-tesco-finest-6-pork-apple-sau": {
        "Date": "2026-12-02",
        "Company": "Tesco",
        "Brand": "Tesco Finest",
        "Product": ("Tesco Finest 6 Pork & Apple Sausages, 454 g, batch "
                    "L10 23082, use-by 06/12/2026 (approval number IE 409 EC)"),
        "Pathogen": "Foreign body",
        "Reason": ("The batch is being recalled due to the possible presence "
                   "of plastic pieces; consumers are advised not to eat the "
                   "implicated batch."),
        "_note": ("Pathogen was empty and Company held the PRODUCT name. "
                  "Hazard, pack size, batch code, use-by, approval number and "
                  "date read off the FSAI alert page 2026-12-21, which "
                  "confirms reviewer 1's 'foreign body (plastic)'. FSAI names "
                  "NO manufacturer, only country of origin Ireland, so "
                  "Company is the retailer named on the notice — the "
                  "operator's call to overrule"),
        "_orig": "",
    },
}


def fix_pending_from_notice(wb) -> int:
    """Fill the blocked field from the regulator's own notice."""
    ws = wb["Pending"]
    col = _cells(ws)
    done = 0
    for marker, spec in PENDING_FROM_NOTICE.items():
        hits = _find(ws, col, marker)
        if len(hits) > 1:
            raise SystemExit(
                f"expected at most 1 Pending row for {marker!r}, found "
                f"{len(hits)} — main has moved; nothing written")
        if not hits:
            print(f"  Pending: {marker[:46]} not present — skipped")
            continue
        r = hits[0]
        if "Date" in spec and "Date" in col:
            cur = str(ws.cell(r, col["Date"]).value or "").strip()
            if cur[:10] != spec["Date"]:
                ws.cell(r, col["Date"]).value = spec["Date"]
        if _apply(ws, col, r, spec, spec["_note"], spec.get("_orig", "")):
            done += 1
            print(f"  Pending: {marker[:46]} completed from the notice")
    return done


def main() -> int:
    import openpyxl

    if not XLSX.exists():
        print(f"no workbook at {XLSX}")
        return 1
    wb = openpyxl.load_workbook(XLSX)
    n = 0
    n += fix_bilingual_fields(wb)
    n += fix_pending_language(wb)
    n += fix_pending_from_notice(wb)
    if n:
        wb.save(XLSX)
        print(f"{STAMP}: {n} row(s) written to {XLSX}")
    else:
        print(f"{STAMP}: nothing to write (already applied)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
