# -*- coding: utf-8 -*-
"""Morning fix pass 2026-11-29 — data repairs, scripted so the gate can re-run them.

Run with no arguments. tools/rebase_and_verify.py re-runs every
tools/repair_*.py it finds in the code zip WITH NO ARGUMENTS against main's
current workbook, so this script writes by default and is a no-op the
second time it runs.

WHAT WAS WRONG ON MAIN AT 08e7a48c
──────────────────────────────────
THE SUITE WAS RED: 3 failures, 3 separate causes. Every calendar item for a
Sunday was present (all seven daily bots committed today; weekly-summary-
latest.json correctly still points at W47, the last CLOSED week).

FINDING 1 — A RECALL BOTH PUBLISHED AND ARCHIVED-AS-ALLERGEN, AND TWO
LEXICON DEFECTS UNDER IT (1 failure). MAPAQ QC's notice of 27.11.2026,
"Présence possible de morceaux de métal dans les coquilles du pêcheur ...
Les Poissonneries Odessa inc.", is PUBLISHED in Recalls (added by hand by
yesterday's pass from an efoodalert digest) and simultaneously sits in
Weekly_Rejected as "allergen: Undeclared allergen — out of scope (Rule B
reject)". Two defects produced that:

  (a) FOREIGN_MATTER had a bare noun for glass in ELEVEN languages and for
      plastic in THIRTEEN, and for metal in TWO (Italian, Greek). So
      "morceaux de verre" matched on bare "verre" and "morceaux de métal" —
      the ordinary French phrasing, used by both RappelConso and MAPAQ —
      matched nothing at all. Bare English "metal" matched nothing either.

  (b) Every in-scope ACCEPT in gap_finder/rules.classify() reads
      pathogen+reason (the hazard text). The allergen REJECT read
      pathogen+reason+PRODUCT. So the one branch that throws a recall away
      could see a field no branch that keeps it could — and a
      news-discovered row is exactly where the regulator's headline lands
      in Product. This row's Pathogen was "poisson"; with (a) fixed it
      STILL rejected.

Fixing (a) then exposed (c): the bare-material context guard discarded the
WHOLE foreign-matter match when the term it happened to be handed was a
bare noun, even if an unambiguous term in the same text also matched.
_contains_any returns the first needle out of a SET, so "fremmedlegeme av
metall" was a recall or nothing depending on PYTHONHASHSEED. All three are
fixed in pipeline/gap_finder/rules.py and pinned by
tests/test_morning_fix_2026_11_29.py.

FINDING 2 — THE PIPELINE HAD A REAL RECALL AND THREW IT AWAY, ON A
VOCABULARY GAP. The highest-cost item of the day, and it is not one of the
3 failures — nothing in the suite was watching. Mattilsynet's notice of
26.11.2026 recalls ELEVEN variants of Monster Energy in 500 ml cans
because the importer's own checks found L-karnitin-L-tartrat, "et stoff som
ikke er godkjent for bruk i energidrikker i Norge". The row sat in
Weekly_Rejected WITH MATTILSYNET'S OWN PER-RECALL URL ON IT, archived
"unknown: No matching hazard category". The publish gate's chemical class
carried unapproved-additive wording in English, French, German, Italian,
Spanish and Japanese and in NO Nordic language, and had no generic
"unapproved SUBSTANCE" form in ANY language — English included. Same
source, same hazard class, one language over from the chlorpyrifos gap
fixed on 2026-11-23. The register has published this class from CFIA all
along (Cold Grind organic turmeric, "non-permitted colour", 2026-11-12).

FINDING 3 — A PUBLISHED ROW THAT IS NOT FOOD (1 failure, indirectly).
FDA 2026-11-27, Laub's Feeding & Cubing, "Grade A Mini Hay Cubes",
Clostridium botulinum, Tier 1, is PUBLISHED in Recalls. The FDA page says
"Product Type: Animal & Veterinary / Livestock Feed", the illnesses and
deaths it reports are in horses and goats, and it names no human food. R1
is food only. Removed here. Note the asymmetry the same listing shows: the
OC Raw freeze-dried chicken hearts recall of the same day (Salmonella, pet
food) was correctly never queued, so the food-only gate is not uniformly
broken — this row reached Recalls through the FDA HTML fallback, whose
Notes say "claude-check needs to enrich Date+Pathogen".

FINDING 4 — A MANGLED ROW THE GAP-FINDER RE-ADDS EVERY NIGHT (1 failure).
Pending carried Company 'Specialist toddler milk' / Product 'due to the
presence of ...' — the MPI media-release headline split at "recalled", the
second half truncated mid-title by the search snippet it came from. This is
the row yesterday's pass repaired in place and promoted: the recall is
PUBLISHED as Nestlé New Zealand Limited / Alfamino Junior 1+ Years
(cereulide), on MPI's own per-recall URL. The DDGS gap-finder rediscovered
the MEDIA-RELEASE url at 00:11 today and queued it again, because dedup is
URL-keyed and the published copy carries the per-recall URL instead, while
the near-duplicate rule keys on (source, company, pathogen) and the mangled
Company defeats it. Archiving the media-release URL with a TERMINAL
"duplicate_of_published" verdict is what stops the nightly churn:
load_rejected_urls reads Rejected and Weekly_Rejected, not Pending.

FINDING 5 — TWO MORE PENDING ROWS THAT CANNOT EVER PUBLISH.
  * NVWA row, URL https://www.nvwa.nl/zoeken — the site SEARCH page, not a
    per-recall notice (R3). Company and Brand both read "Zoeken" (Dutch for
    "search") and Product reads "NVWA"; the row is page furniture with no
    Date. url-guard had REFUSED reviewer 1's rejection of it on the grounds
    that "the official URL is on the row" — a search page on an official
    host is not an official recall page, and that refusal is why the row
    survived. Archived as "not a recall notice".
  * Ministero della Salute row, Gaia Srl / Frolle del Nonno, Pathogen
    "Undeclared allergens", Reason "Mandorle non dichiarate" — undeclared
    almonds. Allergen-only, out of scope under R6. Archived.

NOT CHANGED, DELIBERATELY
─────────────────────────
  * The FSAI (IE) candy-canes row stays in Pending. The confirm agent holds
    it for "no recalling firm on the row", and that hold is CORRECT: the
    FSAI notice (Alert Notification 2026.69, 19 November 2026) was read in
    full today and NAMES NO RECALLING FIRM. "Card Factory" appears on it
    only as the shop the batch was sold in ("sold in Card Factory stores")
    and in image alt text. Inventing a firm from a URL slug is the one
    unforgivable error, so the field stays empty and the row is annotated
    so the next pass does not re-chase it. George's decision is recorded in
    READ-ME-FIRST.md.
  * 15 live "[needs cleanup: …]" stamps in Weekly_Review (all RappelConso,
    French Products). Weekly_Review is not published; the stamps are the
    designed hand-off from the model-less promoter to this pass, and they
    are translated when the row promotes. Recalls itself carries ZERO live
    stamps today, and every Product published in the last 26 h was read by
    hand.
  * docs/2026-W48.html. W48 is the OPEN ISO week (23–29 Nov, ending today);
    the pipeline rebuilds it twice daily as a rolling page and
    weekly-summary-latest.json correctly still points at W47. Shipping the
    open week is forbidden.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
JSON_PATH = ROOT / "docs" / "data" / "recalls.json"

STAMP = "morning fix pass 2026-11-29"


def _norm(v) -> str:
    return " ".join(str(v or "").split()).strip().lower()


def _append_note(row_notes, note: str) -> str:
    """Append `note` once, keyed on its own first 60 characters.

    The script has to be a no-op the second time it runs, because
    tools/rebase_and_verify.py re-runs it.
    """
    notes = str(row_notes or "")
    if notes.lower() == "nan":
        notes = ""
    if note[:60] in notes:
        return notes
    return (notes.strip() + " " + note).strip()


# ── the four rows this pass acts on, keyed by URL ─────────────────────────
U_ODESSA = ("https://www.quebec.ca/nouvelles/actualites/details/mise-en-garde-"
            "a-la-population-presence-possible-de-morceaux-de-metal-dans-les-"
            "coquilles-du-pecheur-preparees-et-vendues-par-lentreprise-les-"
            "poissonneries-odessa-inc-73239")
U_MONSTER = ("https://www.mattilsynet.no/tilbakekallinger/11-varianter-av-"
             "monster-energy-i-500-ml-bokser-tilbakekalles-pa-grunn-av-"
             "innhold-av-et-ulovlig-stoff")
U_HAY = ("https://www.fda.gov/safety/recalls-market-withdrawals-safety-alerts/"
         "laubs-feeding-cubing-inc-expands-recall-grade-mini-hay-cubes-and-"
         "mini-3-way-mix-hay-cubes-because")
U_MPI_PR = ("https://www.mpi.govt.nz/news/media-releases/specialist-toddler-"
            "milk-recalled-due-to-the-presence-of-cereulide")
U_NVWA = "https://www.nvwa.nl/zoeken"
U_GAIA = ("https://www.salute.gov.it/new/sites/default/files/external_data/"
          "avvisi_sicurezza_alimentare/RICHIAMO_INGFROSARBOX_1795438951.pdf")
U_FSAI = ("https://www.fsai.ie/news-and-alerts/food-alerts/recall-of-a-batch-"
          "of-card-factory-candy-canes")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--xlsx", default=str(XLSX))
    # IT WRITES BY DEFAULT. tools/rebase_and_verify.py re-runs every
    # tools/repair_*.py with NO ARGUMENTS; a script needing --apply would be
    # a silent no-op inside the gate and the gate would zip main's
    # unrepaired workbook with a green suite and nothing to say so.
    ap.add_argument("--dry-run", action="store_true",
                    help="report only, write nothing")
    ap.add_argument("--apply", action="store_true",
                    help="accepted and ignored — writing is the default")
    args = ap.parse_args()

    import openpyxl
    from pipeline import merge_master as mm

    path = Path(args.xlsx)
    # openpyxl in place, cell by cell, NOT a pandas round-trip: re-serialising
    # every sheet through pandas rewrites the Date column as timestamps and
    # drops the archive sheets' own types.
    wb = openpyxl.load_workbook(path)
    changed = 0
    report: list[str] = []

    def _sheet(name):
        if name not in wb.sheetnames:
            return None, {}
        ws = wb[name]
        hdr = {str(c.value): c.column for c in ws[1] if c.value is not None}
        return ws, hdr

    def _get(ws, hdr, row, col):
        if col not in hdr:
            return None
        v = ws.cell(row=row, column=hdr[col]).value
        return "" if v is None or str(v).lower() == "nan" else str(v)

    def _set(ws, hdr, row, col, value):
        if col in hdr:
            ws.cell(row=row, column=hdr[col]).value = value

    def _rows_at(ws, hdr, url):
        if ws is None or "URL" not in hdr:
            return []
        target = mm._normalize_url_for_dedup(url)
        return [r for r in range(2, ws.max_row + 1)
                if mm._normalize_url_for_dedup(
                    _get(ws, hdr, r, "URL") or "") == target]

    def _archive(src_ws, src_hdr, row, reason: str, note: str):
        """Copy a live row into Rejected with a TERMINAL verdict.

        load_rejected_urls reads Rejected and Weekly_Rejected ONLY, so a
        verdict written on the Pending row alone is invisible to the
        ingest guard and the gap-finder re-queues the row the next night.
        """
        rej, rhdr = _sheet("Rejected")
        if rej is None:
            return False
        if _rows_at(rej, rhdr, _get(src_ws, src_hdr, row, "URL") or ""):
            return False                       # already archived — no-op
        out = rej.max_row + 1
        for col, idx in rhdr.items():
            if col in src_hdr:
                rej.cell(row=out, column=idx).value = _get(
                    src_ws, src_hdr, row, col)
        _set(rej, rhdr, out, "Status", "rejected")
        _set(rej, rhdr, out, "RejectedBy", STAMP)
        _set(rej, rhdr, out, "RejectedAt", "2026-11-29")
        _set(rej, rhdr, out, "RejectReason", reason)
        _set(rej, rhdr, out, "Notes",
             _append_note(_get(rej, rhdr, out, "Notes"), note))
        return True

    # ── 0. the two operator-verified rows, through the real code path ────
    #
    # tools/add_manual_row.py hands them to merge_master.append_to_pending,
    # so they get the same dedup, validation and review stages as a scraped
    # row. Called from HERE rather than by hand because rebase_and_verify
    # re-runs this script and nothing else.
    if not args.dry_run:
        import subprocess
        rows_json = ROOT / "tools" / "manual_rows_2026_11_29.json"
        if rows_json.exists():
            r = subprocess.run(
                [sys.executable, str(ROOT / "tools" / "add_manual_row.py"),
                 str(rows_json)],
                cwd=str(ROOT), capture_output=True, text=True)
            tail = [ln for ln in r.stdout.splitlines() if ln.strip()][-8:]
            print("add_manual_row: " + " | ".join(tail))
            if r.returncode != 0:
                print("add_manual_row FAILED:\n" + r.stdout[-4000:]
                      + "\n" + r.stderr[-2000:])
                return 1
            # append_to_pending wrote the workbook; reload before editing.
            wb = openpyxl.load_workbook(path)

    # ── 1. FINDING 1: the Odessa archive row stops contradicting ─────────
    wr, wrh = _sheet("Weekly_Rejected")
    for r in _rows_at(wr, wrh, U_ODESSA):
        cur = _get(wr, wrh, r, "RejectionReason") or ""
        if "SUPERSEDED" in cur:
            continue
        _set(wr, wrh, r, "RejectionReason",
             "[SUPERSEDED 2026-11-29 — this archive row calls a FOREIGN-METAL "
             "recall an out-of-scope allergen. MAPAQ's own headline reads "
             "'Présence possible de morceaux de métal dans les coquilles du "
             "pêcheur'; the row's Pathogen was 'poisson', and the allergen "
             "lexicon could read the Product field while every in-scope "
             "accept could not. The recall is PUBLISHED in Recalls on this "
             "same URL and the published copy is what the register says. "
             "Both causes fixed today in pipeline/gap_finder/rules.py "
             "(bare metal nouns; allergen-reject haystack asymmetry) and "
             "pinned by tests/test_morning_fix_2026_11_29.py. Kept as the "
             "audit trail of the original refusal.] " + cur)
        _set(wr, wrh, r, "Reviewed", "SUPERSEDED")
        changed += 1
        report.append("  FINDING 1  Odessa archive row marked SUPERSEDED")

    # ── 2. FINDING 2: the Monster Energy archive row stops contradicting ─
    #
    # The replacement row is queued at step 0 and publishes through the
    # ordinary promoter ("No matching hazard category" is in
    # merge_master.REPAIRABLE_DEFECTS, and as of today in
    # promote_gate_passing.SUPERSEDE_IF too). Mark the archive copy here so
    # the register never holds both at once.
    for r in _rows_at(wr, wrh, U_MONSTER):
        cur = _get(wr, wrh, r, "RejectionReason") or ""
        if "SUPERSEDED" in cur:
            continue
        _set(wr, wrh, r, "RejectionReason",
             "[SUPERSEDED 2026-11-29 — archived 'No matching hazard category' "
             "on a VOCABULARY GAP, not on the recall. Mattilsynet's own "
             "per-recall URL was already on this row. The gate's chemical "
             "class had unapproved-additive wording in six languages, none "
             "of them Nordic, and no generic 'unapproved substance' form in "
             "any language; 'innhold av et ulovlig stoff' and 'ikke er "
             "godkjent for bruk' therefore matched nothing. Vocabulary fixed "
             "today in pipeline/_publish_gate.py. The recall is re-queued "
             "with the fields read off the notice. Kept as the audit trail.] "
             + cur)
        _set(wr, wrh, r, "Reviewed", "SUPERSEDED")
        changed += 1
        report.append("  FINDING 2  Monster Energy archive row marked SUPERSEDED")

    # ── 3. FINDING 3: the hay cubes are not food ─────────────────────────
    #
    # Archives are append-only, so the row is copied to Rejected with its
    # verdict BEFORE it leaves Recalls. The commit message must carry
    # `remove-rows` or tools/rebase_and_verify.py refuses the run.
    rec, rech = _sheet("Recalls")
    for r in sorted(_rows_at(rec, rech, U_HAY), reverse=True):
        _archive(rec, rech,  r,
                 "not a food product: out of scope (R1 — food only). The FDA "
                 "page states 'Product Type: Animal & Veterinary / Livestock "
                 "Feed'; the illnesses and deaths it reports are in horses "
                 "and goats and it names no human food.",
                 f"[{STAMP}: REMOVED FROM Recalls as not a food. Read on the "
                 f"FDA page today: 'Product Type: Animal & Veterinary / "
                 f"Livestock Feed'; the hazard sentence reads 'leading to "
                 f"severe and potentially fatal toxicity in animals that "
                 f"consume contaminated food'; species named are horses and "
                 f"goats; no human illness, human exposure or human food "
                 f"appears anywhere on it. It had been published at Tier 1 "
                 f"(tier-guard forces Clostridium botulinum to Tier 1), so a "
                 f"livestock-feed recall was sitting at the top of the "
                 f"register's severity scale. It arrived through the FDA HTML "
                 f"fallback — its own Notes say 'claude-check needs to enrich "
                 f"Date+Pathogen'. The same FDA listing's OC Raw pet-food "
                 f"recall of the same day was correctly never queued.]")
        rec.delete_rows(r, 1)
        changed += 1
        report.append("  FINDING 3  hay-cube row archived and REMOVED from Recalls")

    # ── 4/5. the three Pending rows that can never publish ──────────────
    pen, penh = _sheet("Pending")
    PENDING_VERDICTS = [
        (U_MPI_PR,
         "duplicate_of_published: the MPI MEDIA-RELEASE url for a recall this "
         "register already publishes on MPI's own per-recall url (Nestlé New "
         "Zealand Limited, Alfamino Junior 1+ Years, cereulide, 2026-11-27).",
         f"[{STAMP}: ARCHIVED AS A DUPLICATE, AND THE ARCHIVING IS THE FIX. "
         f"This row is the MPI media-release headline split at the word "
         f"'recalled', its Product half truncated mid-title by the search "
         f"snippet it was scraped from. Yesterday's pass repaired exactly "
         f"this row, moved it to MPI's own per-recall URL (R3) and published "
         f"it. The DDGS gap-finder rediscovered the media-release URL at "
         f"00:11 today and queued it AGAIN: dedup is URL-keyed and the "
         f"published copy now carries the per-recall URL, while the "
         f"near-duplicate rule keys on (source, company, pathogen) and the "
         f"mangled Company 'Specialist toddler milk' defeats it. "
         f"load_rejected_urls reads Rejected and Weekly_Rejected but NOT "
         f"Pending, so a verdict on the Pending row alone would not have "
         f"stopped tonight's run; this terminal archive entry does. The "
         f"near-dup key's blindness to a mangled Company is left for the "
         f"operator — see READ-ME-FIRST.md.]"),
        (U_NVWA,
         "not a recall notice: the URL is the NVWA site SEARCH page "
         "(nvwa.nl/zoeken), not the regulator's per-recall notice (R3).",
         f"[{STAMP}: ARCHIVED. https://www.nvwa.nl/zoeken is the NVWA's own "
         f"SEARCH page. Company and Brand both read 'Zoeken' (Dutch for "
         f"'search'), Product reads 'NVWA', and the row has no Date — it is "
         f"page furniture, not a recall. url-guard had REFUSED reviewer 1's "
         f"rejection of it ('reviewer 1 tried to reject this row as No "
         f"official regulator page found; refused — the official URL is on "
         f"the row'), which is why it survived: a search page on an official "
         f"HOST is not an official recall PAGE. That url-guard rule is "
         f"reported to the operator rather than changed today, because "
         f"narrowing it needs a measurement of how many live rows it holds "
         f"up — see READ-ME-FIRST.md.]"),
        (U_GAIA,
         "allergen: undeclared almonds — allergen-only, out of scope (R6).",
         f"[{STAMP}: ARCHIVED. Pathogen 'Undeclared allergens', Reason "
         f"'Mandorle non dichiarate nelle monoporzioni di Frolle del Nonno' — "
         f"undeclared almonds in gluten-free biscuits. Allergen-only recalls "
         f"are out of AFTS scope under R6 whatever else is on the notice. No "
         f"other hazard is named on the row.]"),
    ]
    for url, reason, note in PENDING_VERDICTS:
        rows = _rows_at(pen, penh, url)
        if not rows:
            continue
        for r in sorted(rows, reverse=True):
            if _norm(_get(pen, penh, r, "Status")) == "rejected":
                continue
            if not _archive(pen, penh, r, reason, note):
                continue
            # The row is now in Rejected with its verdict, so it LEAVES
            # Pending rather than sitting there stamped 'rejected'.
            # Archives are append-only and the copy is already written, so
            # nothing is lost — and a row parked in Pending with a terminal
            # verdict still counts as a LIVE row to every test that reads
            # the sheet (tests/test_an_agency_headline_is_not_a_firm_and_a_
            # food.py went red on exactly that this morning) and still
            # shows on the dashboard's queue.
            pen.delete_rows(r, 1)
            changed += 1
            report.append(f"  PENDING   archived + removed: "
                          f"{reason.split(':')[0]}")

    # ── 6. the FSAI row: say what was read, so it is not re-chased ───────
    for r in _rows_at(pen, penh, U_FSAI):
        note = (f"[{STAMP}: THE NOTICE NAMES NO RECALLING FIRM AND NONE IS "
                f"INVENTED. The confirm-agent hold on this row is correct. "
                f"FSAI Alert Notification 2026.69, 'Recall of a batch of "
                f"Candy Canes due to the possible presence of metal pieces', "
                f"Thursday 19 November 2026, was read in full today: "
                f"'Category 1: For Action'; 'Candy Canes; pack size: 144g'; "
                f"batch M01S06072601, best-before 06/06/2028; country of "
                f"origin China; hazard 'because they may contain pieces of "
                f"metal'; 'The implicated batch was sold in Card Factory "
                f"stores between 02/11/2026 and 06/11/2026'. The notice has "
                f"NO brand field and names NO manufacturer, distributor or "
                f"recalling firm. 'Card Factory' appears only as the shop "
                f"the batch was sold in and in image alt text, so it is NOT "
                f"written into Company or Brand from a URL slug. Separately, "
                f"the register already PUBLISHES the UK action for the same "
                f"product — FSA (UK) 2026-11-18, Card Factory, 'Candy Canes, "
                f"Red & White', alert FSA-PRIN-53-2026, where Card Factory "
                f"IS named as the recaller. Whether this Irish row should "
                f"publish with Brand 'Card Factory' borrowed from that UK "
                f"alert, or stay held, is the operator's call — see "
                f"READ-ME-FIRST.md. Do not re-chase the firm on the FSAI "
                f"page; it is not there.]")
        cur = _get(pen, penh, r, "Notes")
        new = _append_note(cur, note)
        if new != cur:
            _set(pen, penh, r, "Notes", new)
            changed += 1
            report.append("  FSAI      annotated: notice names no firm")

    print(f"repair_2026_11_29: {changed} row edit(s)")
    for line in report:
        print(line)

    if args.dry_run:
        print("\n(--dry-run: nothing written)")
        return 0

    if changed:
        wb.save(path)
        print(f"wrote {path}")
        # recalls.json MUST mirror the Recalls sheet; mirror_json_from_xlsx is
        # the only sanctioned way to produce it. Without this the dashboard
        # and the language tests read the pre-repair values.
        from pipeline.merge_master import mirror_json_from_xlsx
        print(f"  recalls.json re-mirrored: "
              f"{mirror_json_from_xlsx(path, JSON_PATH)} rows")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
