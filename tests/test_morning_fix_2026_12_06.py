# -*- coding: utf-8 -*-
"""Morning fix pass 2026-12-06.

THREE DEFECTS, ONE SHAPE: a row blocked on a field whose value was already
on the row.

1. THE REGULATOR'S OWN HEADLINE SAT IN NOTES AND NOTHING READ IT.
   pipeline.enrich_pending_offline.hazard_text() read Reason, and Product
   for three named listing fallbacks, and never Notes. The BLV (CH)
   collector writes the FSVO title into Notes, so the two Lidl Schweiz
   rows for recallswiss notices 1202 and 1203 (02.12.2026, GETROCKNETE
   FEIGEN) arrived with Reason empty, Product a bare food name, and

       FSVO title: "Lidl Schweiz ruft das Produkt <<GETROCKNETE FEIGEN>>
       wegen ueberschrittenem Hoechstwert von Mykotoxinen zurueck"

   on themselves. The enricher reported "no hazard text on the row" and
   pipeline/promote_gate_passing.py refused both for an empty Pathogen.
   They had sat in Pending since 02.12, re-stamped by the url-guard on
   04.12 and twice on 05.12.

2. THE GENERIC MYCOTOXIN WORD WAS MISSING. The RULES table carried
   ochratoxin, aflatoxin and patulin — every SPECIFIC mycotoxin — and not
   the word "mycotoxin", so a notice that names the class had nothing to
   match. Same shape as the bisphenol gap of 2026-11-06 and the histamine
   gap of 2026-10-14, one list entry along.

3. A PATHOGEN NO SUBSCRIBER ALERT COULD REACH. Mattilsynet's MACI AS
   recall of the VIET SAN "Dried Whole Chilli" (02.12.2026) carried
   Pathogen "Plant vernemidler exceeding limit" — half-translated
   Norwegian. pipeline/_publish_gate.py refused it, correctly: a published
   hazard no alert can reach is invisible to every subscriber. But the
   row's own Reason names the hazard in English ("Found plant protection
   chemicals (ethion, fipronil (sum), tolfenpyrad) exceeding limits"), so
   the field was repairable from the row alone. This is the THIRD
   Mattilsynet row of this exact shape in two weeks ("Chlorpyrifos
   exceeding limit" 2026-11-23, "L-karnitin-L-tartrat exceeding limit"
   2026-12-01), and the first two were both renamed by hand.

AND THE EIGHT FRENCH ROWS THAT HAD THE SUITE RED. RappelConso fiches
24261/24262/24264/24266/24267/24269/24272 and 24276 were promoted by the
offline promoter on 2026-12-04 and stamped for translation. This pass did
not run on 2026-12-05, the stamp's grace is one day, and on the morning of
2026-12-06 eight tests were failing on main over these same eight rows.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from pipeline._language import (  # noqa: E402
    looks_non_english, product_needs_english,
)
from pipeline.enrich_pending_offline import (  # noqa: E402
    hazard_text, infer_pathogen, notes_headline, unreachable_hazard_rewrite,
)

RECALLS = ROOT / "docs" / "data" / "recalls.json"

FSVO_NOTES = (
    'listing (deterministic parse); FSVO title: "Lidl Schweiz ruft das '
    'Produkt «GETROCKNETE FEIGEN» wegen überschrittenem '
    'Höchstwert von Mykotoxinen zurück" [url-guard 2026-12-05: '
    "reviewer 1 tried to reject this row as 'No official regulator URL "
    "found'; refused — the official URL is on the row.]"
)

FICHES = ("24261", "24262", "24264", "24266", "24267", "24269", "24272",
          "24276")


def _rows():
    return json.loads(RECALLS.read_text(encoding="utf-8"))


# ── 1. the headline in Notes is hazard text ──────────────────────────────

def test_the_regulator_headline_in_notes_is_read_as_hazard_text():
    row = {"Reason": None, "Product": "GETROCKNETE FEIGEN",
           "Notes": FSVO_NOTES}
    assert "Mykotoxinen" in hazard_text(row), (
        "the FSVO title is on the row and names the hazard; hazard_text "
        "must see it")


def test_the_quoted_title_survives_its_own_guillemets():
    """The first attempt at this fix pooled the quote delimiters into one
    character class. The FSVO title is wrapped in ASCII double quotes AND
    contains guillemets around the product name, so the capture stopped at
    <<GETROCKNETE FEIGEN>> and threw away the half of the headline that
    names the hazard. Pairs, not a pool."""
    got = notes_headline({"Notes": FSVO_NOTES})
    assert got.startswith("Lidl Schweiz ruft"), got
    assert got.endswith("zurück"), got
    assert "Mykotoxinen" in got, got


def test_notes_is_not_read_wholesale():
    """Notes also accumulates reviewer verdicts, locality tags and repair
    annotations. Reading all of it as hazard text would let a REJECTION
    note decide a row's Pathogen — the archive is full of verdicts such as
    "Hazard is a foreign body (glass)". Only a quoted title behind a known
    label is read."""
    row = {"Reason": None, "Product": "Sliced ham",
           "Notes": ("[url-agent 2026-12-05: rejected — Hazard is a "
                     "foreign body (glass) not a pathogen]")}
    assert notes_headline(row) == ""
    assert infer_pathogen(row)[0] is None, (
        "a rejection verdict in Notes is not this row's hazard")


# ── 2. the generic mycotoxin word ────────────────────────────────────────

@pytest.mark.parametrize("text,want", [
    ("wegen überschrittenem Höchstwert von Mykotoxinen", "Mycotoxin"),
    ("maximum level for mycotoxins exceeded", "Mycotoxin"),
    ("superamento del limite di micotossine", "Mycotoxin"),
    ("mykotoksin over grenseverdi", "Mycotoxin"),
    # the SPECIFIC substance still wins over the class
    ("ochratoxin A above the maximum level", "Ochratoxin A"),
    ("aflatoxin B1 exceeding the limit", "Aflatoxin"),
])
def test_a_mycotoxin_notice_names_its_hazard(text, want):
    assert infer_pathogen({"Reason": text})[0] == want


def test_the_two_swiss_rows_are_enriched_end_to_end():
    row = {"Reason": None, "Product": "GETROCKNETE FEIGEN",
           "Notes": FSVO_NOTES}
    assert infer_pathogen(row)[0] == "Mycotoxin"


# ── 3. plant protection wording ──────────────────────────────────────────

@pytest.mark.parametrize("text", [
    "Found plant protection chemicals (ethion, fipronil (sum), tolfenpyrad) "
    "exceeding limits in the product.",
    "plant protection products above the maximum residue limit",
    "funn av plantevernmidler over grenseverdi",
    "funn av plantevernmiddel i produktet",
])
def test_plant_protection_wording_reaches_the_pesticide_label(text):
    assert infer_pathogen({"Reason": text})[0] == "Pesticide residues"


# ── 4. an unreachable Pathogen is repaired, a reachable one is not ───────

def test_an_unreachable_pathogen_is_rewritten_from_the_rows_own_text():
    row = {"Pathogen": "Plant vernemidler exceeding limit",
           "Reason": ("Found plant protection chemicals (ethion, fipronil "
                      "(sum), tolfenpyrad) exceeding limits in the "
                      "product."),
           "Product": "Dried Whole Chilli", "Notes": ""}
    got = unreachable_hazard_rewrite(row)
    assert got is not None, (
        "no subscriber alert reaches this value and the row's own Reason "
        "names the hazard — the row must not sit in Pending for a human")
    assert got[0] == "Pesticide residues"


@pytest.mark.parametrize("pathogen", [
    "Listeria monocytogenes", "Salmonella", "Clostridium botulinum",
    "Mycotoxin", "Pesticide residues", "Foreign material (glass)",
])
def test_a_reachable_pathogen_is_never_touched(pathogen):
    """Guard 1. A value some alert term matches is a decision the pipeline
    can use, and this must leave it exactly alone however the row's text
    reads."""
    row = {"Pathogen": pathogen,
           "Reason": "Detection of aflatoxin above the maximum level",
           "Product": "x", "Notes": ""}
    assert unreachable_hazard_rewrite(row) is None


def test_an_unreachable_pathogen_nobody_can_improve_is_left_as_written():
    """Guard 2. When the RULES table yields nothing, the regulator's own
    wording stays — a value nobody can improve is not overwritten with a
    guess."""
    row = {"Pathogen": "Substandard and Falsified",
           "Reason": "product quality concern", "Product": "x", "Notes": ""}
    assert unreachable_hazard_rewrite(row) is None


def test_an_empty_pathogen_is_not_this_rules_business():
    """The gate's rule 1 already refuses an empty Pathogen, and two
    blockers for one defect reads as two defects."""
    assert unreachable_hazard_rewrite(
        {"Pathogen": "", "Reason": "aflatoxin", "Product": "x"}) is None


# ── 5. the register itself ───────────────────────────────────────────────

def test_the_eight_fiches_are_published_in_english():
    rows = {r.get("URL", ""): r for r in _rows()}
    for fiche in FICHES:
        hit = next((r for u, r in rows.items()
                    if f"/fiche-rappel/{fiche}/" in u), None)
        assert hit is not None, f"fiche {fiche} left the register"
        product = str(hit.get("Product") or "")
        notes = str(hit.get("Notes") or "")
        assert not product_needs_english(product), (fiche, product)
        assert not looks_non_english(hit.get("Reason")), (
            fiche, hit.get("Reason"))
        assert "[original product:" in notes, (
            f"fiche {fiche} was translated, so the fiche's own wording must "
            f"survive in Notes")
        assert "[needs cleanup:" not in notes, (
            f"fiche {fiche} still carries a cleanup stamp")


def test_the_faubonniere_rows_keep_their_french_reason_in_notes():
    """Seven of the eight share one Reason, "Absence de garantie du process
    d'appertisation". The translation drops no fact and adds none: the
    consumer risk the fiche states separately (Clostridium botulinum) is
    already the Pathogen on all seven."""
    rows = [r for r in _rows()
            if "rappel.conso.gouv.fr/fiche-rappel/" in str(r.get("URL") or "")
            and "Faubonni" in str(r.get("Company") or "")]
    assert len(rows) >= 7, len(rows)
    for r in rows:
        if str(r.get("Date") or "") != "2026-12-04":
            continue
        notes = str(r.get("Notes") or "")
        assert "[original Reason (fr):" in notes, r.get("URL")
        assert "appertisation" in str(r.get("Reason") or ""), (
            "the process failure is what the fiche gives as the reason")
        assert r.get("Pathogen") == "Clostridium botulinum", r.get("URL")


# ── 6. the promoter's bypass of the writer's firm-name guard ─────────────
#
# pipeline/merge_master._write_sheet runs unify_firm_names on every Recalls
# write. pipeline/promote_gate_passing.py publishes with R.append() instead,
# so that guard had never run on a promoted row — the module's own note
# ("The REST of the bypass is not closed here") said so, two guards after
# the label aliases of 2026-10-04 and the identifier template of
# 2026-10-05.
#
# Mattilsynet published two recalls by the same importer within a day:
# "Maci AS" (Red Holy Basil, 02.12.2026, already in Recalls) and, through
# the news route, "MACI AS" (VIET SAN Dried Whole Chilli, 02.12.2026). The
# moment this pass unblocked the second one's Pathogen and the promoter
# published it, test_firm_names_are_uniform::
# test_the_register_has_one_spelling_per_name went RED on ('MACI AS',
# 'Maci AS') and tools/rebase_and_verify.py refused the upload.

def test_the_promoter_ports_the_writer_firm_name_guard():
    src = (ROOT / "pipeline" / "promote_gate_passing.py").read_text(
        encoding="utf-8")
    assert "canonical_map" in src, (
        "a promote must not publish a second spelling of a firm the "
        "register already names")
    assert "_firm_names" in src


def test_an_incoming_spelling_converges_on_the_register_form():
    from pipeline._firm_names import canonical_map
    published = [{"Source": "Mattilsynet", "Company": "Maci AS", "Brand": ""}]
    incoming = [{"Source": "Mattilsynet", "Company": "MACI AS",
                 "Brand": "VIET SAN"}]
    m = canonical_map(published + incoming)
    assert m.get("MACI AS") == "Maci AS", m


def test_the_promote_guard_is_one_directional():
    """It must never rewrite a PUBLISHED cell. canonical_map picks its
    winner by count, so a batch of new rows large enough to outvote the
    register would otherwise rename the register from a promotion."""
    src = (ROOT / "pipeline" / "promote_gate_passing.py").read_text(
        encoding="utf-8")
    block = src.split("ONE SPELLING PER FIRM, ON THIS PATH TOO", 1)[1]
    block = block.split("promoted = {", 1)[0]
    assert "for _row in new:" in block, (
        "the map is applied to the incoming rows only")
    assert "_published" in block and "_canonical_map(_published" in block, (
        "the map must be computed over the register too, or an incoming "
        "spelling has nothing to converge on")


def test_rasff_is_still_exempt_on_this_path():
    from pipeline._firm_names import EXEMPT_SOURCES, canonical_map
    assert "RASFF (EU)" in EXEMPT_SOURCES
    rows = [{"Source": "RASFF (EU)", "Company": "Origin: Poland", "Brand": "—"},
            {"Source": "RASFF (EU)", "Company": "ORIGIN: POLAND", "Brand": "—"}]
    assert canonical_map(rows) == {}, (
        "RASFF writes a notification subject into Company; it is exempt")


# ── 7. a transport failure archived as a verdict ─────────────────────────
#
# Switzerland's FSVO register published two separate recalls on 02.12.2026,
# recallswiss notices 1202 and 1203, both "Lidl Schweiz ruft das Produkt
# <<GETROCKNETE FEIGEN>> wegen ueberschrittenem Hoechstwert von
# Mykotoxinen zurueck" — dried figs, mycotoxins over the maximum level, in
# scope by R6, confirmed as two distinct entries on the BLV register page.
#
# Both reached Weekly_Rejected on 2026-12-06 with RejectionReason
# "network". The whole verdict was that one word, written while the row
# held a URL on admin.ch, and merge_master's re-promotion guard then barred
# both recalls permanently. pipeline/claude_check._is_gone_for_good has had
# the reasoning right since 2026-09: a timeout, a reset, a TLS failure or a
# 5xx is evidence about the network, never about the recall.

COMPOSITE = (
    'unknown: network | REJECTED: network | listing (deterministic parse); '
    'FSVO title: "Lidl Schweiz ruft das Produkt «GETROCKNETE '
    'FEIGEN» wegen überschrittenem Höchstwert von '
    'Mykotoxinen zurück" || unknown: Arrived already marked rejected; '
    'confirmer did not re-review'
)
SWISS_URL = "https://www.recallswiss.admin.ch/customer-access/#Recalls/1202"


@pytest.mark.parametrize("reason", [
    "network", "REJECTED: network", "unknown: network", "timeout",
    "timed out", "Connection reset", "connection refused", "ssl",
    "tls", "certificate", "http 503", "http_error", "max retries",
    "unreachable", "curl_cffi", COMPOSITE,
])
def test_a_transport_failure_is_not_a_verdict(reason):
    from pipeline._url_guard import transport_refusal
    assert transport_refusal(reason), reason


@pytest.mark.parametrize("reason", [
    "allergen-only: undeclared milk",
    "unknown: allergen-only: undeclared milk | network timed out earlier",
    "confirm-agent: duplicate of an earlier notice | connection reset",
    "URL agent: The provided URL is a listing page, not the specific "
    "recall page. | network",
    "unknown: out of scope: pet food",
    "labelling change only",
    "http 404", "http 410",
    "",
])
def test_a_content_verdict_is_never_read_as_transport(reason):
    """Only the FIRST segment is read, because only the first segment is
    the verdict column. Reading any segment would let a transport word
    sitting in a row's Notes unbar a rejection made on the content — the
    one thing this guard must never do. 404/410 are a server ANSWERING
    about the URL and stay terminal."""
    from pipeline._url_guard import transport_refusal
    assert not transport_refusal(reason), reason


def test_the_guard_unbars_the_swiss_rows():
    from pipeline._url_guard import reject_refusal
    why = reject_refusal({"URL": SWISS_URL}, COMPOSITE)
    assert why, "a one-word transport failure must not bar a real recall"
    assert "transport failure" in why, why


def test_a_news_host_is_still_unprotected_by_this_clause():
    """Same brake as the two refusals beside it: a transport failure on a
    host that is not the authority's own proves nothing either way."""
    from pipeline._url_guard import reject_refusal
    assert reject_refusal(
        {"URL": "https://www.foodsafetynews.com/2026/12/some-story/"},
        "network") == ""


def test_the_transport_words_are_claude_checks_own_list():
    """The two gates must not drift apart on what counts as transport."""
    from pipeline._url_guard import transport_refusal
    for word in ("ssl", "tls", "certificate", "network", "timeout",
                 "connection", "http 503", "http_error", "curl_cffi",
                 "max retries"):
        assert transport_refusal(word), word
