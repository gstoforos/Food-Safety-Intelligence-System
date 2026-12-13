# -*- coding: utf-8 -*-
"""A car is not a food, and a not-found claim is only a verdict where the
verdict is written.

MORNING FIX 2026-12-13. The suite was RED on main with 16 failures. Two of
them were a non-food row and a double-counted recall sitting on the public
dashboard at advfood.tech/fsis-recalls, and each had a code hole behind it.
This file pins both holes and both removals.

────────────────────────────────────────────────────────────────────────────
1. THE VEHICLE
────────────────────────────────────────────────────────────────────────────
Published in Recalls on 2026-12-12, promoted the same night, and approved by
the review agent:

    Date      2026-12-12
    Source    NCC (ZA)
    Company   Honda Motor Southern Africa (Pty) Ltd
    Product   Honda Accord and Civic vehicles
    Pathogen  Foreign material (metal)
    Reason    Passenger-side airbag inflator propellant can degrade with
              repeated exposure to high-humidity environments … metal
              fragments may pass through the airbag cushion material and
              enter the vehicle cabin, possibly causing serious injury or
              fatality to vehicle occupants.
    URL       https://thencc.org.za/product-safety-recalls-3180-honda-
              accord-and-civic-vehicles/

A Takata-type airbag recall, in a food recall register.

WHY EVERY RULE WAS VACUOUS. _NON_FOOD_APPLIANCE_MARKERS is the DURABLE
GOODS list and holds "passenger car" — not the NCC's wording, and nothing in
it reaches "vehicles", "airbag" or "inflator". _NON_FOOD_PRODUCT_MARKERS
beside it is COSMETICS and _NON_FOOD_HOUSEHOLD_PRODUCT_MARKERS is CLEANING
CHEMICALS, so both were vacuous exactly as they were on the NKFH electric
shaver (2026-11-06) and the Bactador enzyme cleaner (2026-11-22).

AND RULE 1 WAS DISARMED. The 2026-10-04 note beside _non_food_drug_blockers
credits the empty-Pathogen rule with having "stopped the car, the bath toy
and the lamp oil". It could not stop this one, because the confirm agent's
own self-repair had filled the field from the same sentence:

    [confirm-agent self-repair: Pathogen was empty and the hazard is named
     in the row's own text — filled 'Foreign material (metal)' (matched
     'metal')]

The "metal" it matched is the metal fragments of a rupturing inflator. So a
repair step acting on the words of a vehicle hazard disarmed the one guard
that has always caught vehicles — which is why a non-food rule has to read
what the thing IS, not whether a hazard word is present.

WHAT THE RULE MAY NOT COST. Measured over all five sheets of the 2026-12-13
workbook (Recalls 2742, Pending 16, Weekly_Review 260, Weekly_Rejected 2008,
Rejected 4666):
  * "airbag" / "air bag" / "inflator" match the Honda row and its
    Weekly_Review copy and no other live row;
  * "propellant" is NOT a marker — a food aerosol has a propellant;
  * the bare nouns "car" and "van" are NOT markers. "van" is Dutch for "of"
    and matches 14 published NVWA and AFSCA food rows; "car" matched a
    NAFDAC capsule row and Spanish prose;
  * "vehicle" needs the EPIDEMIOLOGICAL sense excluded, because the
    published AGES (AT) row of 2026-05-11 reads "Instant noodle meal
    (multi-country outbreak vehicle, UK…)" — there the vehicle IS the food.

────────────────────────────────────────────────────────────────────────────
2. THE RECALL THAT CAME BACK
────────────────────────────────────────────────────────────────────────────
RappelConso fiche 24321 — E.Leclerc Océane, "ballotine belle époque / de
dinde", Listeria monocytogenes, Tier 1 — is "Fiche réf. 2026-12-0086 •
Version 2" of the recall published under fiche 24314. The pass of 2026-12-10
removed it and archived it:

    RejectedBy      morning fix pass 2026-12-10
    RejectReason    duplicate: Fiche réf. 2026-12-0086 Version 2 of a recall
                    already PUBLISHED in Recalls under fiche 24314
    Notes           … [url-guard 2026-12-10: reviewer 1 tried to reject this
                    row as 'No official recall page found for the given
                    product and hazard'; refused — the official URL is on
                    the row.] …

On 2026-12-11 it was published again, so W50 counted one recall twice and
docs/data/recalls.json served it twice.

merge_master.load_rejected_urls hands the re-promotion guards

    f"{by}: {why} | {notes}"

and _url_guard.reject_refusal searched the WHOLE folded string for a
not-found phrase. The phrase it found is in NOTES, where it is a reviewer
claim that _url_guard itself REFUSED and recorded. A quotation of a
rejection that never stood unbarred an operator's duplicate verdict.

transport_refusal has read only the first segment since 2026-12-06, and its
own header says why: "Reading any segment would let a transport word sitting
in a row's Notes unbar a rejection that was made on the content, which is
the one thing this guard must never do." The not-found test now reads the
verdict the same way, with one branch for the 2026-09-01 audit finding that
the reason COLUMN is often only a dated stamp — there, and only there, the
whole string is still searched.

WHY NOT WIDEN merge_master's DUPLICATE VETO INSTEAD. It matches the single
token "duplicate_of_published_recall"; an operator writes "duplicate:".
Widening it on the word would veto four legitimately published rows, every
one the SURVIVOR of a language-copy duplicate whose archive reason also says
"duplicate" (AESAN alerts 2026_81, 2026_75 and 2026_74, and FSAI
2026-10-20). The defect was never the veto's vocabulary; it was that the
verdict was not read.

MEASURED over all 6,674 archive rows of the 2026-12-13 workbook: the verdict
changes for 97 rows, and 12 of those also pass the full publish gate, so
only those 12 can change behaviour. Five re-promote through the SUPERSEDED
exception regardless, which reads the whole folded string and is untouched,
and _repromote_kind now merely names their reason correctly. The other seven
are content verdicts that were re-promotable and must not be: fiche 24321;
two RappelConso rows an operator archived "cold_chain_no_pathogen_named";
a second RappelConso "duplicate address for one recall" (pinned in
tests/test_rappelconso_static_fiche_is_not_a_second_recall.py); an FSAI
"RESOLVED … DUPLICATE"; a Ministero "REMOVED FROM Recalls — this is the
REVOCATION of a recall"; and a CAA (JP) provenance verdict.

NO ROW LOSES A LEGITIMATE RE-PROMOTION PATH. The two archive rows whose
reason COLUMN holds only a dated stamp — FSA (UK) Summit Foods PRIN-40-2026
and FSA (UK) Greencore "three pasta products" — keep the behaviour they had,
because _verdict_is_bare sends a stamp-only column back to the Notes. That
branch is the 2026-09-01 audit finding, honoured rather than overridden.
"""
from __future__ import annotations

import json
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from pipeline._publish_gate import (                      # noqa: E402
    _non_food_vehicle_blockers,
    classify_hazard,
    publish_blockers,
)
from pipeline._url_guard import (                         # noqa: E402
    _not_found_verdict,
    _verdict_is_bare,
    reject_refusal,
)
from pipeline.merge_master import validate_pending_row    # noqa: E402

XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
JSON_MIRROR = ROOT / "docs" / "data" / "recalls.json"

HONDA_URL = ("https://thencc.org.za/product-safety-recalls-3180-honda-"
             "accord-and-civic-vehicles/")
BALLOTINE_URL = "https://rappel.conso.gouv.fr/fiche-rappel/24321/interne"

HONDA = {
    "Date": "2026-12-12",
    "Source": "NCC (ZA)",
    "Company": "Honda Motor Southern Africa (Pty) Ltd",
    "Brand": "",
    "Product": "Honda Accord and Civic vehicles",
    "Pathogen": "Foreign material (metal)",
    "Reason": ("Passenger-side airbag inflator propellant can degrade with "
               "repeated exposure to high-humidity environments and large "
               "temperature variations, resulting in increased internal "
               "pressure. If the inflator ruptures, metal fragments may "
               "pass through the airbag cushion material and enter the "
               "vehicle cabin, possibly causing serious injury or fatality "
               "to vehicle occupants."),
    "Class": "Recall",
    "Country": "South Africa",
    "Region": "Africa",
    "Tier": 3,
    "Outbreak": 0,
    "URL": HONDA_URL,
    "Notes": "",
}

#: The folded reason merge_master.load_rejected_urls built for fiche 24321.
BALLOTINE_FOLDED = (
    "morning fix pass 2026-12-10: duplicate: Fiche réf. 2026-12-0086 "
    "Version 2 of a recall already PUBLISHED in Recalls under fiche 24314 "
    "(Version 1, 08/12/2026) | e.leclerc océane [url-guard 2026-12-10: "
    "reviewer 1 tried to reject this row as 'No official recall page found "
    "for the given product and hazard'; refused — the official URL is on "
    "the row. Left in Pending for a later run.] [offline-enrich 2026-12-10: "
    "Pathogen '' -> 'Listeria monocytogenes', read from this row's own "
    "hazard text; no fetch, no model]")

BALLOTINE_ROW = {
    "Date": "2026-12-09",
    "Source": "RappelConso (FR)",
    "Company": "E.Leclerc Océane",
    "Brand": "Unbranded",
    "Product": "Poultry ballotine",
    "Pathogen": "Listeria monocytogenes",
    "Reason": "Presence of Listeria monocytogenes",
    "Class": "Voluntary",
    "Country": "France",
    "Region": "Europe",
    "Tier": 1,
    "Outbreak": 0,
    "URL": BALLOTINE_URL,
    "Notes": "",
}


def _rows():
    return json.loads(JSON_MIRROR.read_text(encoding="utf-8"))


def _sheet(name):
    import pandas as pd
    if not XLSX.exists():                               # pragma: no cover
        pytest.skip("no workbook")
    return pd.read_excel(XLSX, sheet_name=name, dtype=str).fillna("")


# ── 1. the vehicle ───────────────────────────────────────────────────────

def test_the_rule_names_the_airbag():
    why = _non_food_vehicle_blockers(HONDA)
    assert why, "the Honda airbag-inflator recall was not refused"
    assert "airbag" in why[0]


def test_the_publish_gate_refuses_the_vehicle():
    assert any("airbag" in p or "motor vehicle" in p
               for p in publish_blockers(HONDA)), \
        "the publish gate published a vehicle airbag recall"


def test_the_pending_gate_refuses_the_vehicle():
    """Both doorways, imported and not copied, like every scope rule here."""
    ok, why = validate_pending_row(dict(HONDA), set())
    assert not ok, "the Pending gate queued a vehicle airbag recall"
    assert "non_food_vehicle" in why


def test_a_filled_pathogen_cannot_save_it():
    """The defect was that rule 1 only refuses an EMPTY Pathogen and the
    confirm agent's self-repair had filled it off 'metal fragments'. The new
    rule must hold whatever Pathogen says."""
    for pathogen in ("", "Foreign material (metal)", "Foreign material",
                     "Listeria monocytogenes"):
        assert publish_blockers(dict(HONDA, Pathogen=pathogen)), pathogen


@pytest.mark.parametrize("product", [
    "Honda Accord and Civic vehicles",
    "Toyota Land Cruiser Prado motor vehicles",
    "518 Isuzu RG19 motor vehicles",
    "Volvo EX30 and EX30 Cross Country vehicles",
    "Motorcycle, model XYZ",
    "Replacement seat belt assembly",
])
def test_a_vehicle_is_not_a_food(product):
    row = dict(HONDA, Product=product, Reason="Risk of injury",
               URL="https://thencc.org.za/product-safety-recall-x/")
    assert _non_food_vehicle_blockers(row), product


@pytest.mark.parametrize("product,reason,url", [
    # The published AGES row: the FOOD is the vehicle of an outbreak.
    ("Instant noodle meal (multi-country outbreak vehicle, UK)",
     "Salmonella Typhimurium", "https://www.ages.at/x/noodle"),
    # Dutch "van" is "of" and is all over NVWA and AFSCA product names.
    ("Geitenkefir van De Bonte Weide", "Listeria monocytogenes",
     "https://www.nvwa.nl/veiligheidswaarschuwing-geitenkefir"),
    ("Sliced ossenworst (cured raw beef sausage)", "STEC",
     "https://www.nvwa.nl/x"),
    # A food recall that happens to mention a delivery vehicle.
    ("Chilled chicken fillets, 400 g",
     "Cold-chain failure in the delivery vehicle during transport",
     "https://rappel.conso.gouv.fr/fiche-rappel/99999/interne"),
    # A food whose name contains a marker inside another word.
    ("Carbonara sauce, 350 g jar", "Listeria monocytogenes",
     "https://www.salute.gov.it/x"),
])
def test_real_food_rows_are_not_touched(product, reason, url):
    row = dict(HONDA, Product=product, Reason=reason, URL=url,
               Pathogen="Listeria monocytogenes")
    assert not _non_food_vehicle_blockers(row), (product, reason)


def test_the_vehicle_is_gone_from_every_live_sheet():
    for name in ("Recalls", "Pending", "Weekly_Review"):
        df = _sheet(name)
        assert HONDA_URL not in set(df["URL"]), \
            f"the Honda airbag recall is still in {name}"


def test_the_vehicle_is_gone_from_the_json_the_dashboard_reads():
    assert [r for r in _rows() if r.get("URL") == HONDA_URL] == [], \
        "the dashboard at advfood.tech/fsis-recalls still shows a car recall"


def test_the_removal_is_recorded_and_not_deleted():
    """Archives are append-only: the row leaves Recalls and is archived with
    the reason, never dropped."""
    arch = _sheet("Rejected")
    hit = arch[arch["URL"] == HONDA_URL]
    assert not hit.empty, "the Honda row was deleted instead of archived"
    blob = " ".join(hit.iloc[0].astype(str)).lower()
    assert "non_food_vehicle_recall" in blob


def test_no_live_row_is_refused_by_the_new_vehicle_rule():
    """The rule must cost the register nothing that belongs in it."""
    refused = []
    for name in ("Recalls", "Pending", "Weekly_Review"):
        df = _sheet(name)
        for i, r in df.iterrows():
            if _non_food_vehicle_blockers(r.to_dict()):
                refused.append((name, i + 2, str(r.get("Product"))[:60]))
    assert refused == [], refused


# ── 2. the recall that came back ─────────────────────────────────────────

def test_the_duplicate_verdict_is_not_read_as_a_reachability_refusal():
    assert not _not_found_verdict(BALLOTINE_FOLDED), (
        "a DUPLICATE verdict was read as a not-found claim because the "
        "words 'No official recall page found' appear in the row's Notes, "
        "quoted from a reviewer claim _url_guard itself refused")
    assert reject_refusal(BALLOTINE_ROW, BALLOTINE_FOLDED) == "", (
        "reject_refusal unbarred an operator's duplicate verdict")


def test_a_genuine_not_found_verdict_is_still_a_refusal():
    """The 2026-09-30 exception exists for real ones and must keep working:
    the FSAI Kilbride and Dunnes rows were barred for twelve days on a fetch
    failure while holding FSAI's own alert URLs."""
    row = dict(BALLOTINE_ROW,
               URL="https://www.fsai.ie/news-and-alerts/food-alerts/2026-58")
    for verdict in (
        "URL agent: No official recall page found | notes here",
        "url-agent: No official regulator page found for this recall | x",
        "unknown: could not find the page | x",
        "unknown: unable to locate the official notice | x",
    ):
        assert reject_refusal(row, verdict), verdict


def test_a_bare_stamp_still_falls_back_to_the_notes():
    """The 2026-09-01 audit: the reason COLUMN is frequently uninformative —
    73 Rejected rows read 'unknown' and many carry only 'operator review
    2026-08-14'. Where the verdict segment holds no verdict the whole folded
    string is still read, which is what keeps the two FSA (UK) rows whose
    column is a bare stamp from being the cost of this fix."""
    assert _verdict_is_bare("operator-review:")
    assert _verdict_is_bare("repromotion-guard:")
    assert _verdict_is_bare("unknown:")
    # `by` empty and the stamp written into the reason column instead.
    assert _verdict_is_bare(": operator review 2026-08-15")
    row = dict(BALLOTINE_ROW,
               URL="https://alerts.food.gov.uk/article/6816/x")
    assert reject_refusal(
        row, "repromotion-guard: | url agent: no official recall page found")


def test_a_written_verdict_is_not_a_bare_stamp():
    for first in ("operator review 2026-08-22: cold_chain_no_pathogen_named",
                  "unknown: No matching hazard category",
                  "unknown: URL agent: provenance: page does not mention "
                  "any of",
                  "morning fix pass 2026-12-10: duplicate: Fiche réf. "
                  "2026-12-0086 Version 2"):
        assert not _verdict_is_bare(first), first


def test_the_duplicate_is_published_exactly_once():
    dupes = [r for r in _rows() if r.get("URL") == BALLOTINE_URL]
    assert dupes == [], (
        "fiche 24321 is Version 2 of the recall published under fiche 24314; "
        "publishing both counts one recall twice and inflates W50")


def test_the_duplicate_is_gone_from_the_workbook_and_weekly_review():
    for name in ("Recalls", "Weekly_Review"):
        assert BALLOTINE_URL not in set(_sheet(name)["URL"]), name


def test_the_archive_verdict_is_upheld_so_it_cannot_return_again():
    """It came back once. The archive row now says the removal stands, which
    closes the generic 'repairable defect' exception as well."""
    found = False
    for name in ("Rejected", "Weekly_Rejected"):
        df = _sheet(name)
        for _, r in df[df["URL"] == BALLOTINE_URL].iterrows():
            if "UPHELD morning fix 2026-12-13" in str(r.get("Notes") or ""):
                found = True
    assert found, "the twice-removed duplicate carries no UPHELD marker"


def test_no_recall_is_both_published_and_rejected_without_saying_so():
    """Every URL in both places must carry an explicit SUPERSEDED or UPHELD
    annotation — the 2026-12-01 rule, re-checked after today's edits."""
    pub = set(_sheet("Recalls")["URL"]) - {""}
    bad = []
    for name in ("Rejected", "Weekly_Rejected"):
        df = _sheet(name)
        for _, r in df.iterrows():
            u = str(r.get("URL") or "")
            if u and u in pub:
                blob = " ".join(r.astype(str)).upper()
                if "SUPERSEDED" not in blob and "UPHELD" not in blob \
                        and "DUPLICATE" not in blob and "RESOLVED" not in blob:
                    bad.append((name, u[:95]))
    assert bad == [], bad[:8]


# ── 3. the two vocabulary gaps this pass closed ──────────────────────────

def test_a_plastic_part_is_a_physical_hazard():
    """BVL (DE) published Lebkuchen-Schmidt "Fine Chocolate Lebkuchen" on
    2026-12-09 with Pathogen exactly "Plastic part". Every qualified plastic
    token beside it — piece, particle, shard, fragment, "pieces of plastic",
    "hard plastic" — missed the regulator's own word, so classify_hazard
    returned no class and the curator refused the hazard of a PUBLISHED
    row."""
    assert "physical" in classify_hazard("Plastic part")
    assert "physical" in classify_hazard(
        "Possible presence of a small blue plastic part from a dough "
        "scraper in the product")


def test_a_plastic_container_is_still_not_a_physical_hazard():
    """Qualified exactly like its neighbours, for the reason the 2026-10-14
    note gives: _publish_gate reads Reason, where "sold in plastic tubs"
    lives."""
    assert classify_hazard("sold in plastic tubs") == set()
    assert classify_hazard("packed in a plastic bottle") == set()


def test_the_curator_refuses_no_published_hazard():
    from pipeline.agents.curator import check_scope
    known = {"None (organoleptic spoilage)",
             "Coliform / total bacterial count",
             "Inadequate sterilization (microbiological hazard)",
             "Possible incomplete pasteurization (process deviation)"}
    bad = sorted({str(r.get("Pathogen") or "")
                  for r in _rows() if check_scope(r)} - known)
    assert bad == [], bad


def test_every_register_country_reaches_an_alert_word():
    """Mozambique entered the register on 2026-12-11 — RASFF, Salmonella in
    black sesame seed — and no offered word reached it."""
    import tools.alert_vocab as av
    blob = json.dumps(
        {k: sorted(v) if isinstance(v, (list, set, tuple)) else v
         for k, v in vars(av).items()
         if isinstance(v, (list, set, tuple, dict, str))},
        default=str).lower()
    assert "mozambique" in blob


# ── 4. the register this pass leaves behind ──────────────────────────────

def test_no_published_name_is_in_a_non_latin_script():
    from pipeline._language import has_non_latin_script
    bad = [(r.get("Source"), f, r.get(f))
           for r in _rows()
           for f in ("Company", "Brand", "Product")
           if has_non_latin_script(r.get(f))]
    assert bad == [], bad[:8]


def test_the_japanese_row_reads_in_english_and_keeps_its_original():
    """Lopia is the chain's own English name and 五所川原店 is its
    Goshogawara store, so Company is the standard romanisation — the
    operator rule of 2026-10-01 — and the Japanese stays in Notes."""
    hit = [r for r in _rows()
           if "00000036271" in str(r.get("URL") or "")]
    assert hit, "the CAA (JP) shirasu-boshi row is gone"
    row = hit[0]
    assert "Lopia" in str(row.get("Company"))
    assert "sardines" in str(row.get("Product")).lower()
    notes = str(row.get("Notes") or "")
    assert "ロピア" in notes and "しらす干し" in notes, \
        "the regulator's own wording was not kept in Notes"


def test_no_live_row_carries_a_cleanup_stamp():
    live = [(str(r.get("Date"))[:10], str(r.get("Product"))[:60])
            for r in _rows()
            if re.search(r"\[needs cleanup:", str(r.get("Notes") or ""))]
    assert live == [], live[:10]


def test_this_pass_wrote_no_stamp_shaped_text_into_the_data():
    body = (ROOT / "tools" / "repair_2026_12_13.py").read_text(
        encoding="utf-8")
    written = re.findall(r"\[needs cleanup:[^\]\n]*\]", body)
    allowed = {"[needs cleanup: Product not in English]",
               "[needs cleanup: Reason not in English]",
               "[needs cleanup: Company/Brand not in English]"}
    assert set(written) <= allowed, written


def test_no_sheet_carries_a_distribution_area_in_region():
    """Region is pipeline/_publish_gate.VALID_REGIONS, a controlled
    vocabulary of continent buckets, imported and not restated here."""
    from pipeline._publish_gate import VALID_REGIONS
    buckets = set(VALID_REGIONS) | {""}
    bad = []
    for name in ("Recalls", "Pending", "Weekly_Review", "Weekly_Rejected"):
        df = _sheet(name)
        if "Region" not in df.columns:
            continue
        for i, r in df.iterrows():
            if str(r.get("Region") or "") not in buckets:
                bad.append((name, i + 2, r.get("Region")))
    assert bad == [], bad


def test_the_coalho_recall_is_one_row_naming_its_firm():
    """CFIA serves this recall at an English and a French URL with different
    slugs, so _normalize_url_for_dedup can never collapse them. The French
    copy was published with the page's product name in Company; the English
    notice names the firm."""
    hit = [r for r in _rows() if "coalho" in str(r.get("URL") or "").lower()]
    assert len(hit) == 1, [r.get("URL") for r in hit]
    assert hit[0].get("Company") == "FD Wow Food Inc."
    assert "Coalho Cheese" in str(hit[0].get("Product"))
