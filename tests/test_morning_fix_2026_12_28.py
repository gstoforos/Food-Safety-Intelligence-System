# -*- coding: utf-8 -*-
"""An authority host must not shield a row whose own text is a headline.

THE ROW. Pending, Source "FDA (via Google News)", Date 2026-12-21, Company
empty, Product AND Reason both the Google News item title

    "Packaged Salad Recalled Over Listeria Risk—Check Your Fridge
     - Martha Stewart"

on a URL that is on FDA's own domain and is a specific recall page:
fda.gov/safety/recalls-market-withdrawals-safety-alerts/ready-pac-foods-
inc-recalls-four-salad-kits-due-possible-health-risk-listeria-monocytogenes

Read on that page by the morning fix pass of 2026-12-28: it is the Ready
Pac Foods, Inc. recall of four salad kits, use-by 12/27/2023 to 2/19/2024,
published 8 February 2024. Not the recall the headline describes, and two
years outside the window. The recall the headline does describe —
organicgirl Baby Spring Mix 16 oz, Listeria monocytogenes — has been in
Recalls since 2026-12-19 under its own FDA URL.

WHAT KEPT IT ALIVE. Reviewer 1 rejected the row on 2026-12-25 and again on
2026-12-26 as "No official regulator URL found". reject_refusal refused
both: _not_found_verdict fires and host_is_authority(FDA) is true. The
refusal was right about reachability and blind to the real defect — the URL
resolves to another recall — and the 2026-09-25 livelock escalation then
advanced the row to pending_gap_v2 for reviewer 2 to "read the firm from
the notice". Had reviewer 2 written "Ready Pac Foods, Inc." into Company,
every remaining publish-gate rule was satisfied and a February-2024 recall
would have been published into ISO week 52 of 2026.

These tests pin the narrow rule and its boundaries. They must not be
widened: the refusal is what keeps reviewer 1 from discarding real rows
behind a 403, and every assertion below that says "still refused" is a
guard against widening it.
"""
from __future__ import annotations

import pytest

from pipeline._url_guard import (
    reject_refusal,
    row_text_is_an_aggregator_headline,
)

HEADLINE = ("Packaged Salad Recalled Over Listeria Risk\u2014Check Your Fridge "
            "- Martha Stewart")
FDA_URL = ("https://www.fda.gov/safety/recalls-market-withdrawals-safety-"
           "alerts/ready-pac-foods-inc-recalls-four-salad-kits-due-possible-"
           "health-risk-listeria-monocytogenes")
NEWS_NOTES = ("source_id=GN-3f0bbaeae6ec [via Google News: FDA US food recall "
              "listeria] [news_src=https://news.google.com/rss/articles/CBMic0]")


def _row(**over):
    row = {"Product": HEADLINE, "Reason": HEADLINE, "Notes": NEWS_NOTES,
           "URL": FDA_URL, "Company": "", "Source": "FDA (via Google News)"}
    row.update(over)
    return row


# ── the row itself ────────────────────────────────────────────────────────

def test_the_stuck_row_is_recognised_as_an_aggregator_headline():
    assert row_text_is_an_aggregator_headline(_row()) is True


def test_reviewer_1_may_now_reject_the_stuck_row():
    """The verdict that was refused twice must now stand."""
    assert reject_refusal(_row(), "No official regulator URL found") == ""


def test_the_rejection_stands_however_the_not_found_verdict_is_worded():
    for why in ("No official regulator URL found",
                "could not find the recall page for this row",
                "URL not found",
                "The page could not be retrieved"):
        assert reject_refusal(_row(), why) == "", why


# ── the boundaries: each of the three conditions is load-bearing ──────────

def test_a_row_read_from_a_notice_is_not_a_headline():
    """Product and Reason differ on a row built from a regulator's page."""
    row = _row(Product="organicgirl Baby Spring Mix, 16 oz",
               Reason="Potential Listeria monocytogenes contamination")
    assert row_text_is_an_aggregator_headline(row) is False
    assert reject_refusal(row, "No official regulator URL found") != ""


def test_without_news_provenance_the_refusal_still_stands():
    """A regulator-sourced row is never touched by this rule."""
    row = _row(Notes="href read out of the agency's own markup")
    assert row_text_is_an_aggregator_headline(row) is False
    assert reject_refusal(row, "No official regulator URL found") != ""


def test_without_a_publisher_attribution_the_refusal_still_stands():
    text = "Packaged Salad Recalled Over Listeria Risk"
    row = _row(Product=text, Reason=text)
    assert row_text_is_an_aggregator_headline(row) is False
    assert reject_refusal(row, "No official regulator URL found") != ""


def test_a_product_name_containing_a_dash_is_not_a_headline():
    """The French 24493 shape: a dash inside a real product name."""
    for text in ("Pieds et paquets - Proven\u00e7al tripe and trotter parcels",
                 "Smoked trout fillets - natural",
                 "Cinnamon powder - 100 g, lot 2026030"):
        row = _row(Product=text, Reason=text)
        assert row_text_is_an_aggregator_headline(row) is False, text


def test_empty_fields_are_not_a_headline():
    for over in ({"Product": "", "Reason": ""},
                 {"Product": HEADLINE, "Reason": ""},
                 {"Product": "", "Reason": HEADLINE},
                 {"Product": None, "Reason": None}):
        assert row_text_is_an_aggregator_headline(_row(**over)) is False, over


# ── the rule must not reach the OTHER refusal it sits beside ─────────────

def test_an_in_scope_hazard_rejection_is_still_refused():
    """Heavy metals, foreign material, mould and pest stay in scope.

    The BLV/recallswiss cinnamon row of the same morning is the live case:
    reviewer 1 attempted rejection seven times on the ground that lead is
    not a microbial pathogen and was refused every time. That refusal is
    untouched by this change.
    """
    row = {"Product": "Cinnamon Powder der Marke TRS", "Reason": "",
           "Notes": "listing (deterministic parse); FSVO title",
           "URL": "https://www.recallswiss.admin.ch/customer-access/#Recalls/1225"}
    assert reject_refusal(
        row, "Hazard is heavy metals, not a microbial pathogen") != ""


def test_an_in_scope_hazard_rejection_is_refused_even_on_a_headline_row():
    """The two refusals are independent; only the not-found one yields.

    A row may be an aggregator headline AND carry an in-scope hazard as its
    rejection ground. The hazard refusal is about the GROUND, not about the
    URL, so it does not depend on the host and must still fire.
    """
    assert reject_refusal(
        _row(), "Hazard is a foreign body, not a microbial pathogen") != ""


def test_a_content_verdict_was_never_this_guards_business():
    for why in ("allergen-only recall", "labelling defect only",
                "not a food product", "packaging change, not a hazard"):
        assert reject_refusal(_row(), why) == "", why


# ── measured over the live register ──────────────────────────────────────

def test_the_predicate_is_true_of_no_published_row():
    """Measured 2026-12-28 as 0 in Recalls and 1 in Pending.

    A published row matching this predicate would mean a news headline has
    been published as a recall description, which is a defect in its own
    right. Guards the register, not the code.
    """
    openpyxl = pytest.importorskip("openpyxl")
    from pathlib import Path
    xlsx = Path(__file__).resolve().parent.parent / "docs" / "data" / "recalls.xlsx"
    if not xlsx.exists():                                # pragma: no cover
        pytest.skip("workbook not present")
    wb = openpyxl.load_workbook(xlsx, read_only=True, data_only=True)
    try:
        ws = wb["Recalls"]
        it = ws.iter_rows(values_only=True)
        hdr = list(next(it))
        offenders = [
            dict(zip(hdr, r)).get("URL")
            for r in it
            if row_text_is_an_aggregator_headline(dict(zip(hdr, r)))
        ]
    finally:
        wb.close()
    assert offenders == [], offenders
