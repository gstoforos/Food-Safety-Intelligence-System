# -*- coding: utf-8 -*-
"""Morning fix pass 2026-11-30 — five defects, each pinned by its own case.

Every string quoted below was read off the 2026-11-30 workbook or off the
regulator's own notice; none is invented for the test.
"""
from __future__ import annotations

import unittest

from pipeline import _url_guard
from pipeline._notes import ELISION, NOTES_CAP, append_stamp, safe_truncate
from pipeline._url_identity import collapse_one_row_per_url
from pipeline.gap_finder_tavily import _extract_company_product


# ─────────────────────────────────────────────────────────────────────────
# 1. An in-scope hazard is not a ground for reviewer 1 to reject
# ─────────────────────────────────────────────────────────────────────────
class TestAnInScopeHazardIsNotAGroundForRejection(unittest.TestCase):
    """Weekly_Rejected[932]: CFIA RA-83022, 2026-11-27, "Cold Grind brand
    Organic Turmeric Powder recalled due to non-permitted colour", thrown
    away by reviewer 1 as "Hazard is non-permitted color, not a microbial
    pathogen" — while Recalls[196] publishes the SAME product and UPC from
    CFIA RA-78452 with Pathogen 'Sudan I (unauthorised dye)'.
    """

    REFUSED = [
        ("https://recalls-rappels.canada.ca/en/alert-recall/cold-grind-brand-"
         "organic-turmeric-powder-recalled-due-non-permitted-colour",
         "Hazard is non-permitted color, not a microbial pathogen"),
        ("https://www.cfs.gov.hk/english/press/20261021_12682.html",
         "Hazard is metallic contaminant, not a microbial pathogen"),
        ("https://www.blv.admin.ch/de/newnsb/1Y4HJppvv3VE",
         "Hazard is not a microbial pathogen, but a toxic substance "
         "(Pyrrolizidinalkaloiden)"),
        ("https://rappel.conso.gouv.fr/fiche-rappel/24003/interne",
         "The hazard is not a microbial pathogen, but a risk of toxin "
         "contamination."),
        # recallswiss.admin.ch was absent from _AUTHORITY_HOSTS, so the
        # guard could not fire at all on Rejected[4370].
        ("https://www.recallswiss.admin.ch/customer-access/#Recalls/1193",
         "Hazard is foreign material, not a microbial pathogen"),
        # The 2026-11-26 case, which must keep working.
        ("https://recalls-rappels.canada.ca/en/alert-recall/bsa-wiberg-brand-"
         "dry-mixes-recalled-due-pieces-metal",
         "Hazard is a foreign body (metal) not a microbial pathogen"),
    ]

    #: Still reviewer 1's call. The CBD rows are PET FOOD (cat and dog oil),
    #: which this guard leaves alone by design; the rest are allergen-only,
    #: quality, labelling or non-food.
    ALLOWED = [
        ("https://rappel.conso.gouv.fr/fiche-rappel/23684/interne",
         "Hazard is not a microbial pathogen, but an undeclared additive"),
        ("https://rappel.conso.gouv.fr/fiche-rappel/23687/interne",
         "The hazard is an undeclared additive (CBD and hemp extracts have "
         "the status of unauthorized additives for animal feed)."),
        ("https://rappel.conso.gouv.fr/fiche-rappel/24087/interne",
         "Hazard is undeclared allergen (gluten, arachide, moutarde) not a "
         "microbial pathogen"),
        ("https://rappel.conso.gouv.fr/fiche-rappel/23959/interne",
         "Hazard is not a microbial pathogen, but a sale after the "
         "expiration date"),
        ("https://rappel.conso.gouv.fr/fiche-rappel/23845/interne",
         "Hazard is not a microbial pathogen, but a defect in organoleptic "
         "quality"),
        ("https://www.fda.gov/safety/recalls-market-withdrawals-safety-"
         "alerts/once-upon-farm-recalls-all-lots",
         "The hazard is a choking hazard, not a microbial pathogen."),
        ("https://www.fda.gov/safety/recalls-market-withdrawals-safety-"
         "alerts/ridley-block-operations-recalls",
         "Hazard is non-protein nitrogen (NPN) from urea, not a microbial "
         "pathogen"),
        ("https://www.nvwa.nl/documenten/veterinair/ks-documenten/x",
         "The hazard is not a microbial pathogen, it is a STEC verification "
         "procedure."),
        ("https://wwwnc.cdc.gov/eid/article/32/12/26-0787_article",
         "The hazard is not a microbial pathogen, but an estimated illness "
         "linked to animal contact for 7 pathogens."),
    ]

    def test_in_scope_hazard_reasons_are_refused(self):
        for url, why in self.REFUSED:
            with self.subTest(why=why):
                self.assertTrue(
                    _url_guard.reject_refusal({"URL": url, "Notes": ""}, why),
                    "reviewer 1 must not reject on an in-scope hazard: %r"
                    % why)

    def test_out_of_scope_reasons_still_pass_through(self):
        for url, why in self.ALLOWED:
            with self.subTest(why=why):
                self.assertEqual(
                    "",
                    _url_guard.reject_refusal({"URL": url, "Notes": ""}, why),
                    "this verdict is reviewer 1's to make: %r" % why)

    def test_the_swiss_recall_portal_is_an_authority_host(self):
        self.assertTrue(_url_guard.host_is_authority(
            "https://www.recallswiss.admin.ch/customer-access/#Recalls/1193"))


# ─────────────────────────────────────────────────────────────────────────
# 2. A headline split on a connective is not a firm and a food
# ─────────────────────────────────────────────────────────────────────────
class TestAHeadlineCutAtAConnectiveIsDiscarded(unittest.TestCase):
    """The DDGS gap-finder minted this row twice — 2026-11-28 (repaired by
    hand into Recalls[7]) and again 2026-11-30T00:11:43Z — because
    _FUNCTION_WORD_PRODUCT did not list "due".
    """

    BAD_HEADLINES = [
        "Specialist toddler milk recalled due to the presence of cereulide"
        " | MPI",
        "Nestlé brand Alfamino Junior 1+ Years recalled due to the presence"
        " of cereulide",
        "Cold Grind brand Organic Turmeric Powder recalled due to "
        "non-permitted colour",
        "Tip Top 6-pack Jelly Tip ice creams recalled due to possible "
        "presence of bacteria",
        # the 2026-11-15 case, which must keep working
        "FSIS Issues Public Health Alert for Ready-to-Eat Meat Products",
    ]

    def test_a_connective_opening_the_product_discards_the_split(self):
        for title in self.BAD_HEADLINES:
            with self.subTest(title=title[:50]):
                self.assertEqual(
                    ("", ""), _extract_company_product(title, ""),
                    "a cut sentence must not become a firm and a food")

    def test_a_real_firm_recalls_product_headline_still_splits(self):
        company, product = _extract_company_product(
            "Apex Foodsource Ltd. recalls Yeshi brand Sesame Ginger "
            "Nutritional Yeast Dressing & Dip", "")
        self.assertEqual("Apex Foodsource Ltd.", company)
        self.assertTrue(product.startswith("Yeshi brand"), product)


# ─────────────────────────────────────────────────────────────────────────
# 3. Appending a stamp must not cut a bracket group in half
# ─────────────────────────────────────────────────────────────────────────
class TestAStampNeverMintsAnotherStamp(unittest.TestCase):
    """95 of 2,577 published Recalls rows carry Notes whose brackets do not
    balance, produced by the old `notes[:1000 - len(tag) - 1]` slice.
    Pending[2] is the live instance in the queue; Recalls[99] ends
    "[needs cleanup: Reason not in Englis' is explicitly marked SUPERSEDED
    …]", a truncated sentence that any loose scan reads as a stamp.
    """

    LONG_NOTE = (
        "le fromager des halles "
        + "[morning fix pass 2026-11-24: " + ("x" * 1800) + "] "
        + "[original Reason (fr): \"…\"] "
        + "[needs cleanup: Reason not in English]")

    def test_a_mature_note_is_not_truncated_at_all(self):
        tag = "[url-guard 2026-11-30: reviewer 2 tried to reject this row]"
        out = append_stamp(self.LONG_NOTE, tag)
        self.assertIn(self.LONG_NOTE, out)
        self.assertTrue(out.endswith(tag))
        self.assertLessEqual(len(out), NOTES_CAP)

    def test_a_forced_truncation_leaves_no_unclosed_bracket(self):
        tag = "[url-guard 2026-11-30: refused]"
        for cap in range(len(tag) + 20, len(tag) + 400, 7):
            out = append_stamp(self.LONG_NOTE, tag, cap=cap)
            with self.subTest(cap=cap):
                self.assertEqual(out.count("["), out.count("]"),
                                 "truncation left an unclosed bracket: %r"
                                 % out[:120])
                self.assertTrue(out.endswith(tag))

    def test_a_truncation_is_visible(self):
        out = append_stamp(self.LONG_NOTE, "[t: x]", cap=200)
        self.assertIn(ELISION, out)

    def test_the_stamp_itself_is_never_shortened(self):
        tag = "[url-guard 2026-11-30: " + ("y" * 300) + "]"
        self.assertTrue(append_stamp(self.LONG_NOTE, tag, cap=50).endswith(
            tag))

    def test_safe_truncate_never_ends_inside_a_group(self):
        for limit in range(1, 300):
            cut = safe_truncate(self.LONG_NOTE, limit)
            with self.subTest(limit=limit):
                self.assertEqual(cut.count("["), cut.count("]"))


# ─────────────────────────────────────────────────────────────────────────
# 4. Pending holds one row per URL, at the writer
# ─────────────────────────────────────────────────────────────────────────
class TestTheWriterFoldsDuplicateQueuedRows(unittest.TestCase):
    """Measured pair, Pending[2] and Pending[3] of the 2026-11-30 workbook:
    one fsai.ie URL, two rows, differing only in Company — which is IN the
    content dedup key, so the retry union kept both.
    """

    URL = ("https://www.fsai.ie/news-and-alerts/food-alerts/"
           "recall-of-a-batch-of-card-factory-candy-canes")

    def _norm(self):
        from pipeline.merge_master import _normalize_url_for_dedup
        return _normalize_url_for_dedup

    def test_the_measured_pair_folds_to_one_row(self):
        rows = [
            {"URL": self.URL, "Date": "2026-11-19", "Company": "",
             "Product": "Candy Canes", "Pathogen": "Pieces Of Metal",
             "Reason": "metal pieces", "Notes": "[a: blank copy]"},
            {"URL": self.URL.replace("www.", ""), "Date": "2026-11-19",
             "Company": "Card Factory", "Product": "Candy Canes",
             "Pathogen": "Pieces Of Metal", "Reason": "metal pieces",
             "Notes": "[b: firm copy]"},
        ]
        out = collapse_one_row_per_url(rows, self._norm())
        self.assertEqual(1, len(out))
        self.assertEqual("Card Factory", out[0]["Company"],
                         "the copy carrying the most fields must survive")
        self.assertIn("[a: blank copy]", out[0]["Notes"],
                      "the discarded copy's provenance must be kept")

    def test_distinct_urls_are_never_folded(self):
        rows = [{"URL": "https://a.gov/1", "Product": "p"},
                {"URL": "https://a.gov/2", "Product": "p"}]
        self.assertEqual(2, len(collapse_one_row_per_url(rows, self._norm())))

    def test_rows_with_no_url_are_left_alone(self):
        rows = [{"URL": "", "Company": "A"}, {"URL": "", "Company": "B"}]
        self.assertEqual(2, len(collapse_one_row_per_url(rows, self._norm())))


# ─────────────────────────────────────────────────────────────────────────
# 5. The retry merge keys URLs the way merge_master does
# ─────────────────────────────────────────────────────────────────────────
class TestTheRetryMergeSharesTheRealDedupKey(unittest.TestCase):
    """xlsx_merge._dedup_key claimed "Same logic as
    pipeline.merge_master._dedup_key" while keying on raw_url.lower(), so
    every normalisation merge_master performs was missing from the one code
    path that runs whenever two bot commits collide.
    """

    PAIRS = [
        ("http://www.fsis.usda.gov/recalls/x", "https://fsis.usda.gov/recalls/x"),
        ("https://a.gov/p/", "https://a.gov/p"),
        ("https://a.gov/p#section", "https://a.gov/p"),
        ("https://WWW.A.GOV/p", "https://a.gov/p"),
    ]

    def test_the_two_dedup_keys_agree(self):
        from pipeline import merge_master as mm
        from pipeline import xlsx_merge as xm
        for a, b in self.PAIRS:
            with self.subTest(pair=(a, b)):
                self.assertEqual(xm._dedup_key({"URL": a}),
                                 xm._dedup_key({"URL": b}),
                                 "the retry merge kept a pair it should fold")
                self.assertEqual(mm._dedup_key({"URL": a}),
                                 xm._dedup_key({"URL": a}))


if __name__ == "__main__":
    unittest.main()
