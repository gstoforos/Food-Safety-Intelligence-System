"""Outbreak-check 2026-12-20: every RASFF Window row the search extractors
produced from 2026-12-14 on carried Outbreak=1 ("Salmonella — outbreak" on
lactose, poultry and animal feed; "Mold — outbreak" on chestnuts), none with a
case named on the notice. An outbreak flag is set only when the link to cases
is confirmed, so a keyword on a RASFF Window page never sets it.
"""
from pipeline.gap_finder_tavily import _detect_outbreak

RASFF = "https://webgate.ec.europa.eu/rasff-window/screen/notification/893471"


def test_rasff_window_page_never_flags():
    assert _detect_outbreak("Foodborne outbreak; illness; 3 cases of salmonellosis", RASFF) == 0


def test_other_pages_still_flag_on_words():
    assert _detect_outbreak("linked to illness in 4 states",
                            "https://www.fda.gov/safety/recalls-market-withdrawals-safety-alerts/x") == 1


def test_call_without_url_unchanged():
    assert _detect_outbreak("outbreak") == 1 and _detect_outbreak("lot recall") == 0
