# -*- coding: utf-8 -*-
"""Morning fix pass 2026-12-20 — what must not come back.

The pass is written up in tools/repair_2026_12_20.py. One defect dominates
it: the Centre for Food Safety's HOME PAGE was published as a Tier 1
Listeria recall, with the page's own title in Product and the Centre's own
name in Company and Brand, because the publish gate's landing-page rule did
not know that a path which is nothing but a language segment is a front
door. These tests hold it at the level it went wrong at — the rule, the row,
and the alert term that could not reach a published hazard.
"""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from pipeline._publish_gate import _is_landing_path, publish_blockers
from tools import alert_vocab as av

ROOT = Path(__file__).resolve().parents[1]
XLSX = ROOT / "docs" / "data" / "recalls.xlsx"

CFS_HOME = "https://www.cfs.gov.hk/tc_chi/"
LIVE_SHEETS = ("Recalls", "Pending", "Weekly_Review")


def _sheet(name: str) -> pd.DataFrame:
    return pd.read_excel(XLSX, sheet_name=name)


# ── 1. THE RULE ────────────────────────────────────────────────────────────
# A language root is the site's front door, whether the language is spelled
# with two letters or with a word. Narrow on purpose: the segment must BE a
# language token, so a one-segment notice slug is still a notice.

LANGUAGE_ROOTS = ("/tc_chi", "/sc_chi", "/english", "/en_chi", "/chinese",
                  "/en", "/fr", "/de", "/el", "/en-gb", "/pt-br",
                  "/espanol", "/francais", "/deutsch", "/italiano")

NOTICE_PATHS = (
    "/opoziv-proizvoda-dmbio-pinjoli-60-g",
    "/fiche-rappel/24394/interne",
    "/alertas/2026_26",
    "/english/whatsnew/whatsnew_fa/2026_638.html",
    "/tc_chi/whatsnew/whatsnew_fa/2026_638.html",
    "/customer-access",
    "/richiamo-salame-nostrano-2.html",
    "/product-safety-recall-made-4-tots-puffs-corn-chicken-12g",
    "/en/alert-recall/leyenda-brand-sheep-cheese-espelette-pepper-recalled"
    "-due-listeria-monocytogenes",
)


@pytest.mark.parametrize("path", LANGUAGE_ROOTS)
def test_a_language_root_is_a_landing_page(path):
    assert _is_landing_path(path), (
        f"{path!r} is the site's home page in one language — the shape that "
        f"put the CFS home page into Recalls on 2026-12-20")


@pytest.mark.parametrize("path", NOTICE_PATHS)
def test_a_notice_slug_is_not_a_landing_page(path):
    assert not _is_landing_path(path), (
        f"{path!r} is a per-recall notice. A gate that cries wolf on good "
        f"rows gets switched off — see the comment on _LANDING_PATHS")


def test_the_gate_refuses_the_cfs_home_page_row():
    """The row as it was promoted, field for field."""
    row = {
        "Date": "2026-12-14", "Source": "CFS (HK)",
        "Company": "食物安全中心", "Brand": "食物安全中心",
        "Product": "主頁 - CFS", "Pathogen": "Listeria monocytogenes",
        "Reason": "Listeria monocytogenes", "Class": "Recall",
        "Country": "Hong Kong", "Region": "Asia", "Tier": 1, "Outbreak": 0,
        "URL": CFS_HOME,
    }
    blockers = publish_blockers(row)
    assert any("landing page" in b for b in blockers), (
        f"publish_blockers raised nothing about the URL, which is why "
        f"promote_gate_passing could re-promote a row reviewer 1 had "
        f"archived. Raised: {blockers}")


# ── 2. THE ROW ─────────────────────────────────────────────────────────────

def test_no_live_sheet_cites_the_cfs_home_page():
    offenders = []
    for name in LIVE_SHEETS:
        df = _sheet(name)
        if "URL" not in df.columns:
            continue
        for i, u in df["URL"].items():
            if str(u).strip().lower() == CFS_HOME:
                offenders.append(f"{name} row {i + 2}")
    assert not offenders, (
        f"the CFS home page is back in a live sheet: {offenders}. It names no "
        f"recall; the recall it echoed is published from CFIA RA-83110.")


def test_the_cfs_archive_verdict_still_says_which_copy_wins():
    # Weekly_Rejected is wiped after the Sunday email; Rejected keeps it.
    df = pd.concat([_sheet("Weekly_Rejected"), _sheet("Rejected")], ignore_index=True)
    hits = df[df["URL"].astype(str).str.strip().str.lower() == CFS_HOME]
    # The copy this fix removed from Recalls is archived with its own
    # removal record; the verdict question is about the earlier copies.
    if "RejectedBy" in hits.columns:
        hits = hits[hits["RejectedBy"].astype(str) != "morning fix 2026-12-20"]
    assert len(hits) >= 1, "the archive copy of the CFS home page row is gone"
    for _, row in hits.iterrows():
        text = " ".join(str(row.get(c) or "") for c in
                        ("RejectionReason", "RejectReason", "Notes"))
        assert "UPHELD" in text or "duplicate" in text.lower(), (
            "the archive row shares a story with the register and says "
            "nothing about which copy wins")


# ── 3. THE ALERT TERM ──────────────────────────────────────────────────────
# Every published hazard must be reachable by a word a subscriber can pick.

def test_lithium_is_reachable_by_an_alert_term():
    import re

    def matches(tokens, hay):
        h = hay.lower()
        for t in tokens:
            t = t.lower()
            pre = r"\b" if re.match(r"\w", t) else ""
            suf = r"s?\b" if re.search(r"\w$", t) else ""
            if re.search(pre + re.escape(t) + suf, h):
                return True
        return False

    # "Lithium exceeding limit" was dropped from this list on 2026-12-27:
    # the operator ruled lithium out of AFTS scope and the row is archived.
    for hazard in ("Pyrrolizidine alkaloids exceeding limit",):
        reached = [k for k, v in av.PATHOGEN.items() if matches(v, hazard)]
        assert reached, (
            f"no subscriber alert term reaches {hazard!r} — a row with this "
            f"hazard would publish unalertable")
