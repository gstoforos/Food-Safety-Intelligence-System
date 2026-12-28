"""Operator rulings of 2026-12-28 (tools/repair_2026_12_28c.py)."""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pipeline._pathogen_scope import is_in_afts_scope  # noqa: E402
from pipeline._publish_gate import classify_hazard  # noqa: E402


@pytest.mark.parametrize("pathogen", [
    "Yeast growth (visible white spots)",
    "Loss of commercial sterility (potential spoilage, aseptically packaged)",
])
def test_ruled_in(pathogen):
    assert is_in_afts_scope(pathogen, "")


@pytest.mark.parametrize("pathogen", [
    "Spoilage", "Potential spoilage", "Yeast contamination",
    "Unintended fermentation",
])
def test_plain_spoilage_stays_a_quality_recall(pathogen):
    assert not is_in_afts_scope(pathogen, "")


def test_visible_yeast_is_filed_with_mould():
    assert "mould" in classify_hazard("Yeast growth (visible white spots)")


def test_yeast_growth_reaches_a_subscriber_alert():
    from tools import alert_vocab as av
    assert any("yeast growth" in t for v in av.PATHOGEN.values() for t in v)
