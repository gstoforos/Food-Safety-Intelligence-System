"""2026 has 53 ISO weeks. The week of Monday 2026-12-28 to Sunday 2027-01-03
is 2026-W53, and the builder named it 2027-W53 because it took the calendar
year of the anchor Sunday (found 2026-12-29, before the Monday 2027-01-04
build). Every weekly file name now uses the ISO year."""
from __future__ import annotations

import re
import sys
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


def test_the_week_ending_2027_01_03_is_2026_w53():
    y, w, _ = date(2027, 1, 3).isocalendar()
    assert (y, w) == (2026, 53)


def _src(rel):
    return (ROOT / rel).read_text(encoding="utf-8")


def test_no_weekly_filename_is_built_from_the_calendar_year():
    for rel in ("docs/build_weekly_report_afts.py",
                "pipeline/build_weekly_updates_check.py",
                "pipeline/daily_review_agent.py"):
        s = _src(rel)
        assert not re.search(r"\b(week_end|we|prev_end|friday)\.year\b", s), rel


def test_updates_emails_point_at_the_subscriber_dashboard():
    for rel in ("pipeline/build_weekly_updates_check.py",
                "pipeline/build_monthly_updates_check.py"):
        s = _src(rel)
        assert "advfood.tech/#" not in s, rel
        assert "https://www.advfood.tech/fsis-recalls" in s, rel
