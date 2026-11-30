"""A firm name never starts with its own field label (FDA 2026-11-23,
Brand "Brand Name(s) No Brand", ranked #4 in the W48 briefing)."""
import json
from pathlib import Path

from pipeline.merge_master import _FDA_FIELD_LABEL

ROOT = Path(__file__).resolve().parent.parent


def test_the_label_is_stripped():
    assert _FDA_FIELD_LABEL.sub("", "Brand Name(s) No Brand", count=1) == "No Brand"
    assert _FDA_FIELD_LABEL.sub("", "Company Name: Acme Foods", count=1) == "Acme Foods"


def test_real_names_are_untouched():
    for v in ("No Brand", "Brandt Zwieback", "Marque U", "Brand"):
        assert _FDA_FIELD_LABEL.sub("", v, count=1) == v


def test_no_published_firm_name_carries_a_label():
    data = json.loads((ROOT / "docs" / "data" / "recalls.json").read_text("utf-8"))
    rows = data if isinstance(data, list) else next(
        v for v in data.values() if isinstance(v, list))
    bad = [(r.get("URL"), c, r.get(c)) for r in rows for c in ("Company", "Brand")
           if isinstance(r.get(c), str) and _FDA_FIELD_LABEL.match(r[c])]
    assert not bad, bad
