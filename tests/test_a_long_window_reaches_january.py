"""Backfill 2026-12-21: the register's January-March 2026 is nearly empty
because RASFF and RappelConso were only ever asked for the last few days.
A long since_days must page all the way back to its cutoff."""
from datetime import datetime, timedelta, timezone

import scrapers.eu_wide.rasff as rasff
import scrapers.europe_eu.rappelconso as rc
from pipeline._pathogen_scope import is_in_afts_scope


class _Resp:
    def __init__(self, body, status=200):
        self._b, self.status_code = body, status

    def json(self):
        return self._b


def test_rasff_pages_past_ten_for_a_year(monkeypatch):
    calls = []
    start = datetime.now(timezone.utc)

    def fake_fetch(session, url, **kw):
        page = kw["json"]["parameters"]["pageNumber"]
        calls.append(page)
        notifs = []
        for i in range(50):
            n = (page - 1) * 50 + i
            d = start - timedelta(hours=2 * n)
            notifs.append({"ecValidationDate": d.strftime("%d-%m-%Y %H:%M:%S"),
                           "productType": {"description": "nothing monitored"}})
        return _Resp({"notifications": notifs})

    monkeypatch.setattr(rasff, "fetch", fake_fetch)
    rasff.RASFFScraper().scrape(since_days=356)
    assert max(calls) > rasff.MAX_PAGES


def test_rappelconso_pages_with_offset(monkeypatch):
    offsets = []

    def fake_fetch(session, url, params=None, **kw):
        assert params["limit"] <= 100
        offsets.append(params["offset"])
        n = 100 if params["offset"] < 300 else 40
        return _Resp({"results": [{"date_publication": "2026-02-01"}] * n})

    monkeypatch.setattr(rc, "fetch", fake_fetch)
    out = rc.RappelConsoScraper()._try_dataset_filtered("x", 356)
    assert len(out) == 340 and offsets[:4] == [0, 100, 200, 300]


def test_backfill_chemical_hazards_are_in_scope():
    # CFS 2026-08-29 formaldehyde; MAST/DVFA aluminum in matcha; MAST 3-MCPD.
    for p in ("Formaldehyde (chemical hazard)", "Aluminum (chemical hazard)",
              "3-MCPD and glycidyl fatty acid esters",
              "Hypochlorite residue (chemical hazard)",
              "Anthraquinone (chemical hazard)",
              "Sodium hydroxide / lye (chemical hazard)"):
        assert is_in_afts_scope(p), p


def test_mattilsynet_prompt_does_not_drop_in_scope_hazards():
    # Backfill audit 2026-12-21: the Norway extraction hint still told the
    # model to skip foreign objects and illegal additives, both in scope
    # since the 2026-09-30 printed-scope ruling.
    from scrapers.europe_non_eu.mattilsynet import MattilsynetScraper
    hint = MattilsynetScraper.EXTRACTION_HINTS.lower()
    assert "skip non-pathogen" not in hint
    assert "foreign objects" in hint and "allergen-only" in hint
