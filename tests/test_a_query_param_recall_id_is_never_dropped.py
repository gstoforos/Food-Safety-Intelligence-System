"""A recall id in the query string is identity, not tracking. 2026-10-05.

THE BUG, THREE TIMES
--------------------
``merge_master._normalize_url_for_dedup`` strips query parameters so that
``...?utm_source=news`` is not a different recall from ``...``. It keeps an
allow-list of parameters that ARE identity. The allow-list has now been
wrong three times, each time on a host that files its recalls by number
under one path:

  2026-07-26  fda.gov   ?search_api_fulltext=H-0700-2026   3 recalls -> 1 key
  2026-09-18  api.fda.gov ?search=recall_number:"H-…"      8 rows   -> 1 key
  2026-10-01  recall.caa.go.jp ?rcl=…, mfds.go.kr ?seq=…,
              fda.moph.go.th ?name=…                       every recall
                                                            after the first
                                                            dropped silently
  2026-10-05  fsis.usda.gov ?search=015-2026               3 recalls -> 1 key
              beaconbio.org ?reportid=…&eventid=…

Each was found only after a verified recall had been dropped as a
"duplicate" of an unrelated one. The allow-list is the wrong shape of
defence — it can only ever know the hosts somebody has already been burned
by.

THIS TEST IS THE RIGHT SHAPE. It does not enumerate hosts. It takes every
URL the register actually holds, pushes it through the real function, and
fails when two DISTINCT urls collapse to one dedup key. Whatever host it
happens on, the next one is caught by the data itself.

WHAT IS NOT A COLLISION. http/https, a leading www., a trailing slash and
letter case are exactly what the function exists to collapse, so URLs that
differ only in those are expected to share a key. So are the deliberate
collapses the function documents: admin.ch serves one federal release at
/de/, /fr/ and /it/ under one message id, and FSANZ republishes an amended
alert at an "updated-DDMMYY-" slug. Those are listed by hand below, each
with the comment in the function that explains it, so that widening this
is a decision somebody makes on purpose.
"""
from __future__ import annotations

import collections
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
XLSX = ROOT / "docs" / "data" / "recalls.xlsx"

pd = pytest.importorskip("pandas")

from pipeline.merge_master import _normalize_url_for_dedup  # noqa: E402

#: Collapses the function performs ON PURPOSE, each explained in its own
#: comment inside _normalize_url_for_dedup. Matched against the dedup KEY.
INTENTIONAL = (
    # One Swiss federal release, served per language and per department host.
    re.compile(r"^admin\.ch/newnsb/"),
    # 2026-12-06. CDC MMWR reports carry the report number in the PATH
    # (mm7547a2); "?s_cid=OS_..._w" is CDC's social-share campaign tag,
    # presentation only. Two rows on one report collapsing to one key is
    # correct. Red on main from 2026-12-06 until this entry.
    re.compile(r"^cdc\.gov/mmwr/volumes/"),
    # FSANZ republishes an amended alert at a new "updated-DDMMYY-" slug.
    re.compile(r"^foodstandards\.gov\.au/food-recalls/recall-alert/"),
    # 2026-10-06. data.food.gov.uk/food-alerts/id.html is the FSA linked-data
    # API's own CATALOG page, not a recall notice, and "?__htmlView=" is that
    # API's HTML-view toggle — an empty-valued presentation parameter, never a
    # recall identifier. The register holds three rows on it, all the same
    # scrape of that one catalog page (archived Rejected 2026-08-26 by the
    # operator as not_a_notice, plus a later re-scrape in Weekly_Rejected).
    # Collapsing them to one key is correct and loses nothing: a real FSA
    # alert lives at /food-alerts/id/<number>, which carries its identifier
    # in the PATH and so cannot reach this key at all.
    #
    # NOT a precedent for query strings generally — the four incidents in the
    # docstring above were all identifiers. This one is listed because the
    # differing part is provably not one.
    re.compile(r"^data\.food\.gov\.uk/food-alerts/id\.html$"),
    # 2026-10-28. AESAN serves one alert at aesan.gob.es/alertas/<id> and at
    # /{en,ca,eu,gl,va,fr}/alertas/<id> — up to seven addresses for one
    # notice, exactly the admin.ch shape. Collapsing them is the point of
    # that fix: before it, alert 2026_72 was published at the bare address
    # while two more copies waited in Pending and three sat in Rejected.
    # The alert id is in the path either way, so no identifier is lost.
    re.compile(r"^aesan\.gob\.es/"),
    # 2026-12-31. FSAI's listing addresses one alert as
    #   fsai.ie/News-and-Alerts/Food-Alerts/Recall-of-…-%28Botes-gigantes-pim
    # and the official-feed collector addresses the SAME page with a literal
    # "(". The normalizer already lowercased, so the only thing left to split
    # them was one percent-escape — and it split FSAI alert 2026.74 into two
    # keys carrying seven copies of that one recall across five sheets, with
    # a different reviewer verdict on each: PUBLISHED under the escaped
    # address, live in Pending under the literal one, twice in
    # Weekly_Rejected and twice in Rejected.
    #
    # Collapsing them loses no identifier: the alert's identity is the slug,
    # which is byte-identical once the escape is decoded. The decode is
    # host-agnostic but narrow — only ( ) ' , ! — and deliberately excludes
    # %2F %3F %23 %26 %3D %25, the escapes that carry a URL's structure.
    # Pinned the other way by tests/test_morning_fix_2026_12_31.py.
    re.compile(r"^fsai\.ie/news-and-alerts/food-alerts/"),
    # 2026-11-14. salute.gov.it/new/it/avvisi/avvisi-e-richiami-di-prodotti-
    # alimentari is the Ministero della Salute's LISTING INDEX, not a recall
    # notice, and "?tab=1&offset=0&pageElements=10" is that listing's own
    # paginator: a tab number, a row offset and a page size. None of the
    # three is a recall identifier — a real ministry notice is a PDF under
    # /new/sites/default/files/external_data/avvisi_sicurezza_alimentare/,
    # which carries its identifier in the PATH and cannot reach this key.
    #
    # The two URLs on this key are a PUBLISHED row of 2026-04-14 (La Vacje
    # Salumerie, Salame Nostrano) that cites the index page as its authority
    # URL — an R3 defect, flagged UNRESOLVED on the row itself by the morning
    # fix pass of 2026-11-14 — and a news-only discovery of the index page
    # refused the same morning. Collapsing them loses no recall: neither
    # address identifies one. Listed here so the paginator cannot be mistaken
    # for an identifier, NOT as a precedent for query strings generally.
    re.compile(r"^salute\.gov\.it/new/it/avvisi/"
               r"avvisi-e-richiami-di-prodotti-alimentari$"),
    # 2026-11-08. One FSA alert is addressable on three food.gov.uk hosts —
    # alerts.food.gov.uk/news-alerts/alert/<notation>, the API record at
    # data.food.gov.uk/food-alerts/id/<NOTATION>, and the bare host — and the
    # PRIN notation in the path is the identity on all three (the API returns
    # it as the record's own `notation`). Exactly the admin.ch / AESAN shape:
    # before the fix, six notations were PUBLISHED under one host form while
    # an independently-reviewed copy of the same alert sat REJECTED under
    # another. The notation stays in the key, so no identifier is lost, and
    # the `-update-N` suffix stays in it too — see
    # tests/test_one_fsa_alert_is_one_dedup_key.py.
    re.compile(r"^food\.gov\.uk/food-alerts/fsa-"),
    # 2026-11-18. fda.gov.tw/UnsafeFood/UnsafeFood.aspx is Taiwan TFDA's
    # BORDER-INSPECTION LISTING ("邊境檢驗不符合食品資訊查詢"), not a notice, and
    # "?idx=" is that listing's paginator. BOTH URLs on this key were fetched
    # today and are the same page: the same title, the same search form
    # (日期(起)/日期(迄)/出口國家/產品名稱/關鍵字), the same "共有 2672 筆搜尋結果"
    # count and the same ten rows. The pagination row is "1 2 3 4 5 下一頁"
    # linking idx=1..4, and idx=0 renders page one, which is what the bare
    # URL renders — so idx is a page number, never a recall id.
    #
    # A single TFDA border notice DOES have its own address, and it carries
    # its identifier in a DIFFERENT path:
    # fda.gov.tw/UnsafeFood/UnsafeFoodContent.aspx?id=<n> (the listing's ten
    # rows link id=6260..6269). Such a URL cannot reach this key at all, so
    # collapsing the listing addresses loses no recall. The two rows on this
    # key are both news-headline captures that cite the listing instead of a
    # notice — Weekly_Rejected 2026-11-17 and Rejected 2026-10-13, both
    # already refused, neither published.
    #
    # NOT a precedent for query strings generally: the differing part is
    # provably a page number, exactly as with the Salute and FSA-catalog
    # entries above.
    re.compile(r"^fda\.gov\.tw/unsafefood/unsafefood\.aspx$"),
)


def _trivial(urls):
    """True when the URLs differ only in protocol, www., case or trailing /."""
    canon = set()
    for u in urls:
        s = u.strip().lower().rstrip("/")
        s = re.sub(r"^https?://", "", s)
        s = re.sub(r"^www\.", "", s)
        canon.add(s)
    return len(canon) == 1


def _all_urls():
    if not XLSX.exists():                                   # pragma: no cover
        pytest.skip("no workbook")
    x = pd.ExcelFile(XLSX)
    out = []
    for sheet in x.sheet_names:
        df = pd.read_excel(x, sheet)
        if "URL" not in df.columns:
            continue
        for v in df["URL"]:
            u = str(v).strip()
            if u and u.lower() != "nan":
                out.append((sheet, u))
    return out


def test_no_two_distinct_urls_collapse_to_one_dedup_key():
    by_key = collections.defaultdict(set)
    for sheet, u in _all_urls():
        by_key[str(_normalize_url_for_dedup(u))].add(u)

    bad = []
    for key, urls in by_key.items():
        if len(urls) < 2 or _trivial(urls):
            continue
        if any(p.match(key) for p in INTENTIONAL):
            continue
        bad.append((key, sorted(urls)))

    assert not bad, (
        f"{len(bad)} dedup key(s) carry MORE THAN ONE distinct recall URL. "
        f"Every recall after the first on such a key is silently dropped as "
        f"a duplicate of the others:\n" +
        "\n".join(f"  {k}\n" + "\n".join(f"      {u}" for u in v)
                  for k, v in bad[:5]) +
        "\n\nIf the differing part is a recall identifier, add it to the "
        "keeper list in merge_master._normalize_url_for_dedup (host-scoped). "
        "If it is genuinely presentation-only, add the key shape to "
        "INTENTIONAL in this test with the reason.")


@pytest.mark.parametrize("a,b", [
    # The 2026-10-05 pair, pinned so the keeper cannot be removed again.
    ("https://www.fsis.usda.gov/recalls-alerts?search=015-2026",
     "https://www.fsis.usda.gov/recalls-alerts?search=019-020-2026"),
    # The 2026-09-18 pair that taught us the shape.
    ('https://api.fda.gov/food/enforcement.json?search=recall_number:"H-0700-2026"',
     'https://api.fda.gov/food/enforcement.json?search=recall_number:"H-0699-2026"'),
    # 2026-10-01.
    ("https://www.recall.caa.go.jp/result/detail.php?rcl=00000035905&screenkbn=01",
     "https://www.recall.caa.go.jp/result/detail.php?rcl=00000035897&screenkbn=01"),
])
def test_two_recalls_on_one_endpoint_keep_two_keys(a, b):
    assert _normalize_url_for_dedup(a) != _normalize_url_for_dedup(b), (
        f"{a} and {b} are two different recalls and must not share a dedup "
        f"key — the recall id lives in the query string on this host.")


def test_tracking_parameters_are_still_stripped():
    """The keeper list must not become 'keep everything'."""
    base = "https://example.gov/recall/abc"
    for junk in ("?utm_source=news", "?utm_campaign=x&utm_medium=y",
                 "?fbclid=123", "?oc=5"):
        assert _normalize_url_for_dedup(base + junk) == \
            _normalize_url_for_dedup(base), (
            f"{junk} is tracking, not identity, and must still be stripped")
