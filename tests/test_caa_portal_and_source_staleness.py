# -*- coding: utf-8 -*-
"""Japan's CAA portal is read directly, and a dark regulator is reported.

2026-11-29. Between 11-18 and 11-26 the morning pass added four batches of
CAA recalls by hand: pipeline/official_feeds/sources/japan.py read English
topic pages that never list the notices, never the portal's own listing.
The same day's audit found nine official collectors (ANMAT, INVIMA,
COFEPRIS, MSP, MFDS, VFA, FDA PH, NCC, COMESA) silent for 223-326 days with
every run green. These tests hold both fixes.
"""
import datetime as dt

from pipeline.official_feeds.sources.japan import (
    _action_en, map_caa_hazard, parse_caa_listing)
from tools.audit_freshness import STALE, WARN, OK, source_freshness

# The listing's shape as served on 2026-11-29: a table, one row per notice,
# 画像 and 件名 both linking to detail.php?rcl=…, then 掲載日 and 対応開始日.
LISTING = """<html><body><table>
<tr><th>カテゴリー</th><th>画像</th><th>件名</th><th>掲載日▼</th><th>対応開始日</th></tr>
<tr><td>食料品</td>
<td><a href="/result/detail.php?rcl=00000036201&screenkbn=01"><img src="/images/rci/img/product/00000036201_1.jpg" alt="デコ柑・・・・"></a></td>
<td><a href="/result/detail.php?rcl=00000036201&screenkbn=01">あけはまシーサイドサンパーク「愛媛・明浜のお陽さま柑橘 デコ柑ジュース」（久世福商店全店171店舗で販売） - 返金／回収</a></td>
<td>2026/11/26</td><td>2026/11/24</td></tr>
<tr><td>食料品</td><td><img alt="食料品"></td>
<td><a href="https://www.recall.caa.go.jp/result/detail.php?rcl=00000036190&screenkbn=01">アルカン「生鮮ヤマドリダケ」 - 回収命令</a></td>
<td>2026/11/25</td><td>2026/10/30</td></tr>
</table></body></html>"""


def test_listing_gives_one_entry_per_rcl_with_its_fields():
    rows = parse_caa_listing(LISTING)
    assert [r["rcl"] for r in rows] == ["00000036201", "00000036190"]
    a = rows[0]
    assert a["url"] == ("https://www.recall.caa.go.jp/result/detail.php"
                        "?rcl=00000036201&screenkbn=01")
    assert a["company"] == "あけはまシーサイドサンパーク"
    assert a["product"] == "愛媛・明浜のお陽さま柑橘 デコ柑ジュース"
    assert a["action"] == "返金／回収"
    assert a["posted"].date() == dt.date(2026, 11, 26)       # 掲載日, not 対応開始日
    assert a["started"].date() == dt.date(2026, 11, 24)
    assert rows[1]["action"] == "回収命令"


def test_the_canonical_url_matches_rows_already_in_the_register():
    # Existing hand-added rows use exactly this form, so URL dedup holds.
    assert parse_caa_listing(LISTING)[1]["url"].endswith(
        "detail.php?rcl=00000036190&screenkbn=01")


def test_reasons_map_onto_the_registers_english_hazards():
    cases = {
        "キャップ内側にカビが発生": "Mold",
        "異物（金属片）混入のおそれ": "Foreign material (metal)",
        "異物（ベルトコンベアのゴム片）混入": "Foreign material (rubber)",
        "異物（樹脂製容器の破片）混入のおそれ": "Foreign material (plastic)",
        "ふぐの稚魚と疑われる魚種の混入のおそれ":
            "Foreign material (suspected juvenile pufferfish)",
        "フグの稚魚が混入": "Foreign material (suspected juvenile pufferfish)",
        "サルモネラ属菌が検出": "Salmonella",
        "リステリア菌を検出": "Listeria monocytogenes",
        "残留農薬（プロシミドン）が基準値を超過": "Pesticide residue exceeding limit",
        "異物混入": "Foreign material",
    }
    for jp, en in cases.items():
        assert map_caa_hazard(jp) == en, jp


def test_out_of_scope_reasons_map_to_nothing():
    for jp in ("賞味期限の誤表示（誤：2026年12月25日、正：2026年11月25日）",
               "アレルゲン（小麦・大豆）の表示欠落",
               "放射性物質（放射性セシウム）を180Bq/Kg検出（基準値：100Bq/Kg）",
               "お客様から色と風味の異常の申し出",
               "石川県内の店舗で販売"):          # 石 alone is not a stone
        assert map_caa_hazard(jp) == "", jp


def test_actions_are_rendered_in_english():
    assert _action_en("返金／回収") == "refund / recall"
    assert _action_en("交換／返金") == "exchange / refund"
    assert _action_en("回収命令") == "recall order"


LABELS = {"A (XX)", "B (YY)", "C (ZZ)"}
TODAY = dt.date(2026, 11, 29)


def _rows(src, days_ago):
    return [(src, (TODAY - dt.timedelta(days=d)).isoformat()) for d in days_ago]


def test_a_busy_source_is_stale_after_three_of_its_own_gaps():
    rows = _rows("A (XX)", [40, 45, 50, 55, 60])      # every 5 days, then 40 silent
    (r,) = source_freshness(rows, TODAY, LABELS)
    assert r["verdict"] == STALE and r["age"] == 40


def test_a_rare_source_is_not_called_dark_after_a_quiet_month():
    rows = _rows("B (YY)", [35, 120, 210, 300])        # ~88-day rate
    (r,) = source_freshness(rows, TODAY, LABELS)
    assert r["verdict"] == OK


def test_a_source_with_no_rate_goes_stale_at_180_days():
    rows = _rows("C (ZZ)", [326])                      # ANMAT's shape
    (r,) = source_freshness(rows, TODAY, LABELS)
    assert r["verdict"] == STALE
    rows = _rows("C (ZZ)", [100])
    (r,) = source_freshness(rows, TODAY, LABELS)
    assert r["verdict"] == WARN


def test_news_and_unlisted_labels_are_not_judged():
    rows = _rows("Food Safety News", [400]) + _rows("A (XX)", [1, 2, 3, 4])
    out = source_freshness(rows, TODAY, LABELS)
    assert [r["component"] for r in out] == ["source: A (XX)"]


def test_a_mapped_caa_record_is_accepted_and_written_in_english():
    from datetime import datetime, timezone
    from pipeline.official_feeds.base import Record
    from pipeline.official_feeds.classify import classify_record
    from pipeline.official_feeds.official_feeds_main import _row_for
    rec = Record(
        source_id="CAA-00000036174", country_code="jp", country_name="Japan",
        authority="CAA (JP)", title="交洋「イカ切り落とし」 - 返金／回収",
        company="交洋", product="イカ切り落とし",
        hazard="Foreign material (plastic) | 異物（樹脂製容器の破片）混入のおそれ",
        alert_type="recall", region="Asia",
        published=datetime(2026, 11, 24, tzinfo=timezone.utc),
        url="https://www.recall.caa.go.jp/result/detail.php?rcl=00000036174&screenkbn=01",
        raw={"hazard_en": "Foreign material (plastic)",
             "reason_en": "Foreign material (plastic) — business recall registered "
                          "on the Consumer Affairs Agency portal (refund / recall)",
             "notes_extra": "[original product: イカ切り落とし]"})
    assert classify_record(rec)["verdict"] == "accept"
    header = ["Date", "Source", "Company", "Product", "Pathogen", "Reason",
              "Country", "URL", "Notes", "Status"]
    row = dict(zip(header, _row_for(rec, header)))
    assert row["Source"] == "CAA (JP)"
    assert row["Pathogen"] == "Foreign material (plastic)"
    assert row["Reason"].startswith("Foreign material (plastic) — business recall")
    assert "[original product: イカ切り落とし]" in row["Notes"]
    assert row["Date"] == "2026-11-24"
