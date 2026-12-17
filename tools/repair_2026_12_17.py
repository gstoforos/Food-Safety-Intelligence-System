# -*- coding: utf-8 -*-
"""Morning fix pass 2026-12-17.

WHAT WAS WRONG
==============
THE SUITE WAS RED ON MAIN: 21 failures, 6019 passed. Three of the failures
are regressions of fixes that were made four and seven days ago and have
since been UNDONE by the pipeline itself, all by one hole in one substring
test.

1. THE HOLE. pipeline/merge_master.py decided whether an archive verdict had
   been retired with a bare substring test, ``"superseded" in d.lower()``, in
   two places: ``_is_terminal_rejection`` (which decides whether a URL may
   re-enter PENDING) and the fourth re-promotion exception (which decides
   whether it may re-enter RECALLS). This repo retires a verdict by OPENING A
   BRACKET with the word —

       "[SUPERSEDED 2026-10-11 — the defect named in this row's Notes …]"
       "[SUPERSEDED review 2026-11-30c — George approved this recall …]"

   — and it uses the same word as ORDINARY PROSE inside a dated note, where
   it describes the RECALL and not the verdict:

       "[morning fix 2026-12-10: SUPERSEDED — duplicate, and the published
        copy wins. RappelConso re-issued fiche réf. 2026-12-0086 as Version 2
        under fiche number 24321 …]"

   The bare test read the second shape as a retirement of the very verdict it
   was written to record. Worse, the re-promotion exception sets
   ``_repromote_kind = "superseded"``, and BOTH the plain-"duplicate:" veto
   (added 2026-12-13, for this exact fiche) and the removal-review veto
   (2026-12-01) carve out ``_repromote_kind not in ("superseded",)``. So the
   prose word did not merely fail to bar the row — it unlocked the two vetoes
   written to bar it.

   FIXED by _carries_superseded_marker(), which requires the marker shape —
   a bracket OPENING with the word and carrying a DATE — and is used at both
   sites. The date matters: AESAN's language copies are stamped "[SUPERSEDED
   — duplicate_language_copy of AESAN alert 2026_72 …]", bracket-initial but
   undated, and that is a duplicate verdict, not a retirement. MEASURED over
   both archive sheets today: 206 rows contain the word; 18 stop counting as
   retired, and every one of the 18 is a verdict about the REGISTER that must
   keep barring its URL — twelve AESAN duplicate_language_copy rows (alerts
   2026_72, 2026_74 and 2026_75), one FDA duplicate_of_published_recall, one
   Salute row whose own note reads "It is NOT superseded and NOT a
   duplicate", BOTH thencc.org.za vehicle rows, RappelConso 24321, and one
   Ruokavirasto row. No legitimate retirement marker is stranded.
   Pinned by tests/test_morning_fix_2026_12_17.py.

2. WHAT THE HOLE PUT BACK. RappelConso fiche 24321 — "Fiche réf.
   2026-12-0086 • Version 2", the re-issue of fiche 24314 — was removed from
   Recalls on 2026-12-10 and again on 2026-12-13, and was RE-PROMOTED ON
   2026-12-14, one day after the veto meant to stop it. Its own Notes carry
   the proof: "[re-promotion allowed 2026-10-11: the archive row carrying
   'morning fix pass 2026-12-10: duplicate: …' is explicitly marked
   SUPERSEDED]". It is removed again here; this time the code change makes
   the removal hold. Four tests were red on it alone.

   The NCC (ZA) Honda Accord/Civic AIRBAG recall came back into PENDING by
   the same route on the same day, one day after it was removed as
   not-a-food. pipeline/_publish_gate._non_food_vehicle_blockers does catch
   it — verified today — so it was never going to publish; but it goes red
   every morning and it is not a food recall, so it is archived here.

3. FIFTEEN PUBLISHED ROWS CARRIED A "[needs cleanup: …]" STAMP, nine of them
   in Japanese or French script on the public dashboard. Every CAA detail
   page was read today before a word was translated (eight of nine opened;
   rcl=00000036291 now serves the portal listing shell and is noted as such).
   rappel.conso.gouv.fr IS IN MAINTENANCE TODAY — every fiche URL and the
   category listing return "Site en maintenance" — so the four French rows
   are the English of their OWN published strings and NOTHING is added to
   them, exactly as fiche 24215 was handled on 2026-12-04.

4. A HAZARD WAS WRONG, not merely untranslated. CAA 00000036298 (マルエーうちや,
   skinned pufferfish and pufferfish milt) was filed as "Foreign material
   (suspected juvenile pufferfish)" — the classification belonging to CAA
   00000036302, where a suspected juvenile pufferfish is a FOREIGN BODY in
   dried whitebait. On 036298 the product IS pufferfish and the authority's
   own reason heading is 「ふぐ毒による食中毒のおそれ」 — risk of food poisoning
   from pufferfish toxin. Corrected to Tetrodotoxin (pufferfish toxin), which
   passes the publish gate's alert-reachability rule unchanged (measured).

5. A HALF-TRANSLATED REASON SHIPPED. RappelConso 24385 (Eco+ potatoes) reads
   "Risk of corps étrangers métalliques dans le sachet presence" — the
   extractor's English template wrapped around untranslated French, with the
   words in the wrong order. Its Product is French too and carried NO Product
   stamp; only the Reason stamp. Same detector hole as "pâté" (2026-10-27),
   "sandwich" (2026-11-24), "chantilly" (2026-11-26) and "filet de hareng"
   (2026-11-28) — reported, not papered over: "pommes de terre" and
   "consommation" are now in pipeline/_language.py, measured as firing on
   this row and nothing else among all published Products.

6. A STALE STAMP ON A ROW SOMEBODY ALREADY TRANSLATED. BLV (CH) "Express
   Bulgur & Quinoa" carries "[needs cleanup: Product not in English]" while
   product_needs_english() returns False for it — the Product was repaired on
   an earlier pass and the stamp was not removed. The stamp is removed and
   NO field is changed.

7. TWO PENDING ROWS HELD ON A FIELD THEIR OWN SOURCE PAGE PUBLISHES.
   MPI (NZ) carried Product "Last reviewed: 16.12.26" — the page's own footer
   — with Company empty and a scrape date in Date. CFIA's Quoriom+ row
   carried the page <title> plus its markdown H1 as Product, with Company
   empty. Both pages were read today and both rows are repaired from them.

8. A RECALL BOTH PUBLISHED AND PENDING, on the two language copies of one
   URL. CFIA serves every recall at /en/alert-recall/<english-slug> AND
   /fr/avis-rappel/<french-slug>; the slugs share no text, so
   _normalize_url_for_dedup cannot pair them the way it pairs admin.ch's
   /de/ /fr/ /it/ message ids. The Coalho cheese recall is published from the
   FRENCH URL (FD Wow Food Inc., 2026-12-11) and a stripped copy of the
   ENGLISH URL has been looping through Pending, Weekly_Rejected and Rejected
   since 2026-12-11. The Pending copy is archived as duplicate_language_copy,
   which is how AESAN's nine language copies were handled on 2026-10-28. The
   STRUCTURAL pairing needs a content key, not a URL rule, and is reported
   for George rather than guessed at here.

NOTHING IS DELETED FROM AN ARCHIVE. Every verdict stays as written and
today's note is appended beside it.
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Dict

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:                           # pragma: no cover
    sys.path.insert(0, str(ROOT))

XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
JSON = ROOT / "docs" / "data" / "recalls.json"
TODAY = "2026-12-17"
STAMP = f"morning fix pass {TODAY}"

STAMPS = (
    "[needs cleanup: Product not in English]",
    "[needs cleanup: Company/Brand not in English]",
    "[needs cleanup: Reason not in English]",
)

# ── 2. the duplicate that came back ───────────────────────────────────────
DUP_FICHE = "24321"
KEEP_FICHE = "24314"
KEEP_NOTE = (
    f" [{STAMP}: fiche {DUP_FICHE}, Version 2 of this same fiche réf. "
    f"2026-12-0086, was found published again beside this row and was removed "
    f"again today. It was removed on 2026-12-10 and on 2026-12-13 and "
    f"re-promoted on 2026-12-14 by the bare-substring 'superseded' test in "
    f"merge_master, which read the prose of the 2026-12-10 duplicate verdict "
    f"as a retirement of that verdict and thereby unlocked the "
    f"plain-'duplicate:' veto added for this very fiche on 2026-12-13. The "
    f"test now requires the bracket-opening marker shape "
    f"(_carries_superseded_marker), so this removal holds. This row, fiche "
    f"{KEEP_FICHE}, remains the one published copy of the recall.]")
DUP_REJECT_REASON = (
    f"duplicate: fiche {DUP_FICHE} is 'Fiche réf. 2026-12-0086 • Version 2' "
    f"of the recall published under fiche {KEEP_FICHE}; one recall, one row")
DUP_REJECT_NOTE = (
    f"[{STAMP}: duplicate — the published copy wins, for the third time. "
    f"RappelConso re-issued fiche réf. 2026-12-0086 as Version 2 under fiche "
    f"number {DUP_FICHE}; Version 1 is published in Recalls under fiche "
    f"{KEEP_FICHE} since 2026-12-08, and both fiches were read on 2026-12-10 "
    f"and agree on GTIN 0207648000000, the selling-period Lot line, "
    f"Conditionnement, Distributeur, Origine and Motif. rappel.conso.gouv.fr "
    f"is in maintenance today and neither fiche could be re-read, so nothing "
    f"here rests on a fetch made today: the removal rests on the two readings "
    f"of 2026-12-10 recorded in the archive row beside this note. The row was "
    f"removed on 2026-12-10, removed again on 2026-12-13 and re-promoted on "
    f"2026-12-14 past a one-day-old veto; the cause was the bare 'superseded' "
    f"substring test in merge_master and is fixed today. Recorded as an "
    f"archive verdict, not a deletion of the recall — the recall itself stays "
    f"published on its Version 1 row.]")
DUP_UPHELD = (
    f"[UPHELD {STAMP} — the published copy was removed a THIRD time; this "
    f"rejection stands. The word SUPERSEDED in the 2026-12-10 note below is "
    f"that note's prose about the RECALL (Version 2 supersedes Version 1), "
    f"not a retirement of this verdict, and merge_master no longer reads it "
    f"as one. One recall, one row: fiche {KEEP_FICHE} is the published copy.] ")

# ── 2b. the vehicle that came back ────────────────────────────────────────
HONDA_URL = "https://thencc.org.za/product-safety-recalls-3180-honda-accord-and-civic-vehicles/"
HONDA_REASON = (
    "Out of AFTS scope: not a food. The row recalls passenger vehicles "
    "(Honda Accord and Civic) for a passenger-side airbag inflator that can "
    "rupture and send metal fragments into the cabin. This is a food recall "
    "register, however South Africa's NCC files consumer recalls")
HONDA_NOTE = (
    f"[{STAMP}: archived as not-a-food, for the second time. The row was "
    f"removed on 2026-12-13 and was re-queued into Pending on 2026-12-14 "
    f"because _is_terminal_rejection read the prose word 'superseded' in its "
    f"own archive row as a retirement of that row's verdict; that test now "
    f"requires the bracket-opening marker shape and this archival holds. "
    f"pipeline/_publish_gate._non_food_vehicle_blockers does refuse the row "
    f"on the word 'airbag' — verified today — so it was never going to "
    f"publish; it is archived so the register stops carrying a car recall in "
    f"its food queue and tests/test_morning_fix_2026_12_13.py stops going red "
    f"every morning.]")

# ── 8. the language copy that was published and pending at once ───────────
COALHO_EN = "https://recalls-rappels.canada.ca/en/alert-recall/coalho-cheese-cut-no-skewers-and-dadinho-coalho-cheese-recalled-due-staphylococcus"
COALHO_REASON = (
    "duplicate_language_copy: the ENGLISH copy of a CFIA recall already "
    "published in Recalls from its FRENCH URL (FD Wow Food Inc., Coalho "
    "Cheese, Staphylococcus enterotoxin, 2026-12-11)")
COALHO_NOTE = (
    f"[{STAMP}: duplicate_language_copy — the published copy wins. CFIA "
    f"serves one recall at /en/alert-recall/<english-slug> and at "
    f"/fr/avis-rappel/<french-slug>, and the two slugs share no text, so "
    f"_normalize_url_for_dedup cannot pair them the way it pairs admin.ch's "
    f"/de/ /fr/ /it/ message ids. This recall is published in Recalls from "
    f"https://recalls-rappels.canada.ca/fr/avis-rappel/rappel-fromage-coalho-"
    f"coupe-sans-brochettes-et-fromage-coalho-dadinho-en-raison with the "
    f"recalling firm named (FD Wow Food Inc.), while this stripped English "
    f"copy — Product the page <title> plus its markdown H1, Company empty — "
    f"has looped through Pending, Weekly_Rejected and Rejected since "
    f"2026-12-11. Handled as AESAN's nine language copies were on "
    f"2026-10-28. The structural pairing needs a CONTENT key rather than a "
    f"URL rule and is reported to the operator, not guessed at here.]")

# ── 9. THE FABRICATED COMPOSITE ───────────────────────────────────────────
# Ruokavirasto (FI), Pending since 2026-12-04, discovered via yle.fi. Its
# Pathogen read "Lead exceeding limit", which no subscriber alert reaches, so
# the publish gate held it — and the OFFLINE enricher canonicalises that
# string to "Lead (heavy metal)", which clears the gate. Running
# enrich_pending_offline --apply this morning promoted it. THE CITED PAGE WAS
# THEN READ, and it is a different recall in a different year:
#
#   heading  "Maustetut kermaperunat -pussi saattaa sisältää muovinpaloja"
#   company  OSUUSKUNTA MAITOKOLMIO
#   product  "Maitokolmion Kotiruuan juustoiset valkosipulikermaperunat 800 g"
#   hazard   may contain pieces of plastic
#   date     14 November 2025
#   batch    "Tuotteen eränumero / Batch on 6171"
#
# The row asserted Product "Smoked carrots", Pathogen lead, Date 2026-12-04
# and "Recall ID 6171" — and 6171 is the BATCH NUMBER on that page, read as a
# recall id. Every substantive field but the company contradicts the page it
# cites, and the Date is thirteen months from it. The row is archived here on
# the page's own text, BEFORE the promoter runs, so the canonicalisation
# cannot carry it into Recalls again.
#
# SWEPT for the shape across all published rows: no other published row has
# news-only provenance together with a URL year older than its Date (0 of
# 2,776), and of the five other published rows whose Reason carries a
# "Recall ID <n>", none is a Ruokavirasto row and each cites a notice id
# rather than a batch line — they are left alone and reported, not touched.
# The GATE hole — that a bare-hazard canonicalisation can unlock a row whose
# only provenance is a news article — is a policy question for George and is
# reported, not changed here.
FI_URL = ("https://www.ruokavirasto.fi/elintarvikkeet/ohjeita-kuluttajille/"
          "takaisinvedot-2023-/maustetut-kermaperunat-pussi-saattaa-sisaltaa-"
          "muovinpaloja/")
FI_REASON = (
    "fabricated composite: every substantive field contradicts the cited "
    "Ruokavirasto page, which is a 14.11.2025 recall of cheesy garlic cream "
    "potatoes for plastic pieces, not a 2026 lead recall of smoked carrots; "
    "'Recall ID 6171' is that page's batch number")
FI_NOTE = (
    f"[{STAMP}: ARCHIVED AS A FABRICATED COMPOSITE. The page this row cites "
    f"was read today and reads: heading 'Maustetut kermaperunat -pussi "
    f"saattaa sisältää muovinpaloja', company OSUUSKUNTA MAITOKOLMIO, product "
    f"'Maitokolmion Kotiruuan juustoiset valkosipulikermaperunat 800 g', "
    f"hazard 'saattaa sisältää muovin palasia' (may contain pieces of "
    f"plastic), date 14. marraskuuta 2025, 'Tuotteen eränumero / Batch on "
    f"6171', best-before 8.12.2025 and 9.12.2025. The row asserted Product "
    f"'Smoked carrots', Pathogen lead, Date 2026-12-04 and Reason 'The "
    f"product may contain lead. Recall ID 6171' — and 6171 is that page's "
    f"BATCH NUMBER, read as a recall id. The company is the only field the "
    f"page supports. Nothing here says there is no Finnish lead recall: the "
    f"yle.fi article this row was discovered from may well describe a real "
    f"one, and if it does, Ruokavirasto's own notice for it is what this "
    f"register needs — this row is refused because it cites a page that is "
    f"about something else, not because the event is doubted. Archived "
    f"BEFORE the offline promoter runs, because enrich_pending_offline "
    f"canonicalises its 'Lead exceeding limit' to 'Lead (heavy metal)', "
    f"which clears the one gate that was holding it.]")


# ── 3./4./5./6. field repairs on published rows ───────────────────────────
# Each entry: marker in URL -> the fields to set and the original values to
# keep in Notes. Every Japanese value below was read on that recall's own CAA
# detail page today; every French value is the English of the row's OWN
# published string, because rappel.conso.gouv.fr is in maintenance.
RECALLS_FIXES: Dict[str, Dict[str, object]] = {
    "rcl=00000036300": {
        "Company": "Sojitz Foods Corporation",
        "Brand": "Sojitz Foods Corporation",
        "Product": ("Taste-T freshly picked sweet corn — cut sweet corn, "
                    "4-pack; Taste-T freshly picked sweet corn, single cob"),
        "_note": ("CAA 00000036300 read today: 商品名 'Taste-T とれたてスイート"
                  "コーン カットスイートコーン 4P Taste-T とれたてスイートコーン "
                  "1本入', subtitle 「異物（金属異物）混入のおそれ」, 対応開始日 "
                  "2026年12月14日. 双日食料 publishes in English as Sojitz Foods "
                  "Corporation. No lot or best-before is shown on the page, so "
                  "none is added."),
    },
    "rcl=00000036302": {
        "Company": "Yasusaki",
        "Brand": "Yasusaki",
        "Product": "Domestic premium-dried chirimen whitebait, 80 g",
        "_note": ("CAA 00000036302 read today: 商品名 '国産 上乾ちりめん 80g', "
                  "reason 「ふぐの稚魚と疑われる魚種の混入のおそれ」 (a fish species "
                  "suspected of being juvenile pufferfish mixed IN — a foreign "
                  "body, which is why this row's hazard class is correct and "
                  "036298's was not), 対応開始日 2026年12月13日. ヤスサキ publishes "
                  "no English name; standard romanization used."),
    },
    "rcl=00000036303": {
        "Company": "Nihon Shokuhin",
        "Brand": "Nihon Shokuhin",
        "Product": "Hakata no Kaori coarse-ground wieners, 216 g and 577 g",
        "_note": ("CAA 00000036303 read today: 商品名 '博多の薫りあらびきウィンナー"
                  "216g' / '博多の薫りあらびきウィンナー577g', reason 「異物（プラス"
                  "チック製樹脂（ラミネート）片）混入している可能性があることが判明」, "
                  "対応開始日 2026年12月14日. 日本食品 publishes no English name; "
                  "standard romanization used."),
    },
    "rcl=00000036296": {
        "Company": "Tokyo Europe Trading",
        "Brand": "Tokyo Europe Trading",
        "Product": "Baked confectionery: La Sassellese Amaretti",
        "_note": ("CAA 00000036296 read today: 事業者名 '東京ヨーロッパ貿易', 商品名 "
                  "'焼き菓子 ラサッセレーゼアマレッティ', reason 「カビが発生している"
                  "ことが判明」, 対応開始日 2026年12月14日. ラサッセレーゼ is the "
                  "Italian amaretti maker La Sassellese; the brand is kept as "
                  "the brand and only 焼き菓子 (baked confectionery) is "
                  "translated."),
    },
    "rcl=00000036298": {
        "Company": ("Maruei Uchiya (J-Maruei Izumi, Hiromote, Kyokunan, "
                    "Barajima, Okubo, Sakata-kita, Tsuruoka and "
                    "Tsuruoka-minami stores)"),
        "Brand": ("Maruei Uchiya (J-Maruei Izumi, Hiromote, Kyokunan, "
                  "Barajima, Okubo, Sakata-kita, Tsuruoka and "
                  "Tsuruoka-minami stores)"),
        "Product": ("Skinned pufferfish (medium-small), skinned pufferfish "
                    "(large), pufferfish milt (small)"),
        "Pathogen": "Tetrodotoxin (pufferfish toxin)",
        "Reason": ("Risk of food poisoning from pufferfish toxin "
                   "(tetrodotoxin) — business recall registered on the "
                   "Consumer Affairs Agency portal (refund / recall)"),
        "_note": ("CAA 00000036298 read today: 業者名 'マルエーうちや（ジェイマルエー"
                  "泉店、広面店、旭南店、茨島店、大久保店、酒田北店、鶴岡店、鶴岡南店）', "
                  "商品名 'ムキフグ（中小）' 'ムキフグ（大）' 'ふぐ白子（小）', reason "
                  "heading 「ふぐ毒による食中毒のおそれ」, 対応開始日 2026年12月13日. "
                  "THE HAZARD WAS WRONG, not merely untranslated: the row was "
                  "filed as 'Foreign material (suspected juvenile pufferfish)', "
                  "which is 036302's classification, where the pufferfish is a "
                  "foreign body in dried whitebait. Here the product IS "
                  "pufferfish and the authority's own reason is its TOXIN. "
                  "Corrected to Tetrodotoxin (pufferfish toxin); measured as "
                  "passing the publish gate's alert-reachability rule with no "
                  "vocabulary change."),
    },
    "rcl=00000036287": {
        "Company": "Chuo Reizo",
        "Brand": "Chuo Reizo",
        "Product": "CR charcoal-grilled chicken gizzard",
        "_note": ("CAA 00000036287 read today: 事業者名 '中央冷藏', 商品名 "
                  "'CR鶏炭火焼砂肝', reason 「異物（金属）混入のおそれ」, 対応開始日 "
                  "2026年12月03日. 中央冷藏 publishes no English name; standard "
                  "romanization used."),
    },
    "rcl=00000036291": {
        "Company": "Miyagi Kashiten",
        "Brand": "Miyagi Kashiten",
        "Product": "Nama kunpen",
        "_note": ("THE CAA DETAIL PAGE COULD NOT BE READ TODAY: "
                  "https://www.recall.caa.go.jp/result/detail.php?"
                  "rcl=00000036291&screenkbn=01 serves the portal's own food "
                  "listing shell (a table of newly registered recalls, "
                  "00000036306-11) and not a detail page, so rcl=00000036291 "
                  "has aged out of the portal's detail view. This Product and "
                  "Company are therefore the English of the row's OWN "
                  "published strings and NOTHING is added to them — no lot, no "
                  "weight, no best-before, and no gloss on what kunpen is. If "
                  "the page becomes readable again the row should be re-read "
                  "against it. Handled as fiche 24215 was on 2026-12-04."),
    },
    "rcl=00000036293": {
        "Company": "Montoile",
        "Brand": "Montoile",
        "Product": ("Teitoshitsudo — 'no need to hold back' fluffy "
                    "baumkuchen"),
        "_note": ("CAA 00000036293 read today: 事業者名 'モントワール', 商品名 "
                  "'低糖質堂 我慢しなくてもいい ふんわりバウム', reason 「カビによる"
                  "汚染」, 対応開始日 2026年12月11日. 低糖質堂 is kept as the brand "
                  "in romanization rather than rendered 'low-sugar', which "
                  "would state a nutritional claim the page does not make "
                  "about the recalled lots."),
    },
    "rcl=00000036294": {
        "Company": "Toyo Suisan",
        "Brand": "Toyo Suisan",
        "Product": "Ramen to finish off a hot pot",
        "Reason": ("The outer seal may open if the pack is knocked in "
                   "transit, risking deterioration and foreign material "
                   "during long storage — business recall registered on the "
                   "Consumer Affairs Agency portal (refund / recall)"),
        "_note": ("CAA 00000036294 read today: 事業者名 '東洋水産', 商品名 "
                  "'鍋の〆に食べるラーメン', reason 「製品輸送等の際に衝撃が加わると"
                  "外装シール部が開封してしまう可能性があり長期保管中に変質及び異物"
                  "混入のおそれ」, 対応開始日 2026年12月14日. The Reason is "
                  "extended from the bare 'Foreign material' to the "
                  "authority's own sentence, which names the seal as the "
                  "cause; nothing is added beyond what that heading says."),
    },
    "/fiche-rappel/24394/": {
        "Product": "Shredded chicken (chiffonnade de poulet) — l'Original — kosher",
        "_note": ("rappel.conso.gouv.fr IS IN MAINTENANCE TODAY — fiche 24394 "
                  "and the category listing both return 'Site en maintenance' "
                  "— so this Product is the English of the row's OWN published "
                  "string and NOTHING is added to it: no lot, no GTIN, no "
                  "weight, no use-by. 'l'Original' is kept as the product line "
                  "name and 'casher' is translated as kosher. Handled as fiche "
                  "24215 was on 2026-12-04."),
    },
    "/fiche-rappel/24386/": {
        "Product": "Turkey mince, 350 g — Volandrie",
        "_note": ("rappel.conso.gouv.fr is in maintenance today, so this "
                  "Product is the English of the row's OWN published string "
                  "and nothing is added to it."),
    },
    "/fiche-rappel/24385/": {
        "Product": "Table potatoes, 5 kg — Eco+",
        "Reason": "Presence of metal foreign bodies in the bag",
        "_note": ("rappel.conso.gouv.fr is in maintenance today, so both "
                  "values are the English of the row's OWN published strings "
                  "and nothing is added to them. THE REASON WAS A "
                  "HALF-TRANSLATION with its words out of order — 'Risk of "
                  "corps étrangers métalliques dans le sachet presence' — the "
                  "extractor's English template wrapped around untranslated "
                  "French. THE PRODUCT WAS WHOLLY FRENCH AND CARRIED NO "
                  "PRODUCT STAMP, only the Reason stamp: product_needs_english"
                  "() had nothing to count, because 'pommes', 'terre', "
                  "'consommation' and 'eco' were in no list at all. That is "
                  "the fifth measurement of this hole ('pâté' 2026-10-27, "
                  "'sandwich' 2026-11-24, 'chantilly' 2026-11-26, 'filet de "
                  "hareng' 2026-11-28). Fixed in pipeline/_language.py and "
                  "measured over every published Product as firing on this row "
                  "and nothing else."),
    },
    "/fiche-rappel/24392/": {
        "Product": "Red soup fish, 3 kg MED, sold loose — RIGAILL",
        "_note": ("rappel.conso.gouv.fr is in maintenance today, so this "
                  "Product is the English of the row's OWN published string "
                  "and nothing is added to it. 'Détail' is the French retail "
                  "term for sold loose at the counter; 'MED' and 'RIGAILL' are "
                  "kept exactly as published."),
    },
    "/newnsb/C0i1wvfClE9n": {
        "Pathogen": "Chlorpyrifos (pesticide residue)",
        "_note": ("the Product cleanup stamp on this row was STALE (the "
                  "stamp text is deliberately NOT quoted here: a note that "
                  "quotes it re-creates a live stamp for the next scan, which "
                  "is the defect pipeline/_notes.py's own docstring warns "
                  "about). product_needs_english('Express Bulgur & Quinoa') returns "
                  "False, measured today. The Product was repaired on an "
                  "earlier pass and the stamp was never removed, so the stamp "
                  "is removed here and NO field is changed. The FSVO title "
                  "already recorded in this row's Notes is the German source. "
                  "SEPARATELY, this row's Pathogen was the bare "
                  "'Chlorpyrifos' while the row's OWN enrichment note records "
                  "\"offline-enrich 2026-12-13: Pathogen '' -> 'Chlorpyrifos "
                  "(pesticide residue)'\" — the class was dropped after the "
                  "enricher wrote it, which left "
                  "tests/test_enricher_reads_bisphenol_and_pesticides.py red "
                  "on main, because infer_pathogen() reads this row as "
                  "'Pesticide residues' and the published value no longer "
                  "said so. The enricher's own value is restored. I DID NOT "
                  "FIND WHAT TRUNCATED IT and am not guessing: swept all "
                  "2,776 published rows for the shape — a row whose own "
                  "offline-enrich note disagrees with its published Pathogen "
                  "— and this is the ONLY one, so whatever did it has struck "
                  "once."),
    },
}

# ── 7. Pending field repairs, from the pages read today ───────────────────
PENDING_FIXES: Dict[str, Dict[str, object]] = {
    "tasti-brand-various-products-recalled": {
        "Company": "Tasti Products Limited",
        "Brand": "Tasti",
        "Product": ("Sesame Seeds, 100 g; Snak Logs Carob Coated Apricot, "
                    "240 g; Snak Logs Carob Coated Fruit and Nut, 240 g"),
        "Pathogen": "Foreign material (metal)",
        "Reason": "The products may contain metal wire, which is foreign matter",
        "Date": "2026-12-15",
        "_note": ("[%s: repaired from the MPI page itself, read today. "
                  "Product was 'Last reviewed: 16.12.26' — the page's own "
                  "footer line, captured as the product name — with Company "
                  "empty, which is the field the publish gate was refusing it "
                  "on, and a SCRAPE DATE in Date. The page reads: heading "
                  "'Tasti brand various products recalled because the products "
                  "may contain foreign matter (metal wire)', 'Recalled on 15 "
                  "December 2026 by Tasti Products Limited', the three pack "
                  "sizes above, and best-before dates in 2027. Date corrected "
                  "from the scrape date 2026-12-16 to the recall date the page "
                  "states. No best-before list is copied into Product.]"
                  % STAMP),
    },
    "quoriom-brand-probiotics-honey-herb-recalled-due-yeast-and-mold": {
        "Company": "Wandler Probiotics Inc.",
        "Brand": "Quoriom+",
        "Product": ("Probiotics Honey Herb, 480 ml (UPC 6 28774 56206 9); "
                    "Probiotics Honey Herb, 1000 ml (UPC 6 28774 56207 6)"),
        "Pathogen": "Mold",
        "Reason": "Yeast and mold (microbial contamination — quality/spoilage)",
        "Date": "2026-12-03",
        "_note": ("[%s: repaired from the CFIA page itself, read today. "
                  "Product was the page <title> plus its markdown H1 — "
                  "'Quoriom+ brand Probiotics Honey Herb recalled due to yeast "
                  "and mold - Canada.ca\\n\\n# Quoriom+ brand …' — and Company "
                  "was empty, which is what the publish gate refused it on "
                  "while the recalling firm sat on the page. The page reads: "
                  "recalling firm Wandler Probiotics Inc., brand Quoriom+ (the "
                  "page's own brand link spells it Quorium+, a discrepancy on "
                  "the authority's page and not a transcription error here), "
                  "the two sizes and UPCs above, issue 'Food - Microbial "
                  "contamination - Non harmful (quality/spoilage)', Class 3, "
                  "recall date 2026-12-03, last updated 2026-12-10, "
                  "distributed in AB, BC, NB, ON and SK. Date corrected from "
                  "the last-updated date to the recall date.]" % STAMP),
    },
}


def _cells(ws) -> Dict[str, int]:
    head = [str(c.value) for c in ws[1]]
    return {name: head.index(name) + 1 for name in head}


def _strip_stamps(notes: str) -> str:
    if notes.strip().lower() in ("", "nan", "none"):
        return ""
    for stamp in STAMPS:
        notes = notes.replace(stamp, "")
    return " ".join(notes.split())


def _row_dict(ws, r, col) -> Dict[str, object]:
    return {name: ws.cell(r, idx).value for name, idx in col.items()}


def _archive(wb, src: Dict[str, object], reason: str, note: str) -> None:
    """Append a verdict row to Rejected. Never edits an existing one."""
    rej = wb["Rejected"]
    rcol = _cells(rej)
    out = [None] * len(rcol)
    for name, idx in rcol.items():
        if name in src:
            out[idx - 1] = src[name]

    def put(name, value):
        if name in rcol:
            out[rcol[name] - 1] = value

    put("Notes", (note + " || " + _strip_stamps(str(src.get("Notes") or ""))).strip())
    put("Status", "rejected")
    put("RejectedBy", STAMP)
    put("RejectedAt", TODAY)
    put("RejectReason", reason)
    put("RejectionReason", reason)
    put("Reviewed", "Y")
    rej.append(out)


def fix_published_rows(wb) -> int:
    """Translate, correct and de-stamp the published rows named above."""
    ws = wb["Recalls"]
    col = _cells(ws)
    done = 0
    for marker, spec in RECALLS_FIXES.items():
        hits = [r for r in range(2, ws.max_row + 1)
                if marker.lower() in str(ws.cell(r, col["URL"]).value or "").lower()]
        if len(hits) != 1:
            raise SystemExit(
                f"expected exactly 1 Recalls row for {marker!r}, found "
                f"{len(hits)} — main has moved under this repair; nothing "
                f"written")
        r = hits[0]
        notes = str(ws.cell(r, col["Notes"]).value or "")
        if STAMP in notes:
            continue
        bits = [_strip_stamps(notes)]
        for field in ("Company", "Brand", "Product", "Pathogen", "Reason"):
            if field not in spec:
                continue
            old = str(ws.cell(r, col[field]).value or "")
            new = str(spec[field])
            if old != new:
                bits.append(f"[original {field.lower()}: {old}]")
                ws.cell(r, col[field]).value = new
        bits.append(f"[{STAMP}: {spec['_note']}]")
        ws.cell(r, col["Notes"]).value = " ".join(b for b in bits if b)
        if "LastUpdated" in col:
            ws.cell(r, col["LastUpdated"]).value = TODAY
        done += 1
    return done


def drop_duplicate_fiche(wb) -> int:
    """Remove fiche 24321 from Recalls for the third time."""
    ws = wb["Recalls"]
    col = _cells(ws)

    def find(f):
        return [r for r in range(2, ws.max_row + 1)
                if f"/fiche-rappel/{f}/" in str(ws.cell(r, col["URL"]).value or "").lower()]

    keep = find(KEEP_FICHE)
    if len(keep) != 1:
        raise SystemExit(
            f"expected exactly 1 Recalls row for the surviving fiche "
            f"{KEEP_FICHE}, found {len(keep)} — main has moved; nothing written")
    dup = find(DUP_FICHE)
    if not dup:
        print(f"  fiche {DUP_FICHE}: already removed by this script")
        return 0
    if len(dup) != 1:
        raise SystemExit(
            f"expected at most 1 Recalls row for fiche {DUP_FICHE}, found "
            f"{len(dup)} — main has moved; nothing written")

    kn = str(ws.cell(keep[0], col["Notes"]).value or "")
    if STAMP not in kn:
        ws.cell(keep[0], col["Notes"]).value = (kn + KEEP_NOTE).strip()
        if "LastUpdated" in col:
            ws.cell(keep[0], col["LastUpdated"]).value = TODAY

    _archive(wb, _row_dict(ws, dup[0], col), DUP_REJECT_REASON, DUP_REJECT_NOTE)
    ws.delete_rows(dup[0], 1)
    print(f"  fiche {DUP_FICHE}: removed from Recalls, verdict appended to Rejected")
    return 1


def drop_duplicate_from_weekly_review(wb) -> int:
    """Weekly_Review records the promotion; a removed row must leave it.

    tests/test_morning_fix_2026_12_13.py checks the workbook AND Weekly_Review
    for the duplicate, and rightly: the Sunday review slice is what the
    reviewer reads, so a row the register no longer publishes must not be
    sitting in it waiting to be re-approved.
    """
    if "Weekly_Review" not in wb.sheetnames:
        return 0
    ws = wb["Weekly_Review"]
    col = _cells(ws)
    if "URL" not in col:
        return 0
    done = 0
    for r in range(ws.max_row, 1, -1):
        if f"/fiche-rappel/{DUP_FICHE}/" in str(ws.cell(r, col["URL"]).value or "").lower():
            ws.delete_rows(r, 1)
            done += 1
            print(f"  Weekly_Review:{r}: duplicate fiche {DUP_FICHE} removed")
    return done


def uphold_archive_verdicts(wb) -> int:
    """Say, on the archive rows, that today's removals stand."""
    targets = {f"/fiche-rappel/{DUP_FICHE}/": DUP_UPHELD}
    done = 0
    for sheet in ("Weekly_Rejected", "Rejected"):
        if sheet not in wb.sheetnames:
            continue
        ws = wb[sheet]
        col = _cells(ws)
        if "URL" not in col or "Notes" not in col:
            continue
        for r in range(2, ws.max_row + 1):
            url = str(ws.cell(r, col["URL"]).value or "").lower()
            for marker, note in targets.items():
                if marker not in url:
                    continue
                cur = str(ws.cell(r, col["Notes"]).value or "")
                if cur.strip().lower() in ("nan", "none"):
                    cur = ""
                if f"UPHELD {STAMP}" in cur:
                    continue
                ws.cell(r, col["Notes"]).value = (note + cur).strip()
                done += 1
                print(f"  {sheet}:{r}: archive verdict UPHELD")
    return done


def archive_pending(wb) -> int:
    """Archive the two Pending rows that must not be in the food queue."""
    pend = wb["Pending"]
    col = _cells(pend)
    jobs = ((HONDA_URL, HONDA_REASON, HONDA_NOTE),
            (COALHO_EN, COALHO_REASON, COALHO_NOTE),
            (FI_URL, FI_REASON, FI_NOTE))
    done = 0
    for url, reason, note in jobs:
        key = url.rstrip("/").lower()
        for r in range(pend.max_row, 1, -1):
            if str(pend.cell(r, col["URL"]).value or "").rstrip("/").lower() != key:
                continue
            _archive(wb, _row_dict(pend, r, col), reason, note)
            pend.delete_rows(r, 1)
            done += 1
            print(f"  Pending:{r}: archived ({url[-44:]})")
    return done


def _requeue_from_archive(wb, marker: str):
    """Rebuild 2026-12-17: after this patch was written, main's pipeline
    rejected the row for the very defects this repair fixes (headline Product,
    empty Company). Bring it back from Weekly_Rejected into Pending so the
    repair below can fill it in, and mark every archive copy SUPERSEDED.
    Returns the new Pending row number, or None if no archive copy exists."""
    pend = wb["Pending"]
    pcol = _cells(pend)
    src = None
    for name in ("Weekly_Rejected", "Rejected"):
        if name not in wb.sheetnames:
            continue
        ws = wb[name]
        h = [c.value for c in ws[1]]
        if "URL" not in h:
            continue
        rc = next((h.index(c) + 1 for c in ("RejectionReason", "RejectReason") if c in h), None)
        for r in range(2, ws.max_row + 1):
            if marker not in str(ws.cell(r, h.index("URL") + 1).value or "").lower():
                continue
            if src is None:
                src = {k: ws.cell(r, i + 1).value for i, k in enumerate(h)}
            if rc:
                cur = str(ws.cell(r, rc).value or "")
                if not cur.startswith("[SUPERSEDED rebuild 2026-12-17"):
                    ws.cell(r, rc).value = ("[SUPERSEDED rebuild 2026-12-17 — re-queued and "
                                            "repaired from the CFIA page by the morning fix] " + cur)
            if "Reviewed" in h:
                ws.cell(r, h.index("Reviewed") + 1).value = "SUPERSEDED"
    if src is None:
        return None
    head = [c.value for c in pend[1]]
    keep = ("Date", "Source", "Company", "Brand", "Product", "Pathogen", "Reason",
            "Class", "Country", "Region", "Tier", "Outbreak", "URL")
    out = [src.get(k) if k in keep else None for k in head]
    if "Status" in head:
        out[head.index("Status")] = "pending"
    if "Notes" in head:
        out[head.index("Notes")] = ""
    pend.append(out)
    print(f"  Pending:{pend.max_row}: re-queued from the archive ({marker[:40]})")
    return pend.max_row


def fix_pending_rows(wb) -> int:
    """Fill the fields the source pages publish, read today."""
    pend = wb["Pending"]
    col = _cells(pend)
    done = 0
    for marker, spec in PENDING_FIXES.items():
        hits = [r for r in range(2, pend.max_row + 1)
                if marker in str(pend.cell(r, col["URL"]).value or "").lower()]
        if not hits:
            r = _requeue_from_archive(wb, marker)
            if r:
                hits = [r]
        if len(hits) != 1:
            raise SystemExit(
                f"expected exactly 1 Pending row for {marker!r}, found "
                f"{len(hits)} — main has moved; nothing written")
        r = hits[0]
        notes = str(pend.cell(r, col["Notes"]).value or "")
        if STAMP in notes:
            continue
        bits = [_strip_stamps(notes)]
        for field in ("Company", "Brand", "Product", "Pathogen", "Reason", "Date"):
            if field not in spec or field not in col:
                continue
            old = str(pend.cell(r, col[field]).value or "")
            new = str(spec[field])
            if old != new:
                bits.append(f"[original {field.lower()}: {old[:160]}]")
                pend.cell(r, col[field]).value = new
        bits.append(str(spec["_note"]))
        pend.cell(r, col["Notes"]).value = " ".join(b for b in bits if b)
        done += 1
        print(f"  Pending:{r}: repaired from its own source page ({marker[:40]})")
    return done


def main() -> int:
    import openpyxl
    from pipeline.merge_master import mirror_json_from_xlsx

    wb = openpyxl.load_workbook(XLSX)
    fixed = fix_published_rows(wb)
    removed = drop_duplicate_fiche(wb)
    wr = drop_duplicate_from_weekly_review(wb)
    upheld = uphold_archive_verdicts(wb)
    archived = archive_pending(wb)
    repaired = fix_pending_rows(wb)
    wb.save(XLSX)
    wb.close()
    print(f"PUBLISHED_ROWS_FIXED={fixed}  ROWS_REMOVED_FROM_RECALLS={removed}  "
          f"WEEKLY_REVIEW_ROWS_REMOVED={wr}  "
          f"ARCHIVE_VERDICTS_UPHELD={upheld}  PENDING_ARCHIVED={archived}  "
          f"PENDING_REPAIRED={repaired}")
    print(f"recalls.json re-mirrored: {mirror_json_from_xlsx(XLSX, JSON)} rows")
    return 0


if __name__ == "__main__":                              # pragma: no cover
    raise SystemExit(main())
