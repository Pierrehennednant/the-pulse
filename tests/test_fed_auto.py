"""Automated minutes read: baseline, fetch, verdict guards, vote, expiry,
manual override. No network: Haiku and federalreserve.gov are stand-ins.

Run: python3 tests/test_fed_auto.py
"""
import json
import os
import sys
from datetime import date, datetime
from zoneinfo import ZoneInfo

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
sys.path.insert(0, ROOT)
from utils import fed_auto as fa, fed_read as fr

TZ = ZoneInfo("America/New_York")
results = []


def check(name, ok):
    results.append((name, bool(ok)))
    print(("PASS  " if ok else "FAIL  ") + name)


def at(d, h, m=0):
    return datetime(2026, 12, d, h, m, tzinfo=TZ)


DATES = {date(2026, 10, 28), date(2026, 12, 9)}
SEP = {'2026-12-09': {2027: 4.6}}
KEY = "FOMC Meeting Minutes::2026-12-30"
SHIFT = "Many participants judged that increases larger than 25 basis points would likely be appropriate soon."
MINUTES = "Minutes of the Federal Open Market Committee. " + "filler words here. " * 600 + SHIFT


def row():
    return {"title": "FOMC Meeting Minutes", "event_date": "2026-12-30",
            "time_est": "Wed Dec 30, 02:00 PM EST", "impact": "High"}


def reply(verdict="market_moving", direction="bearish", quote=SHIFT, conf=0.9):
    return json.dumps({"verdict": verdict, "direction": direction, "confidence": conf,
                       "plan": "The Fed plans more hikes.", "takeaway": "Surprise, bearish. Bigger hikes.",
                       "quote": quote})


def drive(store, now, verdict=None, minutes=MINUTES, logs=None):
    def fetch(url):
        return minutes if 'fomcminutes' in url else "Statement text."
    def ask(prompt, n):
        return (verdict or reply()) if 'JSON only' in prompt else "Plan: more hikes. Worry: inflation."
    def save(k, v):
        store[k] = v
    fa.run([row()], now, TZ, get_reads=lambda: store, save_read=save, fetch_text=fetch,
           fetch_presser=lambda d: "Presser.", ask=ask, sep_medians=SEP,
           decision_dates=DATES, log=(logs.append if logs is not None else lambda m: None))


def merged(store):
    return fr.merge_fed_reads([row()], store, TZ)[0]


def vote(store, now, others=()):
    e = merged(store)
    return fa.vote_for(e, [e, *others], now, TZ, {'FOMC Meeting Minutes'})


check("meeting found from the release date", fa.meeting_date(date(2026, 12, 30), DATES) == date(2026, 12, 9))

s = {}
drive(s, at(30, 9))
check("baseline written before release", s[KEY]["expected_source"] == "auto" and "auto" not in s[KEY])
release = at(30, 14)
_, err = fr.apply_update(s[KEY], "rewritten", "", "", at(30, 14, 5), release)
check("auto baseline locks at release", err is not None)

s = {}
drive(s, at(30, 9))
drive(s, at(30, 14, 5), minutes=None)
check("fetch failure: Pending, no verdict", "auto" not in s[KEY] and vote(s, at(30, 14, 6)) is None)

drive(s, at(30, 14, 10))
check("planted shift scores bearish, under cap", vote(s, at(30, 14, 11)) == -0.315 and s[KEY]["tag"] == "bearish")

s = {}
drive(s, at(30, 14, 5), verdict=reply(quote="The committee will hike by fifty at every meeting next year."))
check("made-up quote: no_surprise, no vote",
      s[KEY]["tag"] == "no_surprise" and vote(s, at(30, 15)) is None
      and s[KEY]["auto"]["takeaway"].startswith("No surprise."))
check("replay after release marks Expected as written after", merged(s)["fed_read"]["expected_after_release"])

s = {}
drive(s, at(30, 14, 5), verdict=reply("no_surprise", "none"))
check("no-surprise path: no vote", s[KEY]["tag"] == "no_surprise" and vote(s, at(30, 15)) is None)

s = {}
drive(s, at(30, 14, 5), verdict="garbage")
check("unreadable verdict stays Pending", "auto" not in s[KEY])

for bad in ("nan", 7, None):
    s = {}
    drive(s, at(30, 14, 5), verdict=reply(conf=bad))
    check(f"bad confidence {bad} clamps to 0.5", vote(s, at(30, 15)) == -0.175)

s = {}
drive(s, at(30, 14, 5))
claims = {"title": "Unemployment Claims", "impact": "High", "event_date": "2026-12-31",
          "time_est": "Thu Dec 31, 08:30 AM EST"}
check("votes until the next red-folder print", vote(s, at(31, 8, 29), [claims]) is not None)
check("expires at the next red-folder print", vote(s, at(31, 8, 30), [claims]) is None)
friday = datetime(2027, 1, 1, 16, 0, tzinfo=TZ)
check("expires Friday 4 PM", vote(s, at(31, 9)) is not None and vote(s, friday) is None)

now = at(30, 15)
old = s[KEY]
new, err = fr.apply_update(old, old["expected"], "", "bullish", now, release)
s[KEY] = fa.apply_manual(old, new, now)
check("hand flip wins and is marked manual", s[KEY]["tag_source"] == "manual" and vote(s, now) == 0.2625)
drive(s, at(30, 15, 5))
check("auto never overwrites a hand tag", s[KEY]["tag"] == "bullish")

s[KEY] = fa.apply_manual(s[KEY], None, now)
drive(s, at(30, 15, 10))
check("hand clear stays cleared", s[KEY].get("cleared_by_hand") and vote(s, now) is None
      and "fed_read" not in merged(s))

check("old hand reads without a source never vote",
      vote({KEY: {"expected": "x", "tag": "bearish"}}, now) is None)
check("hawkish/dovish replaced", fa.plain_words("Hawkish, not dovish") == "bearish, not bullish")

failed = [n for n, ok in results if not ok]
print(f"\n{len(results) - len(failed)}/{len(results)} passed")
sys.exit(1 if failed else 0)
