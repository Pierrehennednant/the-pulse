"""Travel feed outage tests for the Day Probability Calendar.

Dec 30, 2026, from ~09:24 ET: Yahoo answered NQ=F 5-minute requests with
no bars on BOTH travel feeds (yfinance: "possibly delisted; no price data
found"; the chart API: 200 with no timestamps, never logged). Daily bars
and VIX kept working. The meter read "No reading yet" all night and the
09:30 travel lock could not fire. Fixes under test:
  1. a feed falls back to MNQ=F when NQ=F returns nothing;
  2. after 09:30 the day's measured travel is kept, so a later outage
     can't erase it;
  3. when both feeds return nothing, travel_feed_down is set.

Run: python3 tests/test_calendar_travel_feed_outage.py
"""
import importlib.util
import os
import sys
import tempfile
import types
from datetime import date, datetime, timedelta

HERE = os.path.dirname(os.path.abspath(__file__))
MODULE_PATH = os.path.join(HERE, "..", "pipelines", "probability_calendar.py")


def _load_module():
    import json
    yf = types.ModuleType("yfinance")
    sys.modules.setdefault("yfinance", yf)
    utils = types.ModuleType("utils")
    utils.__path__ = []
    cache_mod = types.ModuleType("utils.cache")

    class _Cache:
        def load(self, key):
            return None

        def save(self, key, data):
            pass

    cache_mod.cache = _Cache()
    cache_mod.Cache = _Cache
    lock_mod = types.ModuleType("utils.file_lock")

    def _write(path, data):
        with open(path, "w") as f:
            json.dump(data, f)

    lock_mod.atomic_write_json = _write
    logger_mod = types.ModuleType("utils.logger")

    class _Logger:
        def __init__(self):
            self.lines = []

        def log(self, msg, *a, **k):
            self.lines.append(msg)

    logger_mod.pulse_logger = _Logger()
    sys.modules["utils"] = utils
    sys.modules["utils.cache"] = cache_mod
    sys.modules["utils.file_lock"] = lock_mod
    sys.modules["utils.logger"] = logger_mod
    spec = importlib.util.spec_from_file_location(
        "probability_calendar_under_test_outage", MODULE_PATH)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


pc = _load_module()
ET = pc.ET
pc.TRAVEL_KEPT_FILE = os.path.join(tempfile.mkdtemp(), "travel.json")

results = []


def check(name, ok):
    results.append((name, bool(ok)))
    print(("PASS  " if ok else "FAIL  ") + name)


TUE = date(2026, 12, 29)
WED = date(2026, 12, 30)
PRIOR_CLOSE = 25000.0
DAILY = [(ET.localize(datetime(TUE.year, TUE.month, TUE.day, 0, 0)),
          24900.0, 25100.0, 24800.0, PRIOR_CLOSE)]


def overnight_bars(lo, hi):
    """5m bars 18:00 Tue -> 09:30 Wed, ranging lo..hi."""
    out = []
    t = ET.localize(datetime(2026, 12, 29, 18, 0))
    end = ET.localize(datetime(2026, 12, 30, 9, 30))
    i = 0
    while t <= end:
        h = hi if i == 50 else hi - 10
        l = lo if i == 100 else lo + 10
        out.append((t, (h + l) / 2, h, l, (h + l) / 2))
        t += timedelta(minutes=5)
        i += 1
    return out


def make(nq_a, nq_b, mnq_a=(), mnq_b=()):
    cal = pc.ProbabilityCalendar.__new__(pc.ProbabilityCalendar)

    def fetch_a(sym, period, interval):
        if interval == "1d":
            return DAILY
        return list(nq_a if sym == "NQ=F" else mnq_a)

    def fetch_b(sym, range_, interval):
        return list(nq_b if sym == "NQ=F" else mnq_b)

    cal._fetch_bars = fetch_a
    cal._fetch_bars_chart = fetch_b
    return cal


good = overnight_bars(24750.0, 25250.0)   # 500 pts = 2.0% travel
at_0931 = ET.localize(datetime(2026, 12, 30, 9, 31))
at_1400 = ET.localize(datetime(2026, 12, 30, 14, 0))

# Normal day: both feeds answer, no outage flag.
f = make(good, good)._market_facts(WED, at_0931)
check("both feeds -> travel 2.00%, feed not down",
      f["travel_pct"] is not None and abs(f["travel_pct"] - 2.0) < 1e-9
      and f["travel_feed_down"] is False)

# NQ=F empty on both feeds, MNQ=F answers -> same reading.
f = make([], [], good, good)._market_facts(WED, at_0931)
check("NQ=F empty, MNQ=F answers -> travel 2.00%",
      f["travel_pct"] is not None and abs(f["travel_pct"] - 2.0) < 1e-9
      and f["travel_feed_down"] is False)

# Measured at 09:31, outage at 14:00 -> kept read still decides.
make(good, good)._market_facts(WED, at_0931)
f = make([], [])._market_facts(WED, at_1400)
check("outage after 09:30 -> kept 09:30 read, lock still at 2.00%",
      f["travel_pct"] is not None and abs(f["travel_pct"] - 2.0) < 1e-9
      and f["travel_feed_down"] is True)

# Kept read is today's only: tomorrow's outage doesn't reuse it.
os.remove(pc.TRAVEL_KEPT_FILE)
f = make([], [])._market_facts(WED, at_1400)
check("outage, nothing kept -> travel None, feed down",
      f["travel_pct"] is None and f["travel_feed_down"] is True)

# Before 09:30 an outage never reaches for a kept number.
make(good, good)._market_facts(WED, at_0931)
f = make([], [])._market_facts(date(2026, 12, 31),
                               ET.localize(datetime(2026, 12, 31, 8, 0)))
check("next morning pre-09:30 outage -> no stale kept number",
      f["travel_pct"] is None)

# Rating: feed down and no travel -> the day says so (0 points).
facts = {k: None for k in ("prev_rank", "prev2_rank", "prev_close_pos",
                           "median10_rank", "travel_pct", "travel_high_pct",
                           "travel_low_pct", "travel_net_pct",
                           "travel_low_first", "weekend_gap_pct",
                           "travel_sources", "tonight_travel_pct")}
facts.update({"travel_contested": False, "travel_feed_down": True})
cal = pc.ProbabilityCalendar.__new__(pc.ProbabilityCalendar)
block = cal._rate_day(WED, WED, {}, {}, facts, None,
                      monday_of=date(2026, 12, 28), quiet_week_known=True,
                      frozen_past=False, speeches={}, speech_suspects={})
text = " ".join(str(r) for r in (block.get("reasons") or []))
check("feed down -> reason says travel couldn't be measured",
      "couldn't be measured" in text)

failed = [n for n, ok in results if not ok]
print(f"\n{len(results) - len(failed)}/{len(results)} passed")
sys.exit(1 if failed else 0)
