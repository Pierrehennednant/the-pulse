"""Holiday-block tests for the Day Probability Calendar.

Covers Pierre's 2026-11-22 catch: the week of Nov 23 rendered only
four blocks — Thursday (Thanksgiving, a full market closure) was
skipped entirely. His ruling: the day must still appear, as DON'T
LOOK, with the holiday named, so no holiday ever slips past
unnoticed in the strip.

Run: python3 tests/test_calendar_holiday_block.py
"""
import importlib.util
import os
import sys
import types
from datetime import datetime

HERE = os.path.dirname(os.path.abspath(__file__))
MODULE_PATH = os.path.join(HERE, "..", "pipelines", "probability_calendar.py")
if not os.path.exists(MODULE_PATH):
    MODULE_PATH = os.path.join(HERE, "probability_calendar.py")


def _load_module():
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

    cache_mod.Cache = _Cache
    lock_mod = types.ModuleType("utils.file_lock")
    lock_mod.atomic_write_json = lambda path, data: None
    logger_mod = types.ModuleType("utils.logger")

    class _Logger:
        def log(self, *a, **k):
            pass

    logger_mod.pulse_logger = _Logger()
    sys.modules["utils"] = utils
    sys.modules["utils.cache"] = cache_mod
    sys.modules["utils.file_lock"] = lock_mod
    sys.modules["utils.logger"] = logger_mod

    spec = importlib.util.spec_from_file_location(
        "probability_calendar_under_test", MODULE_PATH)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


pc = _load_module()


class Facts(dict):
    def __missing__(self, key):
        return None


class FakeCache:
    def __init__(self, payload):
        self.payload = payload

    def load(self, key):
        return self.payload

    def save(self, key, data):
        pass


def ev(dstr, title, impact="High"):
    return {"event_date": dstr, "title": title, "impact": impact}


def run_case(frozen_dt, events, markers=(), saved=None):
    class FrozenDateTime(datetime):
        FIXED = frozen_dt

        @classmethod
        def now(cls, tz=None):
            return cls.FIXED

    pc.datetime = FrozenDateTime
    cal = pc.ProbabilityCalendar.__new__(pc.ProbabilityCalendar)
    cal.cache = FakeCache({"data": {"events": events}})
    cal._mem = None
    cal._mem_ts = None
    cal._market_facts = lambda today, now: Facts(
        {"travel_pct": None, "tonight_travel_pct": None})
    cal._pulse_confidence = lambda: None
    cal._load_history = lambda: {}
    cal._save_history = (
        (lambda history: saved.update(history)) if saved is not None
        else (lambda history: None))
    cal._load_earnings_markers = lambda: list(markers)
    return cal._compute()


def day(payload, dstr):
    for week in payload["weeks"]:
        for block in week["days"]:
            if block["date"] == dstr:
                return block
    raise AssertionError(f"no block for {dstr}")


def all_blocks(payload):
    return [b for w in payload["weeks"] for b in w["days"]]


results = []


def check(name, cond):
    results.append((name, bool(cond)))
    print(("PASS" if cond else "FAIL"), "-", name)


TG_WEEK = [ev("2026-11-25", "Core PCE Price Index m/m"),
           ev("2026-11-25", "Prelim GDP q/q")]
LAST_WEEK = [ev("2026-11-17", "Retail Sales m/m"),
             ev("2026-11-17", "Core Retail Sales m/m")]

# Case 1 — the catch itself: Sunday Nov 22, Thanksgiving week covered.
p = run_case(datetime(2026, 11, 22, 10, 0, tzinfo=pc.ET), TG_WEEK)
check("Thanksgiving week renders five blocks", len(all_blocks(p)) == 5)
thu = day(p, "2026-11-26")
check("Thursday is DON'T LOOK", thu["rating"] == "DON'T LOOK")
check("Thursday names Thanksgiving",
      any("Thanksgiving" in r for r in thu["reasons"]))
check("Thursday paragraph names Thanksgiving",
      "Thanksgiving" in thu.get("reasons_paragraph", ""))
check("Thursday weekday label", thu["weekday"] == "Thursday")
check("Wednesday still rated (release day)",
      day(p, "2026-11-25")["rating"] == "PROBABLE")
check("Friday still present", day(p, "2026-11-27")["weekday"] == "Friday")

# Case 2 — pending week: Saturday Nov 21, EC cache still holds last
# week. The holiday block must show anyway; the rest stay PENDING.
p = run_case(datetime(2026, 11, 21, 9, 0, tzinfo=pc.ET), LAST_WEEK)
thu = day(p, "2026-11-26")
check("Pending week: Thursday still DON'T LOOK with the holiday named",
      thu["rating"] == "DON'T LOOK"
      and any("Thanksgiving" in r for r in thu["reasons"]))
others = [b["rating"] for b in all_blocks(p) if b["date"] != "2026-11-26"]
check("Pending week: the four trading days stay PENDING",
      others == ["PENDING"] * 4)

# Case 3 — Thanksgiving Day itself: block is today, and the holiday
# block is never written into the frozen history store.
saved = {}
p = run_case(datetime(2026, 11, 26, 9, 0, tzinfo=pc.ET), TG_WEEK,
             saved=saved)
thu = day(p, "2026-11-26")
check("On Thanksgiving: block marked today",
      thu["is_today"] is True and thu["rating"] == "DON'T LOOK")
check("Holiday block never frozen to history",
      "2026-11-26" not in saved)

# Case 4 — Christmas week 2026: Friday Dec 25 is the closure.
XMAS_WEEK = [ev("2026-12-22", "CB Consumer Confidence")]
p = run_case(datetime(2026, 12, 20, 10, 0, tzinfo=pc.ET), XMAS_WEEK)
check("Christmas week renders five blocks", len(all_blocks(p)) == 5)
fri = day(p, "2026-12-25")
check("Christmas Day DON'T LOOK and named",
      fri["rating"] == "DON'T LOOK"
      and any("Christmas Day" in r for r in fri["reasons"]))

# Case 5 — a normal week is untouched: five trading blocks, no
# holiday wording anywhere.
p = run_case(datetime(2026, 11, 15, 10, 0, tzinfo=pc.ET),
             [ev("2026-11-17", "Retail Sales m/m")])
joined = " | ".join(r for b in all_blocks(p) for r in b["reasons"])
check("Normal week: five blocks, no holiday text",
      len(all_blocks(p)) == 5 and "closed for the holiday" not in joined)

# Case 6 — every FULL_CLOSE date has a name (no silent fallback).
unnamed = [d.isoformat() for d in pc.FULL_CLOSE
           if d not in pc.HOLIDAY_NAMES]
check("Every full closure is named", unnamed == [])

failed = [n for n, ok in results if not ok]
print(f"\n{len(results) - len(failed)}/{len(results)} passed")
if failed:
    print("FAILED:", "; ".join(failed))
    sys.exit(1)
