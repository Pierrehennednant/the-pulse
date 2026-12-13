"""Completed-session selection tests for the Day Probability Calendar.

Sunday Dec 13, 2026, ~6:35 PM ET: Monday Dec 14 fell from DEFENSIVE to
MID with no recorded fact changing. After the 18:00 Sunday futures
reopen Yahoo exposes a minutes-old daily bar dated Sunday; the 16:00 ET
clock test counted it as a finished session, so "prior session" became a
few minutes of Sunday evening instead of Friday's settled session (and
the travel prior_close with it). Fix: only real trading-day bars can be
completed sessions. Weekend- and full-closure-dated bars never are.

Run: python3 tests/test_calendar_completed_sessions.py
"""
import importlib.util
import os
import sys
import types
from datetime import date, datetime, timedelta, timezone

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

    cache_mod.cache = _Cache()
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
ET = pc.ET

results = []


def check(name, ok):
    results.append((name, bool(ok)))
    print(("PASS  " if ok else "FAIL  ") + name)


def bar(d, hi, lo, close, hour=0, tz=None):
    """A daily bar stamped at `hour` on date `d` (ET unless tz given)."""
    ts = datetime(d.year, d.month, d.day, hour, 0,
                  tzinfo=tz) if tz else ET.localize(
        datetime(d.year, d.month, d.day, hour, 0))
    return (ts, lo, hi, lo, close)


def at(y, m, d, hh, mm):
    return ET.localize(datetime(y, m, d, hh, mm))


THU = date(2026, 12, 10)
FRI = date(2026, 12, 11)
SUN = date(2026, 12, 13)
MON = date(2026, 12, 14)
TUE = date(2026, 12, 15)
WED = date(2026, 12, 16)

FRIDAY = bar(FRI, 26520.75, 25638.25, 26322.50)
THURSDAY = bar(THU, 26400.0, 25900.0, 26100.0)
SUN_STUB = bar(SUN, 26340.0, 26310.0, 26325.0)      # minutes-old stub
MON_STUB = bar(MON, 26340.0, 26310.0, 26325.0)      # Monday-dated stub
BASE = [THURSDAY, FRIDAY]


def last_date(bars, now):
    done = pc._completed_sessions(bars, now.date(), now)
    return done[-1][0] if done else None


# Sunday evening, Sunday-dated stub present: Friday stays the prior session.
for hh, mm in ((17, 59), (18, 0), (18, 34), (23, 59)):
    now = at(2026, 12, 13, hh, mm)
    check(f"Sun {hh:02d}:{mm:02d} + Sunday stub -> prior = Fri",
          last_date(BASE + [SUN_STUB], now) == FRI)
    check(f"Sun {hh:02d}:{mm:02d} + Monday-dated stub -> prior = Fri",
          last_date(BASE + [MON_STUB], now) == FRI)

# Yahoo bar stamped 00:00 UTC Monday = Sunday 19:00 ET: weekend-dated.
utc_stub = (datetime(2026, 12, 14, 0, 0, tzinfo=timezone.utc)
            .astimezone(ET), 26340.0, 26340.0, 26310.0, 26325.0)
check("UTC-shifted Monday bar (Sunday 19:00 ET) never completes",
      last_date(BASE + [utc_stub], at(2026, 12, 13, 19, 0)) == FRI)

# Monday: the stub stays out; today's own bar is not done until 16:00.
for hh, mm, expect in ((0, 0, FRI), (9, 30, FRI), (15, 59, FRI),
                       (16, 0, MON), (17, 0, MON), (19, 0, MON)):
    now = at(2026, 12, 14, hh, mm)
    mon_bar = bar(MON, 26600.0, 26200.0, 26500.0)
    check(f"Mon {hh:02d}:{mm:02d} -> prior = {expect.isoformat()}",
          last_date(BASE + [SUN_STUB, mon_bar], now) == expect)

# Weekday evenings: today's bar completes at 16:00 and stays complete
# through the 18:00 reopen; tomorrow-dated bars never count.
tue_bar = bar(TUE, 26700.0, 26300.0, 26650.0)
wed_stub = bar(WED, 26660.0, 26640.0, 26650.0)
for hh, mm in ((16, 0), (17, 30), (18, 0), (19, 0)):
    now = at(2026, 12, 15, hh, mm)
    check(f"Tue {hh:02d}:{mm:02d} -> Tue bar complete, Wed stub out",
          last_date(BASE + [tue_bar, wed_stub], now) == TUE)

# Fri evening before the Sunday reopen, with a stray Saturday-dated bar.
sat_bar = bar(date(2026, 12, 12), 26330.0, 26320.0, 26325.0)
check("Sat bar never completes (Fri 18:00 and Sat noon)",
      last_date(BASE + [sat_bar], at(2026, 12, 11, 18, 0)) == FRI
      and last_date(BASE + [sat_bar], at(2026, 12, 12, 12, 0)) == FRI)

# Full closures: a bar dated on a closure never becomes the prior session.
closure = next(d for d in sorted(pc.FULL_CLOSE)
               if d.weekday() < 5 and d > date(2026, 12, 11))
prior_day = pc._prior_trading_day(closure)
closure_bar = bar(closure, 26000.0, 25990.0, 25995.0)
prior_bar = bar(prior_day, 26400.0, 25900.0, 26100.0)
after_closure = pc._next_trading_day(closure)
check("Full-closure-dated bar skipped; prior session is the last "
      "trading day",
      last_date([prior_bar, closure_bar],
                ET.localize(datetime.combine(after_closure,
                                             datetime.min.time())
                            + timedelta(hours=10))) == prior_day)

# Half days are real sessions: a 2026-11-27 bar still completes.
check("2026-11-27 (half day) is not a full closure",
      date(2026, 11, 27) not in pc.FULL_CLOSE)
half = bar(date(2026, 11, 27), 25900.0, 25800.0, 25850.0)
check("Half-day bar completes the next Monday",
      last_date([half], at(2026, 11, 30, 9, 30)) == date(2026, 11, 27))

# Normal Tue-Fri mornings: unchanged, yesterday's bar is the prior session.
check("Wed 09:00 -> prior = Tue",
      last_date(BASE + [tue_bar], at(2026, 12, 16, 9, 0)) == TUE)

# Empty / no bars.
check("No bars -> empty", pc._completed_sessions([], MON, at(
    2026, 12, 14, 9, 0)) == [])

failed = [n for n, ok in results if not ok]
print(f"\n{len(results) - len(failed)}/{len(results)} passed")
sys.exit(1 if failed else 0)
