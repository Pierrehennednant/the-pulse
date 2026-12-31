"""
Day Probability Calendar — a ratings-only day planner (replaces the old
daily narrative panel).

WHAT IT IS
----------
Each trading day gets ONE rating, computed in advance from the week's recorded
facts — never from a morning-of feel:

    PROBABLE    a catalyst or follow-through day; the day is likely worth trading
    MID         baseline / conditional — no boost, no positive evidence of quiet
    DEFENSIVE   low — positive evidence the day runs quiet or two-sided
    DON'T LOOK  don't even open the charts

Every rating carries short reason strings naming the factors that produced it.

GUARDRAIL (the reason this page may live OUTSIDE the dashboard lockdown):
the output contains day ratings and reason strings ONLY. No bias, no confidence
percentages, no pillar directions, no scores — ever. The Pulse's state is read
internally at checkpoints (a 55% gate crossing is a checkpoint fact) but is
never rendered. Treat any directional field in the output as a bug.

MODEL — SUNDAY BASELINE + CHECKPOINT REVISIONS
----------------------------------------------
Ratings are computed at read time from the facts recorded so far, which is
what the settled design's checkpoints mean mechanically:

  * The week's shape (red-folder days, FOMC position, thin sessions) is known
    on Sunday — that is the baseline.
  * After each overnight, the travel fact lands and today's rating can flip
    (the locked overnight-travel rule forces DON'T LOOK, precedence #1).
  * After each session closes, its range percentile becomes a recorded fact
    for the next morning (range exhaustion: >=p95 downgrade, >=p97 strong).
  * After each red-folder print, the next day inherits "day after a release".
  * A Pulse 55% gate crossing at read time is a checkpoint fact for today.
  * Once a day ends, its rating is FROZEN: today's block is written to the
    history store on every compute, and a past day renders its frozen
    block verbatim — never a recomputation from today's facts (the rating
    that governed the day is the rating on record; Friday grading reads
    it). A past day with no frozen record is recomputed WITHOUT today's
    live facts (no range block, no today-only block).
  * WEEK ROLLOVER: on Sat/Sun the page shows the coming week, but the
    EC cache still holds the week just ended until the feed rolls.
    Until events dated inside the displayed week are present, every
    day renders PENDING — no rating is computed from another week's
    data, and an empty event set is missing data, never evidence of
    a quiet week. Event inheritance (day-after, week context) never
    crosses the Mon-Fri boundary; market facts (prior-session range)
    still do, by design.
  * FED CHAIR SPEECHES (Pierre's design, 2026-11-15): a scheduled
    Chair speech inside the session window (9:30 AM-4:00 PM ET) is
    an event overhang, -1 — the Chair is the one speaker whose
    speeches measurably move markets, and the morning trades into
    it. Below the FOMC decision's -2: no vote lands, and the proven
    reaction clusters around the speech itself, not the hours
    before. Speeches never count as red-folder days and are never
    scored for direction. PROVISIONAL — review rule, pre-committed:
    after 8 qualifying Chair-speech days, compare their Friday
    grades with non-speech days of the same tier; if speech days
    don't grade worse, this factor drops to a 0-point note; if they
    grade worse than DEFENSIVE implies, consider -2. Presidential
    speeches are not rated: in Pierre's design they count only when
    topic and time connect, and the advance-topic mechanism is not
    built yet; until it is, presidential speeches are not rated
    (Forex Factory titles carry no topic; the EC pipeline's
    presidential tier is classified from news coverage after the
    speech happens).

Precedence: (1) locked hard rules (overnight travel) beat everything;
(2) the calendar is the plan — ratings move only when a recorded fact lands;
(3) "no red-folder event that day" is the ABSENCE of a boost, never by itself
a downgrade — LOW requires positive evidence of quiet.

DATA SOURCES (all already used by this codebase)
------------------------------------------------
  * Red-folder events: the EC pipeline's cache — this week only. The
    calendar works week to week (Pierre, 2026-11-09: the next-week
    baseline was all-MID noise and was removed).
  * FOMC decision dates + US market calendar: static tables below (2026–2028).
  * Ranges / overnight travel / weekend gap: Yahoo bars via yfinance, the
    pattern used by pipelines/market_structure.py. The travel lock judges
    the FULL overnight session range against the locked 2% line
    (TRAVEL_LOCK_PCT — Pierre's settled measure, 2026-11-06). The adaptive
    p94 line is NOT used here: it judges the NET overnight move for the
    morning-read flag, a different rule (an earlier build applied it to
    travel by mistake — corrected 2026-11-10).
    The travel number verifies itself (Pierre, 2026-11-11): the same
    window is measured a second time from Yahoo's chart API — a separate
    Yahoo product whose bars disagreed with the yfinance pull by ~3 pts
    on the overnight low on 2026-11-11, enough to flip the lock — and
    the final travel is the AVERAGE of the feeds that answered. When
    the feeds split across the 2% line the day's reason says so; the
    average is still the final say. If only one feed answers, it
    decides alone (the pre-verification behaviour).
    The travel meter gauge (dashboard lock screen + calendar page)
    reads the live session the same way — tonight_travel_pct: before
    18:00 ET it is today's number; after 18:00 it is the new session's
    travel-so-far against today's completed close, both feeds,
    averaged. Travel only — the guardrail above applies to the gauge
    exactly as it does to the ratings.
    Both feeds are Yahoo, so one Yahoo outage can blind both
    (2026-12-30: NQ=F 5m came back empty on both from ~09:24 ET while
    daily bars and VIX kept working). Each feed falls back to MNQ=F
    when NQ=F returns nothing; once 09:30 passes, the day's measured
    travel is kept (TRAVEL_KEPT_FILE) so a later outage can't erase
    the lock; and when both feeds return nothing the day's reason and
    the meter say the feed is down instead of reading as a quiet night.
  * Pulse strength: processors.snapshot_generator latest snapshot — only the
    confidence number is compared against the 55% gate, internally.
  * Earnings markers: data/earnings_markers.json — top-weight Nasdaq-100
    earnings nights, marked like election markers (never scored, beat/miss
    never predicted). A marker night EXEMPTS the next morning from a
    DON'T LOOK built on quietness alone; the overnight checkpoint decides.
  * Futures roll: derived — the third Friday of Mar/Jun/Sep/Dec and its week.
    A reason note only; never a standalone downgrade (modest in ES/NQ).

Factors deliberately NOT built (evidence said no): day-before-release
compression, weekday direction, pre-FOMC drift, options-expiry positioning.
"""

import json
import math
import os
import re
import urllib.parse
import urllib.request
from datetime import date, datetime, time, timedelta

import pytz
import yfinance as yf

from utils.cache import Cache
from utils.file_lock import atomic_write_json
from utils.logger import pulse_logger

ET = pytz.timezone("America/New_York")

CACHE_FILE = "/data/probability_calendar_cache.json"
CACHE_TTL_S = 240  # same cadence as pipelines/market_structure.py

# Frozen record of past days' blocks (date ISO -> the day block exactly as
# it rendered while the day was live). A past day's rating never changes.
HISTORY_FILE = "/data/probability_calendar_history.json"

# Today's overnight travel once its window has closed (09:30 ET): the
# per-feed reads, keyed by date. The 18:00 -> 09:30 window can't change
# after 09:30, so a Yahoo outage later in the day must not erase the
# measured number and lift the lock (2026-12-30: NQ=F 5m bars went empty
# at ~09:24 ET and stayed empty; every later compute rewrote today's
# block with no travel fact).
TRAVEL_KEPT_FILE = "/data/probability_calendar_travel.json"

# The travel feeds' symbols, in order. MNQ=F (Micro E-mini Nasdaq-100)
# tracks the same index at the same quoted price, so its % range is the
# same ruler; it is read only when NQ=F returns no bars at all.
TRAVEL_SYMBOLS = ("NQ=F", "MNQ=F")

EARNINGS_PATH = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "data", "earnings_markers.json",
)

# ── FOMC decision days (scheduled meetings ending in a rate decision) ──────
# Verify against federalreserve.gov/monetarypolicy/fomccalendars.htm before
# extending past Jan 2028. 2027 follows the Fed's REVISED schedule (press
# release of 2026-11-12): the Oct 26-27 meeting is strategy-only with no policy
# decision (so it is not a decision day), and the Dec 7-8 meeting moved to
# Nov 16-17. Only the Jan 25-26, 2028 meeting is published for 2028 so far;
# add the rest of 2028 when the Fed announces it.
FOMC_DECISION_DATES = {
    # 2026
    date(2026, 1, 28), date(2026, 3, 18), date(2026, 4, 29), date(2026, 6, 17),
    date(2026, 7, 29), date(2026, 9, 16), date(2026, 10, 28), date(2026, 12, 9),
    # 2027
    date(2027, 1, 27), date(2027, 3, 17), date(2027, 4, 28), date(2027, 6, 9),
    date(2027, 7, 28), date(2027, 9, 15), date(2027, 11, 17),
    # 2028 (January only, tentative until confirmed at the prior meeting)
    date(2028, 1, 26),
}

# ── US market calendar, 2026–2028 ───────────────────────────────────────────
# Source: NYSE Group holiday and early-closings calendar (2026, 2027, 2028).
# Jan 1, 2028 falls on a Saturday: NYSE observes no New Year's holiday that
# year (Dec 31, 2027 is a normal session), so there is no 2028 entry for it.
# Full closures: no session at all (the day simply isn't rated).
FULL_CLOSE = {
    date(2026, 1, 1), date(2026, 1, 19), date(2026, 2, 16), date(2026, 4, 3),
    date(2026, 5, 25), date(2026, 6, 19), date(2026, 7, 3), date(2026, 9, 7),
    date(2026, 11, 26), date(2026, 12, 25),
    date(2027, 1, 1), date(2027, 1, 18), date(2027, 2, 15), date(2027, 3, 26),
    date(2027, 5, 31), date(2027, 6, 18), date(2027, 7, 5), date(2027, 9, 6),
    date(2027, 11, 25), date(2027, 12, 24),
    date(2028, 1, 17), date(2028, 2, 21), date(2028, 4, 14), date(2028, 5, 29),
    date(2028, 6, 19), date(2028, 7, 4), date(2028, 9, 4), date(2028, 11, 23),
    date(2028, 12, 25),
}
# Names for the full closures above — a closure day still appears in
# the strip (DON'T LOOK, holiday named), so a holiday never slips
# past unnoticed when Pierre reads the week.
HOLIDAY_NAMES = {
    date(2026, 1, 1): "New Year's Day",
    date(2026, 1, 19): "Martin Luther King Jr. Day",
    date(2026, 2, 16): "Presidents Day",
    date(2026, 4, 3): "Good Friday",
    date(2026, 5, 25): "Memorial Day",
    date(2026, 6, 19): "Juneteenth",
    date(2026, 7, 3): "Independence Day (observed)",
    date(2026, 9, 7): "Labor Day",
    date(2026, 11, 26): "Thanksgiving Day",
    date(2026, 12, 25): "Christmas Day",
    date(2027, 1, 1): "New Year's Day",
    date(2027, 1, 18): "Martin Luther King Jr. Day",
    date(2027, 2, 15): "Presidents Day",
    date(2027, 3, 26): "Good Friday",
    date(2027, 5, 31): "Memorial Day",
    date(2027, 6, 18): "Juneteenth (observed)",
    date(2027, 7, 5): "Independence Day (observed)",
    date(2027, 9, 6): "Labor Day",
    date(2027, 11, 25): "Thanksgiving Day",
    date(2027, 12, 24): "Christmas Day (observed)",
    date(2028, 1, 17): "Martin Luther King Jr. Day",
    date(2028, 2, 21): "Presidents Day",
    date(2028, 4, 14): "Good Friday",
    date(2028, 5, 29): "Memorial Day",
    date(2028, 6, 19): "Juneteenth",
    date(2028, 7, 4): "Independence Day",
    date(2028, 9, 4): "Labor Day",
    date(2028, 11, 23): "Thanksgiving Day",
    date(2028, 12, 25): "Christmas Day",
}
# Bond market closed while equities/futures trade: structurally thin sessions.
BOND_CLOSED_THIN = {
    date(2026, 10, 12): "Columbus Day",
    date(2026, 11, 11): "Veterans Day",
    date(2027, 10, 11): "Columbus Day",
    date(2027, 11, 11): "Veterans Day",
    # 2028: Columbus Day only. Veterans Day (Nov 11) falls on a Saturday, and
    # the bond-market treatment of a Saturday holiday is not verified, so it
    # is left out rather than guessed. Check SIFMA's 2028 recommendation.
    date(2028, 10, 9): "Columbus Day",
}
# Shortened equity sessions (early close) — futures follow in the evening.
HALF_DAYS = {
    date(2026, 11, 27), date(2026, 12, 24), date(2027, 11, 26),
    date(2028, 7, 3), date(2028, 11, 24),
}

# FOMC-day machinery on the Forex Factory feed (mirrors the EC pipeline's
# INDEPENDENT_RED_FOLDER_EVENTS / exclusions semantics).
FOMC_TITLES = {
    "Federal Funds Rate", "FOMC Press Conference",
    "FOMC Economic Projections", "FOMC Statement",
}
EC_EXCLUSIONS = {"FOMC Meeting Minutes", "FOMC Statement"}

TIER_PROBABLE = "PROBABLE"
TIER_MID = "MID"
TIER_DEFENSIVE = "DEFENSIVE"
TIER_DONT_LOOK = "DON'T LOOK"
TIER_PENDING = "PENDING"

# ── One-time seed for the week the freeze ships (week of 2026-11-09) ────
# Monday and Tuesday were already past when the freeze landed, so their
# governing ratings are written once from the verified live record:
# Monday was a travel lock (overnight travel 2.7% vs the locked 2% line,
# on top of exhaustion from Friday Nov 6's outsized range); Tuesday was
# the CPI release day, PROBABLE, with 1.9% overnight travel — no lock.
# String forms match exactly what the live code rendered those mornings.
SEED_WEEK_MONDAY = date(2026, 11, 9)
SEED_HISTORY = {
    "2026-11-09": {
        "date": "2026-11-09",
        "weekday": "Monday",
        "rating": TIER_DONT_LOOK,
        "reasons": [
            "LOCKED RULE — overnight travel 2.7% crossed the locked 2% "
            "travel line (full overnight range, round trips included). "
            "Extended overnight travel makes this a no-trade morning, "
            "whatever else the week holds",
            "Range exhaustion — Friday Nov 6 printed a range at the 97th "
            "percentile or higher; days after huge ranges run wide but "
            "inefficient and reverse about two times in three",
        ],
        "is_today": False,
    },
    "2026-11-10": {
        "date": "2026-11-10",
        "weekday": "Tuesday",
        "rating": TIER_PROBABLE,
        "reasons": [
            "Red-folder release day — CPI m/m, Core CPI m/m at 8:30 AM "
            "ET; the day's range is built around the print",
            "Overnight travel 1.9% — under the locked 2% travel line, so "
            "no travel lock. The path: a one-way slide to -1.5%; net -1.2%.",
        ],
        "is_today": False,
    },
}


def _is_trading_day(d):
    return d.weekday() < 5 and d not in FULL_CLOSE


def _next_trading_day(d):
    d = d + timedelta(days=1)
    while not _is_trading_day(d):
        d += timedelta(days=1)
    return d


def _prior_trading_day(d):
    d = d - timedelta(days=1)
    while not _is_trading_day(d):
        d -= timedelta(days=1)
    return d


def _completed_sessions(daily_bars, today, now):
    """Daily bars that are genuinely finished trading-day sessions.

    A bar counts only if its date is a real trading day (never a weekend
    or full-closure date) AND the session is over: an earlier date, or
    today's date once the 16:00 ET close has passed. Without the
    trading-day test, the daily bar Yahoo opens for the Sunday-evening
    reopen (dated Sunday, minutes old) passed the 16:00 clock test and
    became the "prior session" — Monday's exhaustion read and the travel
    prior_close were then taken from a few minutes of Sunday evening
    instead of Friday's settled session (Dec 13, 2026, 6:35 PM ET)."""
    done = []
    for ts, o, h, l, c in daily_bars:
        d = ts.date()
        if not _is_trading_day(d):
            continue
        if d < today or (d == today and now.time() >= time(16, 0)):
            done.append((d, o, h, l, c))
    return done


def _release_landed(day, today):
    """Whether a red-folder release day's print has landed, judged the
    same way the checkpoints judge it: a past date has landed; a future
    date has not; on the day itself the print lands at 8:30 AM ET, the
    print time the release-day reason already assumes. Reason strings
    key off this state so the words age with the rating — a checkpoint
    can move a day's tier, and the explanation must not keep describing
    a landed print as if it were still pending (Pierre, 2026-11-17)."""
    if day < today:
        return True
    if day > today:
        return False
    return datetime.now(ET).time() >= time(8, 30)


def _speech_landed(sp, day, today):
    """Whether a Fed Chair speech has started, judged the same way
    _release_landed judges a print: a past date has landed; a future
    date has not; on the day itself the speech lands at its scheduled
    start. An unknown start keeps the prospective wording — the safe
    fallback, since the Chair counts either way (Pierre, 2026-11-17:
    the speech line had the same checkpoint lag as the release lines —
    Monday's card still said the speech 'hangs over the session' hours
    after Warsh had spoken)."""
    if day < today:
        return True
    if day > today:
        return False
    start = sp.get("start")
    if start is None:
        return False
    return datetime.now(ET).time() >= start


def _fomc_landed(day, today):
    """Whether the FOMC announcement has landed: it lands at 2:00 PM
    ET on the decision day; judged like _release_landed."""
    if day < today:
        return True
    if day > today:
        return False
    return datetime.now(ET).time() >= time(14, 0)


def _reasons_paragraph(reasons):
    """Join a day's reason lines into one flowing paragraph (Pierre,
    2026-11-17: the stacked lines read like bullet points; he wants a
    paragraph). Same words, same order — each line becomes a sentence,
    with a full stop added only where the line does not already end
    with terminal punctuation. Derived at render time from the reasons
    list, never stored, so a frozen day's record is untouched."""
    parts = []
    for r in reasons or []:
        s = " ".join(str(r).split()).strip()
        if not s:
            continue
        if s[-1] not in ".!?":
            s += "."
        parts.append(s)
    return " ".join(parts)


def _third_friday(year, month):
    d = date(year, month, 1)
    first_friday_offset = (4 - d.weekday()) % 7  # weekday(): Mon=0 … Fri=4
    return d + timedelta(days=first_friday_offset + 14)


def _roll_week_monday(d):
    """Monday of the week containing a quarterly expiry Friday, else None."""
    for month in (3, 6, 9, 12):
        expiry = _third_friday(d.year, month)
        monday = expiry - timedelta(days=expiry.weekday())
        if monday <= d <= expiry + timedelta(days=2):
            return monday
    return None


def _pct_rank(distribution, value):
    if not distribution:
        return None
    return 100.0 * sum(1 for x in distribution if x <= value) / len(distribution)


def _percentile(sorted_vals, q):
    if not sorted_vals:
        return None
    k = (len(sorted_vals) - 1) * (q / 100.0)
    lo = int(k)
    hi = min(lo + 1, len(sorted_vals) - 1)
    return sorted_vals[lo] + (sorted_vals[hi] - sorted_vals[lo]) * (k - lo)


# ── Locked overnight-travel line (Pierre, settled 2026-11-06) ──
# The travel lock fires when the FULL overnight session range (18:00 → 09:30
# ET, round trips included) reaches 2% of the prior close. Pierre settled
# this measure himself on 2026-11-06 ("over 2% is the better measure"),
# judging the full range against the dip-excluded floor figure (~1.85% that
# night). NOT the adaptive p94 line — that one judges the NET overnight move
# for the morning-read flag, a separate rule.
TRAVEL_LOCK_PCT = 2.0

# A session extreme is only trusted when another bar traded near it.
# A single bar's high/low sitting this far beyond every other bar is a
# bad print, not a price the market traded at. 0.25% of the prior close
# (~68 pts at 27,000): the 2026-12-07 bad low sat 170 pts below the
# next-lowest bar; a genuine overnight low sits within a few points of
# the second-lowest (3.5 pts that same night).
BAD_TICK_GAP_PCT = 0.25

# Chair surname(s) for the misclassification tripwire in
# _load_speeches(): any cache event naming the Chair that the EC
# pipeline did NOT classify as a Fed Chair event surfaces as a
# 0-point note + WARNING, so a silent no-fire can't hide. Detection
# only — it never scores. Update when the Chair changes, the same
# way FOMC dates are maintained.
CHAIR_SURNAMES = ("Warsh",)


def _travel_story(facts):
    """One-line overnight path story: the extremes vs the prior close, which
    extreme came first (round trip vs one-way), and the net move. Detail by
    Pierre's request (2026-11-10): the travel number alone doesn't say
    whether the overnight was violent or a drift."""
    hi = facts.get("travel_high_pct")
    lo = facts.get("travel_low_pct")
    net = facts.get("travel_net_pct")
    if hi is None or lo is None or net is None:
        return ""
    if lo <= -0.75 and hi >= 0.75:
        if facts.get("travel_low_first"):
            path = (f"dipped to {lo:+.1f}% then ripped back to {hi:+.1f}% "
                    f"— a round trip")
        else:
            path = (f"ran to {hi:+.1f}% then sold back to {lo:+.1f}% "
                    f"— a round trip")
    elif abs(lo) >= abs(hi):
        path = f"a one-way slide to {lo:+.1f}%"
    else:
        path = f"a one-way run to {hi:+.1f}%"
    return f"The path: {path}; net {net:+.1f}%."


def _travel_from_bars(window, prior_close):
    """Overnight travel components from window bars (18:00 → 09:30 ET)
    measured against the prior close. None when the window is too thin
    to judge. Shared by both travel feeds so each feed is measured with
    the same ruler. A session extreme no other bar came near is a bad
    tick, not a traded price, and is dropped from the range — one bad
    print can't flip the lock (2026-12-07: a bad low of 26,410 in the
    09:00 bar read 2.63% and flipped the lock; the true low was
    26,581, travel 2.00%). A genuine level is traded at by more than
    one bar, so it is never dropped."""
    if len(window) < 10 or not prior_close:
        return None
    gap = prior_close * BAD_TICK_GAP_PCT / 100.0
    highs = sorted((b[2] for b in window), reverse=True)
    lows = sorted(b[3] for b in window)
    hi = highs[0]
    if len(highs) > 1 and highs[0] - highs[1] > gap:
        hi = highs[1]
    lo = lows[0]
    if len(lows) > 1 and lows[1] - lows[0] > gap:
        lo = lows[1]
    hi_bar = next(b for b in window if b[2] == hi)
    lo_bar = next(b for b in window if b[3] == lo)
    return {
        "travel_pct": (hi - lo) / prior_close * 100,
        "travel_high_pct": (hi / prior_close - 1) * 100,
        "travel_low_pct": (lo / prior_close - 1) * 100,
        "travel_net_pct": (window[-1][4] / prior_close - 1) * 100,
        "travel_low_first": lo_bar[0] < hi_bar[0],
        "first_open": window[0][1],
    }


def _travel_check_note(facts):
    """When the travel feeds split across the lock line, say so — the
    average is the final say, but a split is a recorded fact, not a
    detail to smooth over. Empty string otherwise."""
    if not facts.get("travel_contested"):
        return ""
    reads = facts.get("travel_sources") or []
    if len(reads) < 2:
        return ""
    return (f" The two feeds split across the line on that read — "
            f"{max(reads):.2f}% against {min(reads):.2f}% — and the "
            f"average is the final say.")


def _combine_travel(comps):
    """Combine the per-feed travel reads that answered: the final number
    is their average, and `contested` records a split across the lock
    line. Returns (travel_pct, reads, contested) — (None, None, False)
    when no feed answered."""
    if not comps:
        return None, None, False
    reads = [c["travel_pct"] for c in comps]
    contested = (any(r >= TRAVEL_LOCK_PCT for r in reads)
                 and any(r < TRAVEL_LOCK_PCT for r in reads))
    return sum(reads) / len(reads), reads, contested


# ── Summer mode (Pierre's LOCKED next-summer plan, 2026-11-09) ──
SUMMER_MONTHS = (6, 7, 8)

SUMMER_RULES_LINES = [
    "Red-folder windows only. The window opens on the print day and carries "
    "through the rest of that week. Before the week's first print, you're out.",
    "Neutral Pulse — ignore the day. A green light is permission to trade, "
    "not a bigger target.",
    "Print day with a Pulse edge — full target. Carry days — 2R cap, even on "
    "a green light.",
    "Friday print — Friday only. Nothing carries into next week.",
    "FOMC — no FOMC morning. The window opens the next day.",
    "Size — half size as normal.",
]

SUMMER_RULES_WHY = ("Why these rules exist: summer chop nearly broke me in 2026. "
                    "Thin summer sessions move without reliable follow-through — "
                    "the frustration was the danger, not the losses. These rules "
                    "were decided in November, in the cold. Summer Pierre doesn't "
                    "get to renegotiate them.")


def _summer_banner(week_dates):
    """The locked summer rules, shown at the top of the calendar in summer."""
    if any(d.month in SUMMER_MONTHS for d in week_dates):
        return {"lines": SUMMER_RULES_LINES, "why": SUMMER_RULES_WHY}
    return None


def _speech_start(time_est):
    """Parse the EC pipeline's time_est ('Mon Nov 16, 12:00 PM EST')
    into (label, time-of-day). ('', None) when unparseable — callers
    treat an unknown start as counting (the Chair counts)."""
    m = re.search(r"(\d{1,2}):(\d{2})\s*(AM|PM)", time_est or "")
    if not m:
        return "", None
    hour = int(m.group(1)) % 12
    if m.group(3) == "PM":
        hour += 12
    return f"{int(m.group(1))}:{m.group(2)} {m.group(3)}", time(hour, int(m.group(2)))


class ProbabilityCalendar:
    def __init__(self):
        self.cache = Cache()
        self._mem = None
        self._mem_ts = None

    # ── public API ──────────────────────────────────────────────────────────
    def fetch(self, force=False):
        now = datetime.now(ET)
        if (not force and self._mem and self._mem_ts
                and (now - self._mem_ts).total_seconds() < CACHE_TTL_S):
            return self._mem
        data = self._compute()
        self._mem = data
        self._mem_ts = now
        try:
            atomic_write_json(CACHE_FILE, {"timestamp": now.isoformat(), "data": data})
        except Exception as e:
            pulse_logger.log(f"Probability calendar cache write failed: {e}", level="WARNING")
        return data

    # ── inputs ──────────────────────────────────────────────────────────────
    def _load_events(self):
        """events: date -> [{'title', 'time'}] red-folder events, this week.

        From the EC pipeline's cache. Data prints only: speeches are not
        release days (FOMC-day titles are handled separately)."""
        events = {}

        def add(dstr, title, time_str):
            if not dstr or not title:
                return
            events.setdefault(dstr, []).append({"title": title, "time": time_str})

        # This week — EC pipeline cache (events already classified there).
        try:
            payload = self.cache.load("economic_calendar") or {}
            ec_data = payload.get("data") or payload
            for ev in ec_data.get("events") or []:
                if ev.get("impact") != "High":
                    continue
                title = ev.get("title") or ""
                if title in FOMC_TITLES:
                    add(ev.get("event_date"), title, None)
                elif title in EC_EXCLUSIONS or ev.get("is_speech"):
                    continue
                else:
                    add(ev.get("event_date"), title, None)
        except Exception as e:
            pulse_logger.log(f"Calendar: EC cache read failed: {e}", level="WARNING")

        return events

    def _load_speeches(self):
        """(speeches, suspects): speeches is date ->
        [{'title', 'time_label'}] qualifying Fed Chair events, from
        the same EC cache the events load from.

        Qualifying = the EC pipeline classified the speaker as the
        Fed Chair (speaker_type — set for speeches and testimony
        alike, so testimony qualifies on the same footing), the title
        is not an FOMC-day title, and the scheduled start falls
        inside the session window, 9:30 AM-4:00 PM ET: a pre-open
        speech is priced in futures before the open (the morning is
        digestion, not overhang), and a speech at or after the close
        is graded by the overnight tape, not by an overhang on a
        finished session. An unlisted or unparseable time still
        counts: the Chair counts.

        Also returns suspects: date -> [titles] naming the Chair
        (CHAIR_SURNAMES) that the EC did NOT classify as Fed Chair
        events — the tripwire against a silent no-fire (a renamed
        title, a classifier miss). Suspects never score; they
        surface as a 0-point note + WARNING.

        Presidential speeches are deliberately NOT loaded (see the
        module docstring): the advance-topic mechanism is not built
        yet, and until it is, an unfiltered factor would rate the
        ceremonial appearances Pierre excluded. Other officials are
        excluded on the evidence — only the Chair's speeches
        measurably move markets."""
        speeches = {}
        suspects = {}
        try:
            payload = self.cache.load("economic_calendar") or {}
            ec_data = payload.get("data") or payload
            for ev in ec_data.get("events") or []:
                title = ev.get("title") or ""
                dstr = ev.get("event_date") or ""
                if not dstr:
                    continue
                if ev.get("speaker_type") != "Fed Chair":
                    if any(s in title for s in CHAIR_SURNAMES):
                        suspects.setdefault(dstr, []).append(title)
                        pulse_logger.log(
                            f"Calendar: possible Fed Chair event not "
                            f"classified as one: {title}", level="WARNING")
                    continue
                if title in FOMC_TITLES:
                    continue
                label, start = _speech_start(ev.get("time_est") or "")
                if start is not None and not (time(9, 30) <= start < time(16, 0)):
                    continue
                speeches.setdefault(dstr, []).append(
                    {"title": title, "time_label": label, "start": start})
        except Exception as e:
            pulse_logger.log(f"Calendar: speech load failed: {e}",
                             level="WARNING")
        return speeches, suspects

    def _ec_week_covered(self, monday):
        """True when the EC cache actually holds events dated inside the
        displayed Mon-Fri week — i.e. the feed has rolled to this week.
        While the cache still holds last week's events (the weekend
        before the new week's calendar lands), this week's shape is not
        known yet, and no rating may be computed from that data: an
        empty event set for the week is missing data, not evidence of
        a quiet week."""
        try:
            payload = self.cache.load("economic_calendar") or {}
            ec_data = payload.get("data") or payload
            friday = monday + timedelta(days=4)
            for ev in ec_data.get("events") or []:
                dstr = ev.get("event_date") or ""
                if monday.isoformat() <= dstr <= friday.isoformat():
                    return True
        except Exception as e:
            pulse_logger.log(f"Calendar: EC coverage check failed: {e}",
                             level="WARNING")
        return False

    def _holiday_block(self, d, today):
        """A full market closure (holiday). The day still appears in
        the strip as DON'T LOOK with the holiday named — no session
        exists to trade, and the named block doubles as the heads-up
        that a holiday sits in the week."""
        name = HOLIDAY_NAMES.get(d, "a market holiday")
        reasons = [f"It's {name} — the market is closed for the "
                   "holiday, so there's no session and nothing to "
                   "trade"]
        return {
            "date": d.isoformat(),
            "weekday": d.strftime("%A"),
            "rating": TIER_DONT_LOOK,
            "reasons": reasons,
            "is_today": d == today,
        }

    def _pending_block(self, d, today, markers):
        """A day in a week whose red-folder calendar hasn't landed yet.
        No rating is computed. Earnings markers are date-explicit facts
        from a separate store, so they still show."""
        reasons = ["The new week's red-folder calendar hasn't landed "
                   "yet, so this week isn't rated — the ratings post "
                   "when it does"]
        prev_td = _prior_trading_day(d)
        for m in markers:
            try:
                mdate = date.fromisoformat(m.get("date", ""))
            except ValueError:
                continue
            session = m.get("session", "after_close")
            applies = (mdate == d and session == "before_open") or (
                mdate == prev_td and session == "after_close")
            if applies:
                when = "before the open" if session == "before_open" else "last night"
                reasons.append(f"{m.get('symbol', '')} ({m.get('name', '')}) "
                               f"reported {when}, and it's a top-weight "
                               "Nasdaq-100 name, so the night is marked the "
                               "way an election is marked — the marker "
                               "never scores, and the beat or miss is never "
                               "predicted")
        return {
            "date": d.isoformat(),
            "weekday": d.strftime("%A"),
            "rating": TIER_PENDING,
            "reasons": reasons,
            "is_today": d == today,
        }

    def _load_earnings_markers(self):
        try:
            with open(EARNINGS_PATH) as f:
                data = json.load(f)
            return data.get("markers") or []
        except Exception:
            return []

    def _load_history(self):
        """Frozen blocks for past days: date ISO -> the day block exactly
        as it rendered while the day was live."""
        try:
            with open(HISTORY_FILE) as f:
                data = json.load(f)
            return data if isinstance(data, dict) else {}
        except Exception:
            return {}

    def _save_history(self, history):
        try:
            atomic_write_json(HISTORY_FILE, history)
        except Exception as e:
            pulse_logger.log(f"Probability calendar history write failed: {e}",
                             level="WARNING")

    def _seed_history(self, history, monday):
        """One-time seed (see SEED_HISTORY): if this is the week of
        2026-11-09, write the governing ratings for its already-past
        Monday/Tuesday when they are missing. Returns True when anything
        was added."""
        if monday != SEED_WEEK_MONDAY:
            return False
        added = False
        for iso, block in SEED_HISTORY.items():
            if iso not in history:
                history[iso] = block
                added = True
        return added

    def _pulse_confidence(self):
        """Latest snapshot confidence — used ONLY against the 55% gate,
        internally. Never rendered (see module guardrail).

        Only a Bullish or Bearish call can cross the gate. A Neutral read's
        confidence measures agreement on Neutral, not the strength of a
        call, so it counts as 0 (under the gate)."""
        try:
            from processors.snapshot_generator import snapshot_generator
            latest = snapshot_generator.get_latest()
            if latest:
                bias = latest.get("bias") or {}
                conf = bias.get("confidence")
                if conf is None:
                    return None
                if bias.get("bias") not in ("Bullish", "Bearish"):
                    return 0
                return conf
        except Exception:
            pass
        return None

    def _fetch_bars(self, symbol, period, interval):
        """[(timestamp_et, open, high, low, close)] — market_structure pattern."""
        try:
            df = yf.Ticker(symbol).history(period=period, interval=interval)
            if df is None or df.empty:
                return []
            idx = df.index
            if idx.tz is None:
                idx = idx.tz_localize("America/New_York")
            else:
                idx = idx.tz_convert("America/New_York")
            bars = []
            for ts, o, h, l, c in zip(
                idx, df["Open"].values, df["High"].values,
                df["Low"].values, df["Close"].values,
            ):
                vals = (float(o), float(h), float(l), float(c))
                if any(v != v for v in vals):  # NaN guard
                    continue
                bars.append((ts, *vals))
            return bars
        except Exception as e:
            pulse_logger.log(f"Calendar: bars fetch failed {symbol} {interval}: {e}",
                             level="WARNING")
            return []

    def _fetch_bars_chart(self, symbol, range_, interval):
        """[(timestamp_et, open, high, low, close)] from Yahoo's chart API —
        the second travel feed. Same return shape as _fetch_bars; [] on
        any failure (the caller then degrades to the single feed)."""
        try:
            qs = urllib.parse.urlencode({
                "range": range_, "interval": interval,
                "includePrePost": "true",
            })
            url = ("https://query1.finance.yahoo.com/v8/finance/chart/"
                   + urllib.parse.quote(symbol) + "?" + qs)
            req = urllib.request.Request(
                url, headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=20) as resp:
                payload = json.loads(resp.read().decode("utf-8"))
            result = payload["chart"]["result"][0]
            stamps = result.get("timestamp") or []
            quote = (result.get("indicators", {}).get("quote") or [{}])[0]
            opens = quote.get("open") or []
            highs = quote.get("high") or []
            lows = quote.get("low") or []
            closes = quote.get("close") or []
            n = min(len(stamps), len(opens), len(highs), len(lows),
                    len(closes))
            bars = []
            for i in range(n):
                vals = (opens[i], highs[i], lows[i], closes[i])
                if any(v is None for v in vals):
                    continue
                vals = tuple(float(v) for v in vals)
                if any(v != v for v in vals):  # NaN guard
                    continue
                bars.append((datetime.fromtimestamp(stamps[i], ET), *vals))
            return bars
        except Exception as e:
            pulse_logger.log(f"Calendar: chart bars fetch failed {symbol} "
                             f"{interval}: {e}", level="WARNING")
            return []

    def _fetch_bars_cnbc(self, start, end):
        """[(timestamp_et, open, high, low, close)] 1-minute NQ futures
        bars from CNBC's chart data (@ND.1, front month) — the non-Yahoo
        travel fallback. Both Yahoo feeds share one provider, so one
        Yahoo outage blinds both (2026-12-30: NQ=F and MNQ=F 5m bars
        empty all day). CNBC is keyless and independent; verified
        2026-12-30 returning tonight's 1-minute bars. [] on failure."""
        try:
            fmt = "%Y%m%d%H%M%S"
            url = ("https://ts-api.cnbc.com/harmony/app/bars/@ND.1/1M/"
                   + start.strftime(fmt) + "/" + end.strftime(fmt)
                   + "/adjusted/EST5EDT.json")
            req = urllib.request.Request(
                url, headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=20) as resp:
                payload = json.loads(resp.read().decode("utf-8"))
            bars = []
            for b in (payload.get("barData") or {}).get("priceBars") or []:
                vals = tuple(float(b[k]) for k in
                             ("open", "high", "low", "close"))
                if any(v != v for v in vals):  # NaN guard
                    continue
                ts = ET.localize(datetime.strptime(
                    str(b["tradeTime"]), fmt))
                bars.append((ts, *vals))
            if bars:
                pulse_logger.log(
                    f"Calendar: CNBC travel fallback returned "
                    f"{len(bars)} 1m bars", level="WARNING")
            return bars
        except Exception as e:
            pulse_logger.log(f"Calendar: CNBC bars fetch failed: {e}",
                             level="WARNING")
            return []

    def _travel_bars(self, fetch, label):
        """5-minute bars for the travel window from one feed: NQ=F, or
        MNQ=F when NQ=F returns nothing. Logs when a symbol comes back
        empty so an outage is visible in the logs (the chart feed used
        to fail silently: Yahoo answers 200 with no timestamps)."""
        for sym in TRAVEL_SYMBOLS:
            bars = fetch(sym, "5d", "5m")
            if bars:
                if sym != TRAVEL_SYMBOLS[0]:
                    pulse_logger.log(f"Calendar: {label} travel feed using "
                                     f"{sym} ({TRAVEL_SYMBOLS[0]} returned "
                                     f"no 5m bars)", level="WARNING")
                return bars
            pulse_logger.log(f"Calendar: {label} travel feed returned 0 "
                             f"5m bars for {sym}", level="WARNING")
        return []

    def _load_kept_travel(self, today):
        try:
            with open(TRAVEL_KEPT_FILE) as f:
                data = json.load(f)
            if data.get("date") == today.isoformat():
                comps = data.get("comps") or []
                return [c for c in comps if isinstance(c, dict)]
        except Exception:
            pass
        return []

    def _save_kept_travel(self, today, comps):
        try:
            if self._load_kept_travel(today) == comps:
                return
            atomic_write_json(TRAVEL_KEPT_FILE,
                              {"date": today.isoformat(), "comps": comps})
        except Exception as e:
            pulse_logger.log(f"Calendar: kept-travel write failed: {e}",
                             level="WARNING")

    def _market_facts(self, today, now):
        """Recorded market facts: prior-session range percentiles, today's
        overnight travel (range + path detail), Monday's weekend gap."""
        facts = {"prev_rank": None, "prev2_rank": None,
                 "prev_close_pos": None, "median10_rank": None,
                 "travel_pct": None, "travel_high_pct": None,
                 "travel_low_pct": None, "travel_net_pct": None,
                 "travel_low_first": None, "weekend_gap_pct": None,
                 "travel_sources": None, "travel_contested": False,
                 "tonight_travel_pct": None, "travel_feed_down": False}

        # NQ daily bars → completed sessions and range percentiles.
        nq_daily = self._fetch_bars("NQ=F", "2y", "1d")
        completed = _completed_sessions(nq_daily, today, now)
        if completed:
            ranges = [h - l for _, _, h, l, _c in completed]
            facts["prev_rank"] = _pct_rank(ranges, ranges[-1])
            if len(ranges) >= 2:
                facts["prev2_rank"] = _pct_rank(ranges, ranges[-2])
            last10 = ranges[-10:]
            ranks10 = [_pct_rank(ranges, r) for r in last10]
            ranks10 = [r for r in ranks10 if r is not None]
            if ranks10:
                facts["median10_rank"] = sorted(ranks10)[len(ranks10) // 2]
            _d, _o, ph, pl, pc = completed[-1]
            if ph > pl:
                facts["prev_close_pos"] = (pc - pl) / (ph - pl)

        # Overnight travel into today + weekend gap (NQ 5-minute bars).
        # The travel number verifies itself against a second feed (Yahoo's
        # chart API) before it can lock a day — see the DATA SOURCES note.
        if completed:
            prior_close = completed[-1][4]
            win_start = ET.localize(datetime.combine(
                today - timedelta(days=1), time(18, 0)))
            win_end = min(now, ET.localize(datetime.combine(today, time(9, 30))))

            def _window(bars):
                return [b for b in bars if win_start <= b[0] <= win_end]

            # One fetch per feed per compute; both windows (this morning's
            # and tonight's) are cut from the same bars.
            bars_a = self._travel_bars(self._fetch_bars, "yfinance")
            bars_b = self._travel_bars(self._fetch_bars_chart, "chart")
            # Both Yahoo feeds dark: CNBC 1-minute bars, same ruler.
            bars_c = (self._fetch_bars_cnbc(win_start, now)
                      if not bars_a and not bars_b else [])
            facts["travel_feed_down"] = not bars_a and not bars_b and not bars_c
            comp_a = _travel_from_bars(_window(bars_a), prior_close)
            comp_b = _travel_from_bars(_window(bars_b), prior_close)
            comp_c = _travel_from_bars(_window(bars_c), prior_close)
            comps = [c for c in (comp_a, comp_b, comp_c) if c]
            # After 09:30 the window is closed: keep what was measured,
            # and if both feeds go dark later, the kept read still decides.
            if now >= ET.localize(datetime.combine(today, time(9, 30))):
                if comps:
                    self._save_kept_travel(today, comps)
                else:
                    comps = self._load_kept_travel(today)
                    if comps:
                        pulse_logger.log("Calendar: travel feeds empty — "
                                         "using today's kept 09:30 read",
                                         level="WARNING")
            if comps:
                avg, reads, contested = _combine_travel(comps)
                facts["travel_pct"] = avg
                facts["travel_sources"] = reads
                facts["travel_contested"] = contested
                primary = comps[0]
                facts["travel_high_pct"] = primary["travel_high_pct"]
                facts["travel_low_pct"] = primary["travel_low_pct"]
                facts["travel_net_pct"] = primary["travel_net_pct"]
                facts["travel_low_first"] = primary["travel_low_first"]
                if today.weekday() == 0:
                    facts["weekend_gap_pct"] = (
                        primary["first_open"] / prior_close - 1) * 100

            # Tonight's live session, for the travel meter gauge: the
            # session that started at the most recent 18:00 ET. Before
            # 18:00 that session IS today's overnight — the number above,
            # no second measurement. After 18:00 a new session is
            # running: measure it against today's completed close
            # (prior_close — completed[-1] is today's bar once the day
            # session has closed; on a Sunday evening it is Friday's
            # bar, the settled close the Monday session measures
            # against), both feeds, same ruler, averaged the same way.
            # No session in progress (e.g. Friday evening, before the
            # Sunday reopen) or no feed answering leaves it None — the
            # gauge shows a dash, never a stale or invented number.
            facts["tonight_travel_pct"] = facts["travel_pct"]
            if now.time() >= time(18, 0):
                t_start = ET.localize(datetime.combine(today, time(18, 0)))

                def _twindow(bars):
                    return [b for b in bars if t_start <= b[0] <= now]

                tcomps = [c for c in (
                    _travel_from_bars(_twindow(bars_a), prior_close),
                    _travel_from_bars(_twindow(bars_b), prior_close),
                    _travel_from_bars(_twindow(bars_c), prior_close),
                ) if c]
                tonight, _treads, _tcontested = _combine_travel(tcomps)
                facts["tonight_travel_pct"] = tonight
        return facts

    # ── rating engine ───────────────────────────────────────────────────────
    def _compute(self):
        now = datetime.now(ET)
        today = now.date()
        # This week = the week containing today; on Sat/Sun, the coming week.
        monday = today - timedelta(days=today.weekday())
        if today.weekday() >= 5:
            monday += timedelta(days=7)

        events = self._load_events()
        speeches, speech_suspects = self._load_speeches()
        week_covered = self._ec_week_covered(monday)
        markers = self._load_earnings_markers()
        facts = self._market_facts(today, now)
        pulse_conf = self._pulse_confidence()

        history = self._load_history()
        history_dirty = self._seed_history(history, monday)

        days = []
        for offset in range(5):
            d = monday + timedelta(days=offset)
            if d in FULL_CLOSE:
                # A full market closure still gets a block: DON'T
                # LOOK with the holiday named, so a holiday never
                # slips past unnoticed in the strip. Deterministic —
                # generated fresh each compute, never frozen to
                # history, and shown even before the week's EC data
                # lands (the closure doesn't depend on it).
                days.append(self._holiday_block(d, today))
                continue
            if not _is_trading_day(d):
                continue
            if d < today and d.isoformat() in history:
                # Frozen: the block that governed the day, verbatim. A
                # past day's rating never changes after rollover.
                frozen = dict(history[d.isoformat()])
                frozen["is_today"] = False
                days.append(frozen)
                continue
            if not week_covered:
                # The displayed week's own calendar hasn't landed (the
                # weekend roll shows next week while the EC cache still
                # holds this week's events). Pending, never a rating
                # computed from another week's data — and never saved
                # to history, so a pending block can't freeze.
                days.append(self._pending_block(d, today, markers))
                continue
            block = self._rate_day(
                d, today, events, markers, facts, pulse_conf,
                monday_of=monday, quiet_week_known=True,
                frozen_past=d < today, speeches=speeches,
                speech_suspects=speech_suspects)
            days.append(block)
            if d == today:
                # Save today's live block on every compute (overwrite) —
                # the day's last state before rollover is its record.
                history[d.isoformat()] = block
                history_dirty = True
        if history_dirty:
            self._save_history(history)
        # Display form: each day's reasons as one paragraph. Derived
        # here, on copies, so frozen history blocks keep exactly the
        # record that governed their day.
        days = [dict(b, reasons_paragraph=_reasons_paragraph(b.get("reasons")))
                for b in days]
        weeks = [{"week_of": monday.isoformat(), "label": "This week",
                  "days": days}]
        week_dates = [monday + timedelta(days=o) for o in range(5)]
        # Live number for the dashboard travel alarm (today's overnight
        # travel %, same value the DON'T LOOK call uses). None until the
        # overnight window has enough bars to measure. Coerced to a plain
        # finite float (or None): _fetch_bars already returns plain floats
        # with NaN bars skipped, so this is a second guard at the
        # serialisation boundary — a numpy float or NaN here would 500
        # /api/calendar and break the existing tile, not just the alarm.
        _travel = facts.get("travel_pct") if facts else None
        try:
            _travel = float(_travel) if _travel is not None else None
        except (TypeError, ValueError):
            _travel = None
        if _travel is not None and not math.isfinite(_travel):
            _travel = None
        # Same plain-float treatment for tonight's live-session travel —
        # the meter gauge's feed (see _market_facts). None until the
        # live session has a measurable reading.
        _tonight = facts.get("tonight_travel_pct") if facts else None
        try:
            _tonight = float(_tonight) if _tonight is not None else None
        except (TypeError, ValueError):
            _tonight = None
        if _tonight is not None and not math.isfinite(_tonight):
            _tonight = None
        return {"generated_at": now.isoformat(), "today": today.isoformat(),
                "updated_label": now.strftime("%b %-d, %Y · %-I:%M %p ET"),
                "summer_banner": _summer_banner(week_dates),
                "today_travel_pct": _travel,
                "tonight_travel_pct": _tonight,
                "travel_feed_down": bool(facts.get("travel_feed_down"))
                if facts else False,
                "weeks": weeks}

    def _week_red_days(self, monday, events):
        """Distinct red-folder days (data prints or FOMC) in a Mon–Fri week."""
        count = 0
        for offset in range(5):
            d = monday + timedelta(days=offset)
            if not _is_trading_day(d):
                continue
            titles = {e["title"] for e in events.get(d.isoformat(), [])}
            if titles - FOMC_TITLES or d in FOMC_DECISION_DATES or titles & FOMC_TITLES:
                count += 1
        return count

    def _rate_day(self, d, today, events, markers, facts, pulse_conf,
                  monday_of, quiet_week_known, frozen_past=False,
                  speeches=None, speech_suspects=None):
        speeches = speeches or {}
        speech_suspects = speech_suspects or {}
        scored = []   # (points, text) — points drive the tier, text is rendered
        notes = []    # 0-point reason strings

        day_events = events.get(d.isoformat(), [])
        fomc_titles = [e["title"] for e in day_events if e["title"] in FOMC_TITLES]
        releases = [e["title"] for e in day_events if e["title"] not in FOMC_TITLES]
        is_fomc = d in FOMC_DECISION_DATES or bool(fomc_titles)
        is_release_day = bool(releases)

        # ── Summer mode (LOCKED plan): Jun–Aug trades red-folder
        #    windows only — the window opens on the week's first
        #    release and carries through Friday, gated each morning
        #    by the Pulse ──
        summer = d.month in SUMMER_MONTHS
        summer_out = False
        summer_carry = False
        summer_reason = ""
        if summer:
            week_release_days = []
            for offset in range(5):
                wd = monday_of + timedelta(days=offset)
                if not _is_trading_day(wd):
                    continue
                wtitles = [e["title"] for e in events.get(wd.isoformat(), [])
                           if e["title"] not in FOMC_TITLES]
                if wtitles or wd in FOMC_DECISION_DATES:
                    week_release_days.append(wd)
            first_release = week_release_days[0] if week_release_days else None
            if first_release is None:
                summer_out = True
                summer_reason = ("Under the summer plan there's no "
                                 "red-folder release this week, and the "
                                 "locked rule trades release windows only "
                                 "— so the whole week sits out")
            elif is_fomc:
                summer_out = True
                summer_reason = ("Under the summer plan this is an FOMC "
                                 "day — he never trades the FOMC morning, "
                                 "so the window opens tomorrow")
            elif d < first_release:
                summer_out = True
                summer_reason = ("Under the summer plan there's no "
                                 "catalyst yet — the week's first release "
                                 f"comes {first_release.strftime('%A')}, "
                                 "and the locked rule stays out until "
                                 "that window opens")
            elif not is_release_day:
                summer_carry = True

        prev_td = _prior_trading_day(d)
        next_td = _next_trading_day(d)

        # ── Event timing (strongest factor family) ──
        if is_fomc:
            if _fomc_landed(d, today):
                scored.append((-2, "It's an FOMC decision day — the 2 PM "
                                   "announcement has landed, and he "
                                   "doesn't trade FOMC mornings, so the "
                                   "play is the next day"))
            else:
                scored.append((-2, "It's an FOMC decision day, and the "
                                   "morning is usually dead ahead of the "
                                   "2 PM announcement — he doesn't trade "
                                   "FOMC mornings, so the play is the "
                                   "next day"))
        elif is_release_day:
            names = ", ".join(sorted(set(releases)))
            if _release_landed(d, today):
                scored.append((2, f"{names} landed at 8:30 AM ET, so the "
                                  "waiting is over — the day now trades "
                                  "the repricing"))
            else:
                scored.append((2, f"The day brings {names} at 8:30 AM ET, "
                                  "and the range will be built around "
                                  "the print"))
        else:
            # Pre-FOMC: 1–2 trading days out, not itself a release day.
            if next_td in FOMC_DECISION_DATES or _next_trading_day(next_td) in FOMC_DECISION_DATES:
                scored.append((-2, "The FOMC decision is close, and the "
                                   "market is positioning into it — volume "
                                   "runs about 24% below normal in the "
                                   "run-up, which makes these the weakest "
                                   "mornings of the cycle"))
            if prev_td in FOMC_DECISION_DATES:
                notes.append("The FOMC decision is behind us and "
                             "participation comes back, but reliable "
                             "follow-through usually doesn't — there's no "
                             "automatic upgrade for that")

        # Day after a data release: the print carries into the next
        # session. The wording follows the checkpoint state — before
        # the print it is the plan; once it has landed it is history.
        # Same week only: a Monday never inherits last Friday's release —
        # event facts do not cross the Mon-Fri week boundary (market
        # facts below still do: Friday's range is Monday's input by
        # design). Before this bound, a Saturday render of next week
        # handed Monday the day-after boost from last week's Friday
        # print, because the EC cache had not rolled yet.
        prev_releases = [e["title"] for e in events.get(prev_td.isoformat(), [])
                         if e["title"] not in FOMC_TITLES]
        if prev_releases and prev_td >= monday_of and not is_release_day and not is_fomc:
            names = ", ".join(sorted(set(prev_releases)))
            if _release_landed(prev_td, today):
                when = ("this morning" if prev_td == today
                        else prev_td.strftime("%A"))
                scored.append((1, f"It's the day after the {names} release, "
                                  f"which landed {when} — the repricing "
                                  "it started is still what's driving the "
                                  "tape, so the day stays in play"))
            else:
                scored.append((1, f"It's the day after the {names} release "
                                  f"— the print lands "
                                  f"{prev_td.strftime('%A')}, and the day "
                                  "after a print stays in play"))
        elif not is_release_day and not is_fomc:
            # Week inheritance: an earlier release this week is still the story.
            for offset in range(d.weekday()):
                earlier = monday_of + timedelta(days=offset)
                earlier_titles = [e["title"] for e
                                  in events.get(earlier.isoformat(), [])
                                  if e["title"] not in FOMC_TITLES]
                if earlier_titles:
                    names = ", ".join(sorted(set(earlier_titles)))
                    if _release_landed(earlier, today):
                        notes.append(f"The week is still trading off the "
                                     f"{names} print that landed "
                                     f"{earlier.strftime('%A')} — a week "
                                     "keeps the state its print set; it "
                                     "doesn't reset each morning")
                    else:
                        notes.append(f"The week will still be trading off "
                                     f"the {names} print from "
                                     f"{earlier.strftime('%A')} — a week "
                                     "inherits its state; it doesn't reset "
                                     "each morning")
                    break

        # ── Fed Chair speech overhang ──
        # The Chair is the one speaker whose speeches reliably move
        # markets; a scheduled speech before the close hangs over the
        # morning — the session trades into it. -1, below the FOMC
        # decision's -2: no vote and no statement land, and the proven
        # reaction clusters around the speech itself rather than the
        # hours before. Not a release day: the speech never counts
        # toward the week's red-folder days. Never on an FOMC day —
        # that morning already trades into the decision itself.
        if not is_fomc:
            for sp in speeches.get(d.isoformat(), []):
                when = sp.get("time_label") or "time not listed"
                if _speech_landed(sp, d, today):
                    scored.append((-1, f"The Fed Chair spoke at {when} — "
                                       "the speech has landed, and the "
                                       "morning traded into it "
                                       "(provisional factor, graded "
                                       "Fridays)"))
                else:
                    scored.append((-1, f"The Fed Chair speaks at {when}, "
                                       "and a Chair speech hangs over the "
                                       "session until it lands "
                                       "(provisional factor, graded "
                                       "Fridays)"))
                break
        for suspect in speech_suspects.get(d.isoformat(), []):
            notes.append(f"There's a possible Fed Chair event on the "
                         f"calendar that isn't classified yet — worth a "
                         f"check: {suspect}")

        # ── Participation / session shape ──
        if d in BOND_CLOSED_THIN:
            scored.append((-2, f"It's a thin session — the bond market is "
                                f"closed ({BOND_CLOSED_THIN[d]}), so "
                                "participation runs structurally light "
                                "even though futures stay open"))
        if d in HALF_DAYS:
            scored.append((-1, "It's a half session, and volume runs "
                                "about half of a normal day"))

        red_days = self._week_red_days(monday_of, events)
        if quiet_week_known and red_days <= 1 and not is_release_day and not is_fomc and not summer:
            scored.append((-1, "The week is quiet — one red-folder day at "
                                "most, and maybe none — and a weak calendar "
                                "counts as positive evidence of quiet, not "
                                "just a missing boost"))
            week_dates = {(monday_of + timedelta(days=i)).isoformat()
                          for i in range(5)}
            if any(ds in speeches for ds in week_dates):
                notes.append("That count covers prints only — the Fed "
                             "Chair speech is rated separately and never "
                             "counts as one")

        if summer_carry:
            scored.append((1, "The summer window is open — it opened on "
                              "the week's print day and carries through "
                              "Friday while the Pulse gives the okay; a "
                              "catalyst week doesn't close after two days"))

        # ── Range facts (checkpoint inputs; only for days whose prior ──
        #    session is already a recorded fact) ──
        # frozen_past (a past day with no frozen record): the facts
        # describe TODAY's prior session, never that day's — this block
        # is skipped entirely so a past day can't inherit today's
        # numbers. (The today-only block below is gated on d == today,
        # so it is likewise unreachable for a past day.)
        prior_is_fact = prev_td < today or (
            prev_td == today and datetime.now(ET).time() >= time(16, 0))
        if (not frozen_past and prior_is_fact
                and facts.get("prev_rank") is not None
                and d <= _next_trading_day(today)):
            rank = facts["prev_rank"]
            rank2 = facts.get("prev2_rank")
            if rank >= 97:
                if is_release_day or is_fomc:
                    notes.append(f"Yesterday's session ran a {rank:.0f}th-"
                                 "percentile range, so expect two-sided "
                                 "trade around the catalyst")
                else:
                    scored.append((-2, f"Yesterday's range was huge — a "
                                        f"{rank:.0f}th-percentile day — and "
                                        "the morning after a day like that "
                                        "usually runs much wider than "
                                        "normal and reverses more often "
                                        "than usual"))
            elif rank >= 95:
                if is_release_day or is_fomc:
                    notes.append(f"Yesterday ran wide, a {rank:.0f}th-"
                                 "percentile range, with the catalyst "
                                 "still ahead")
                else:
                    scored.append((-1, f"Yesterday's range hit the "
                                        f"{rank:.0f}th percentile, and the "
                                        "morning after a huge day usually "
                                        "runs much wider than normal"))
            if (rank >= 90 and rank2 is not None and rank2 >= 90
                    and not is_release_day and not is_fomc):
                scored.append((-1, "The last two sessions both ran "
                                    "extended ranges, and that kind of "
                                    "exhaustion tends to stack"))
            pos = facts.get("prev_close_pos")
            if pos is not None and not any(p <= -1 for p, _t in scored):
                if 0.35 <= pos <= 0.65:
                    notes.append("Yesterday closed mid-range, so balance "
                                 "was accepted and rotation is the "
                                 "default read")
                elif pos >= 0.85 or pos <= 0.15:
                    notes.append("Yesterday closed at the edge of its "
                                 "range, which shows initiative — "
                                 "follow-through odds tick up from there")

        # ── Today-only checkpoint facts ──
        travel_lock = False
        if d == today:
            travel = facts.get("travel_pct")
            if travel is not None and travel >= TRAVEL_LOCK_PCT:
                travel_lock = True
            elif travel is not None:
                story = _travel_story(facts)
                scored.append((0, f"Overnight travel came in at "
                                  f"{travel:.1f}%, under the locked "
                                  f"{TRAVEL_LOCK_PCT:.0f}% line, so there's "
                                  f"no travel lock."
                                  + (f" {story}" if story else "")
                                  + _travel_check_note(facts)))
            elif facts.get("travel_feed_down"):
                scored.append((0, "Overnight travel couldn't be measured: "
                                  "the price feed returned no bars, so "
                                  "the travel lock can't fire on its own. "
                                  "Check the overnight range on your "
                                  "chart against the 2% line."))
            gap = facts.get("weekend_gap_pct")
            if d.weekday() == 0 and gap is not None and abs(gap) >= 0.5:
                scored.append((-1, f"The weekend left a gap of {gap:+.1f}%, "
                                    "and Monday gaps tend to get filled "
                                    "— the gap is the morning's first "
                                    "story"))
            if pulse_conf is not None:
                compressed = (facts.get("median10_rank") is not None
                              and facts["median10_rank"] <= 25)
                if pulse_conf >= 55:
                    scored.append((1, "The Pulse has crossed its 55% gate "
                                      "at this checkpoint, and gate "
                                      "crossings count as recorded facts "
                                      "for the plan"))
                elif compressed:
                    scored.append((-1, "Ranges have been compressed "
                                        "lately — the 10-session median "
                                        "sits at or below the 25th "
                                        "percentile — and the Pulse is "
                                        "under its gate; intraday "
                                        "follow-through is at its weakest "
                                        "in this stack"))
            if summer and not summer_out and pulse_conf is not None \
                    and pulse_conf < 55:
                summer_out = True
                summer_reason = ("Under the summer plan the Pulse reads "
                                 "Neutral this morning, with no Bullish or "
                                 "Bearish call over the 55% gate — and the "
                                 "locked rule ignores a Neutral day entirely")

        # ── Markers (noted, never scored) ──
        marker_fired = False
        expiry = _third_friday(d.year, d.month) if d.month in (3, 6, 9, 12) else None
        if expiry is not None and _roll_week_monday(d) is not None:
            if d == expiry:
                notes.append("It's expiry Friday, when the quarterly "
                             "futures roll completes — any churn from "
                             "that is plumbing, not signal")
            else:
                notes.append("It's futures roll week, so volume is "
                             "migrating to next quarter's contract — a "
                             "modest effect in NQ and ES, and thinner in "
                             "the outgoing contract")

        for m in markers:
            try:
                mdate = date.fromisoformat(m.get("date", ""))
            except ValueError:
                continue
            session = m.get("session", "after_close")
            applies = (mdate == d and session == "before_open") or (
                mdate == prev_td and session == "after_close")
            if applies:
                marker_fired = True
                when = "before the open" if session == "before_open" else "last night"
                notes.append(f"{m.get('symbol', '')} ({m.get('name', '')}) "
                             f"reported {when}, and it's a top-weight "
                             "Nasdaq-100 name, so the night is marked the "
                             "way an election is marked — the marker "
                             "never scores, and the beat or miss is never "
                             "predicted")

        # ── Tier ──
        points = sum(p for p, _t in scored)
        if points >= 2:
            tier = TIER_PROBABLE
        elif points >= 0:
            tier = TIER_MID
        elif points >= -2:
            tier = TIER_DEFENSIVE
        else:
            tier = TIER_DONT_LOOK

        hard_factors = travel_lock or is_fomc or summer_out or d in BOND_CLOSED_THIN or any(
            "Pre-FOMC" in t for _p, t in scored)
        if marker_fired and tier == TIER_DONT_LOOK and not hard_factors:
            tier = TIER_DEFENSIVE
            notes.append("A marker night can't be rated DON'T LOOK on "
                         "quietness alone — the overnight checkpoint, "
                         "travel and the gap, does the real rating work "
                         "there")

        reasons = [t for _p, t in scored] + notes
        if travel_lock:
            tier = TIER_DONT_LOOK
            story = _travel_story(facts)
            reasons.insert(0, f"Overnight travel hit "
                              f"{facts['travel_pct']:.1f}% and crossed the "
                              f"locked {TRAVEL_LOCK_PCT:.0f}% line — the "
                              f"full overnight range, round trips included."
                              + (f" {story}" if story else "")
                              + _travel_check_note(facts)
                              + " Extended overnight travel makes this a "
                              "no-trade morning, whatever else the week holds")
        if summer_out:
            tier = TIER_DONT_LOOK
            reasons.insert(0, summer_reason)
        if not reasons:
            reasons = ["There's no catalyst today and no positive "
                       "evidence of quiet either — it's a baseline day, "
                       "and the morning itself decides"]
        return {
            "date": d.isoformat(),
            "weekday": d.strftime("%A"),
            "rating": tier,
            "reasons": reasons,
            "is_today": d == today,
        }


probability_calendar = ProbabilityCalendar()
