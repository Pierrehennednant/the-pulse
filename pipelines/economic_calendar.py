import json
import os
from datetime import datetime, timedelta
import anthropic
import pytz
from config import TIMEZONE
from utils.retry import fetch_with_retry
from utils.file_lock import atomic_write_json
from utils.cache import cache
from utils.logger import pulse_logger
from utils.error_handler import error_handler
from pipelines.manual_input import manual_input_pipeline
from utils.previous_override import merge_previous_overrides
from utils.fed_read import merge_fed_reads, is_fed_read_event
from utils import fed_auto

BLOCKLIST_FILE = '/data/ec_blocklist.json'

class EconomicCalendarPipeline:
    def __init__(self):
        self.timezone = pytz.timezone(TIMEZONE)
        # Speech events already checked and found 'no_signal' this process
        # (title|date) — the detector must not re-run every fetch cycle
        # and tag hours later off post-speech coverage.
        self._speech_no_signal_seen = set()
        self.cache_key = "economic_calendar"
        self.url = "https://nfs.faireconomy.media/ff_calendar_thisweek.json"
        self.headers = {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'
        }

    def _blocklist_key(self, title, time_est):
        date_part = time_est.split(',')[0] if ',' in time_est else time_est[:10]
        return f"{title}::{date_part}"

    def _load_blocklist(self):
        try:
            if os.path.exists(BLOCKLIST_FILE):
                with open(BLOCKLIST_FILE, 'r') as f:
                    return json.load(f)
        except Exception:
            pass
        return {}

    def _save_blocklist(self, blocklist):
        try:
            atomic_write_json(BLOCKLIST_FILE, blocklist)
        except Exception as e:
            pulse_logger.log(f"⚠️ EC blocklist save failed: {e}", level="WARNING")

    def add_to_blocklist(self, title, time_est):
        blocklist = self._load_blocklist()
        key = self._blocklist_key(title, time_est)
        blocklist[key] = {
            'title': title,
            'time_est': time_est,
            'blocked_at': datetime.now(self.timezone).isoformat()
        }
        self._save_blocklist(blocklist)
        pulse_logger.log(f"🚫 EC blocklist: added '{key}'")

    def maybe_reset_weekly_blocklist(self):
        """Clear the blocklist when a new week's FF data arrives (Sunday only).
        Called exclusively from the scheduled run_pulse() so partial refreshes
        triggered by deletions or manual inputs never fire the reset."""
        if datetime.now(self.timezone).weekday() != 6:
            return
        this_week = datetime.now(self.timezone).strftime('%Y-%W')
        blocklist = self._load_blocklist()
        if blocklist.get('__reset_week__') == this_week:
            return
        self._save_blocklist({'__reset_week__': this_week})
        pulse_logger.log("🗑️ EC blocklist cleared — Sunday weekly reset")

    def is_market_moving(self, event):
        if event.get('country', '').upper() != 'USD':
            return False
        # Force-include regardless of ForexFactory's own impact tag — these are
        # independently appraisable signals (see INDEPENDENT_RED_FOLDER_EVENTS)
        # and at least one has been observed NOT reliably tagged 'high' by FF
        # (the Sep 16 red-folder undercount this fixes). Without this,
        # 'FOMC Economic Projections' in particular has no speech-keyword
        # fallback and would be silently dropped here before ever reaching
        # scoring if FF ever tags it medium/low.
        if event.get('title', '') in self.INDEPENDENT_RED_FOLDER_EVENTS:
            return True
        impact = event.get('impact', '').lower()
        if impact == 'high':
            return True
        if impact == 'medium':
            # Only keep medium impact if it's a speech event
            title = event.get('title', '').lower()
            speech_keywords = [
                'speaks', 'speech', 'press conference', 'testimony', 'testifies',
                'statement', 'remarks', 'interview', 'appearance'
            ]
            return any(keyword in title for keyword in speech_keywords)
        return False

    def convert_to_est(self, date_str):
        try:
            dt = datetime.fromisoformat(date_str.replace('Z', '+00:00'))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=pytz.utc)
            est = dt.astimezone(pytz.timezone(TIMEZONE))
            return est.strftime('%a %b %d, %I:%M %p EST')
        except Exception as e:
            pulse_logger.log(f"⚠️ Failed to parse event date '{date_str}': {e}", level="WARNING")
            return date_str

    # Events that are shown in the dashboard as watch events but excluded from EC scoring.
    # 'FOMC Statement' added: informational-only companion to Federal Funds Rate (see
    # RATE_DECISION_EVENTS below) — same day, same announcement, single entry point.
    SCORING_EXCLUSIONS = {'FOMC Meeting Minutes', 'FOMC Statement'}

    # Explicit polarity per event — +1 means beating forecast is bullish for equities,
    # -1 means beating forecast is bearish (inflation / unemployment events).
    # Formula: final_score = magnitude × POLARITY[event] × sign(surprise)
    POLARITY = {
        "Non-Farm Employment Change":     +1,
        "ADP Non-Farm Employment Change": +1,
        "Unemployment Rate":              -1,
        "Average Hourly Earnings m/m":    -1,
        "Core CPI m/m":                   -1,
        "CPI m/m":                        -1,
        "CPI y/y":                        -1,
        "Core CPI y/y":                   -1,
        "Core PPI m/m":                   -1,
        "PPI m/m":                        -1,
        "PPI y/y":                        -1,
        "Core PPI y/y":                   -1,
        "Core PCE m/m":                   -1,
        "PCE Price Index m/m":            -1,
        "Core PCE Price Index m/m":       -1,
        "GDP q/q":                        +1,
        "Advance GDP q/q":                +1,
        "Preliminary GDP q/q":            +1,
        "Final GDP q/q":                  +1,
        "ISM Manufacturing PMI":          +1,
        "ISM Services PMI":               +1,
        "Retail Sales m/m":               +1,
        "Core Retail Sales m/m":          +1,
        # FOMC Statement / Federal Funds Rate deliberately absent — these are
        # rate DECISION events with no point forecast (ForexFactory returns
        # 'N/A'), handled via the two-field Action vs Priced Action model
        # (RATE_DECISION_EVENTS / RATE_SURPRISE_TABLE below), never via this
        # forecast-comparison path.
    }

    # Rate decision events. Not point-forecast events (no single number is
    # priced; the market prices a probability distribution over outcomes),
    # so they never go through POLARITY / _magnitude_score() — see
    # RATE_SURPRISE_TABLE.
    #
    # Federal Funds Rate is the SOLE entry point. FOMC Statement deliberately
    # excluded: ForexFactory lists it as a separate calendar row for the same
    # announcement Federal Funds Rate already covers — two entry points for
    # one signal risked duplicate data entry and double-counting by anything
    # scanning for Action/Priced Action fields. FOMC Statement is now
    # informational-only (see the fetch() branch and SCORING_EXCLUSIONS
    # above) — same shape as how FOMC Press Conference already shows
    # "No data to parse" with no entry field.
    RATE_DECISION_EVENTS = ('Federal Funds Rate',)

    # Locked surprise table: Action (what they actually did) vs Priced Action
    # (market-implied, probability-weighted expectation the morning of the
    # meeting), both expressed in bps relative to no change (Hold = 0).
    # NOT a formula, NOT a z-score/sigma derivation — a 25bp policy step is a
    # discrete policy choice, not continuous data (same reasoning as the
    # Preliminary Benchmark Payrolls Revision fix: too few, too non-uniform
    # events to trust a statistical treatment). A fully-priced outcome is
    # "as expected" — Neutral, never scored as a beat or a miss.
    # Key: (action_bps, priced_bps) -> (score, market_impact)
    RATE_SURPRISE_TABLE = {
        (25, 25):  (0.0,   'neutral'),   # fully priced hike — as expected
        (0, 25):   (0.55,  'bullish'),   # hike priced, they held — dovish surprise
        (50, 25):  (-0.80, 'bearish'),   # bigger hike than priced — hawkish shock
        (-25, 25): (0.80,  'bullish'),   # cut instead of priced hike — big dovish shock
        (25, 0):   (-0.55, 'bearish'),   # hold priced, they hiked — hawkish surprise
        (0, 0):    (0.0,   'neutral'),   # fully priced hold — as expected
    }

    # Presser-tone override ONLY — a second, separate, capped signal.
    # Never merged into the rate-decision score above (see calculate_score()):
    # it is scored as its own independent line item so it can never dominate
    # or distort the Action-vs-Priced-Action number. The SEP rule now
    # scores the dots mechanically — entering a dots view here would
    # double-count the path. This is for the Chair's TONE on the path
    # only, as a manual watcher-entered value clamped to this cap, and
    # only when the transcript read (see _official_chair_text) is
    # unavailable or clearly wrong.
    DOTS_SIGNAL_CAP = 0.55

    # FOMC-day events treated as independently appraisable regardless of
    # ForexFactory's own impact tag or same-day overlap with each other or
    # with unrelated events — each is its own tradeable surprise. Consulted
    # by is_market_moving() (force-included even if FF tags them below
    # 'high') and _count_red_folder_days() (each contributes its own +1,
    # never day-deduped with each other). 'FOMC Statement' deliberately
    # absent — it's a pure restatement of Federal Funds Rate with no
    # independent number (see SCORING_EXCLUSIONS above).
    INDEPENDENT_RED_FOLDER_EVENTS = (
        'Federal Funds Rate', 'FOMC Press Conference', 'FOMC Economic Projections'
    )

    # SEP rate-path rule: score the PATH surprise, not the rate decision.
    # The manual 'FOMC Economic Projections' actual is the NEXT-year
    # year-end median from the new SEP, compared same-year vs same-year
    # against the PRIOR SEP's median for that year.
    # December 2026: new SEP next-year (2027) median 4.6 vs September
    # 2026 SEP 2027 median 4.1 = +50bp = two bearish steps. Symmetric:
    # a lower next-year median scores bullish by the same steps.
    #
    # The prior-SEP baseline is looked up by the event's date from
    # SEP_FFR_MEDIANS (release date -> {year: fed funds median}), never a
    # single constant that someone must remember to edit. ADD A ROW AFTER
    # EVERY SEP RELEASE (source: federalreserve.gov/monetarypolicy/
    # fomcprojtabl<YYYYMMDD>.htm, "Federal funds rate" median row). If the
    # row for the preceding SEP is missing, the event is left unscored and
    # a WARNING is logged — it is never scored against an older SEP.
    SEP_FFR_MEDIANS = {
        '2026-09-16': {2026: 4.1, 2027: 4.1, 2028: 3.9, 2029: 3.6},
        '2026-12-09': {2026: 4.1, 2027: 4.6, 2028: 4.1, 2029: 3.6},
    }
    # SEPs are quarterly (~84-98 days apart). A baseline older than this is
    # a skipped SEP, not the "prior" one.
    SEP_MAX_BASELINE_AGE_DAYS = 110
    SEP_PATH_STEP_SCORE = 0.25  # one 25bp step
    SEP_PATH_MAX_STEPS = 2

    def _sep_baseline(self, event_date):
        """Prior-SEP median for the NEXT calendar year relative to the event.

        Returns the baseline float, or None when no valid prior-SEP row is on
        file (missing/malformed event_date, no row for that year, or the
        newest earlier row is older than SEP_MAX_BASELINE_AGE_DAYS). None
        means "do not score" — callers must not substitute another value."""
        try:
            ev = datetime.strptime(str(event_date)[:10], '%Y-%m-%d').date()
        except (ValueError, TypeError):
            pulse_logger.log(
                f"⚠️ SEP baseline: unusable event_date {event_date!r} — SEP left unscored",
                level="WARNING")
            return None
        target_year = ev.year + 1
        prior = []
        for rel, medians in self.SEP_FFR_MEDIANS.items():
            rel_d = datetime.strptime(rel, '%Y-%m-%d').date()
            if rel_d < ev:
                prior.append((rel_d, medians))
        if not prior:
            pulse_logger.log(
                f"⚠️ SEP baseline: no prior SEP on file before {ev} — add a row to "
                f"SEP_FFR_MEDIANS; SEP left unscored", level="WARNING")
            return None
        rel_d, medians = max(prior, key=lambda p: p[0])
        age = (ev - rel_d).days
        if age > self.SEP_MAX_BASELINE_AGE_DAYS:
            pulse_logger.log(
                f"⚠️ SEP baseline STALE: newest SEP row is {rel_d} ({age} days before "
                f"{ev}) — a SEP release was skipped; add its row to SEP_FFR_MEDIANS. "
                f"SEP left unscored", level="WARNING")
            return None
        if target_year not in medians:
            pulse_logger.log(
                f"⚠️ SEP baseline: SEP {rel_d} has no {target_year} median — SEP left unscored",
                level="WARNING")
            return None
        return medians[target_year]

    # Inflation metrics — higher = more inflation = bearish for equities
    # Beat/miss logic inverts: miss = less inflation = bullish, beat = more inflation = bearish
    INFLATION_METRICS = [
        'ppi m/m', 'core ppi m/m',
        'cpi m/m', 'core cpi m/m',
        'cpi y/y', 'core cpi y/y',
        'ppi y/y', 'core ppi y/y',
        'pce price index m/m', 'core pce price index m/m',
    ]

    def is_inflation_metric(self, title):
        return title.lower().strip() in self.INFLATION_METRICS

    # Plain-English definitions of each data point, shown on the dashboard
    # cards in place of the "came in hot / beat forecast" narrative. Written so
    # it reads once and clicks — plain, direct, no jargon. Keyed by lowercase title.
    EVENT_DEFINITIONS = {
        # Inflation
        'cpi m/m': 'CPI tracks the cost of everyday life — food, rent, gas. This one compares this month to last month: when it rises, your money buys less.',
        'cpi y/y': 'CPI tracks the cost of everyday life — food, rent, gas. This one compares to the same month last year: when it rises, your money buys less.',
        'core cpi m/m': 'Same as CPI, but leaves out food and energy — those prices jump around too much to read the trend.',
        'core cpi y/y': 'Same as CPI, but leaves out food and energy — those prices jump around too much to read the trend.',
        'ppi m/m': "PPI tracks what businesses pay for raw materials. When their costs rise, higher prices for you usually follow.",
        'ppi y/y': "PPI tracks what businesses pay for raw materials, compared to a year ago. When their costs rise, higher prices for you usually follow.",
        'core ppi m/m': 'Same as PPI, minus food and energy.',
        'core ppi y/y': 'Same as PPI, minus food and energy.',
        'pce price index m/m': "The Fed's favorite inflation measure — like CPI, but this is the one the Fed actually watches.",
        'core pce price index m/m': "The Fed's favorite inflation measure, minus food and energy.",
        # Jobs
        'non-farm employment change': 'How many new jobs were added this month — the headline jobs number.',
        'unemployment rate': "The share of workers who want a job but can't find one.",
        'average hourly earnings m/m': 'How fast paychecks are growing — bigger raises can push prices up too.',
        'unemployment claims': 'How many people filed for unemployment this week — a quick read on layoffs.',
        'preliminary benchmark payrolls revision': 'A correction to old jobs data — how many jobs were really added.',
        'jolts job openings': 'How many jobs are sitting open — shows how hungry employers are for workers.',
        'adp non-farm employment change': "A private early guess at the month's job gains, out before the official number.",
        # Spending and growth
        'retail sales m/m': 'How much people spent shopping — when it climbs, consumers are feeling good.',
        'core retail sales m/m': 'Same, minus car sales, which swing too much month to month.',
        'advance gdp q/q': 'The first read on the size of the whole economy — how much the country made and sold this quarter.',
        'prelim gdp q/q': 'The second read on the size of the whole economy this quarter.',
        'final gdp q/q': 'The final read on the size of the whole economy last quarter.',
        # Surveys
        'ism manufacturing pmi': 'A survey of factory managers — over 50 means factories are growing, under means shrinking.',
        'ism services pmi': 'A survey of service businesses — over 50 means growing, under means shrinking.',
        # Consumer mood
        'prelim uom consumer sentiment': 'A survey of how regular people feel about the economy and their wallets.',
        'revised uom consumer sentiment': 'The final version of that survey on how regular people feel about the economy.',
        'cb consumer confidence': 'A survey of how confident shoppers feel about jobs and spending.',
        # Housing
        'building permits': 'Permits issued for new homes — a sneak peek at future building.',
        'housing starts': 'New homes builders actually started.',
        'new home sales': 'Brand-new homes sold this month.',
        'existing home sales': 'Previously owned homes sold this month.',
        'pending home sales m/m': 'Home deals signed but not closed yet — shows where sales are headed.',
        # Fed
        'federal funds rate': 'The interest rate the Fed sets — it flows into mortgages, car loans, and credit cards.',
        'fomc statement': "The Fed's written explanation of its rate decision.",
        'fomc press conference': 'The Fed chair explains the decision live and takes questions.',
        'fomc meeting minutes': "The notes from the Fed's meeting, released a few weeks later.",
        'fomc economic projections': "The Fed's own forecast for rates, prices, and jobs.",
    }

    def _event_definition(self, title):
        """Plain-English definition of a data point, or None if unknown."""
        return self.EVENT_DEFINITIONS.get(title.lower().strip())


    def get_market_implication(self, title, actual, forecast, previous, priced_action=None, event_date=''):
        """Verdict and direction come from the scoring logic below; the display
        text is the plain-English definition of the data point when we have one,
        falling back to the old narrative for unknown events."""
        verdict, direction, narrative = self._get_market_implication_detail(
            title, actual, forecast, previous, priced_action, event_date)
        return verdict, direction, self._event_definition(title) or narrative

    def _get_market_implication_detail(self, title, actual, forecast, previous, priced_action=None, event_date=''):
        if actual in ['hawkish', 'dovish', 'neutral', 'bearish', 'bullish']:
            if actual in ['hawkish', 'bearish']:
                return 'bearish', 'bearish', f"{title} — Bearish tone detected. Rate fears or hawkish stance, bearish for equities."
            elif actual in ['dovish', 'bullish']:
                return 'bullish', 'bullish', f"{title} — Bullish tone detected. Dovish stance or supportive language, bullish for equities."
            else:
                return 'neutral', 'neutral', f"{title} — Neutral tone. No major market repricing expected."
        if not actual or actual == '':
            return 'pending', 'unknown', f'{title} not yet released'

        # Rate decision events use a two-field Action vs Priced Action model,
        # never a forecast comparison — forecast is structurally 'N/A' here
        # (ForexFactory has no point forecast for a rate decision). This MUST
        # run before the shared value-parsing block below: 'N/A' is a truthy
        # string, so `if forecast else None` doesn't catch it, float('N/A')
        # raises, and the shared except would silently degrade this to
        # pending/unknown before the rate-decision logic ever ran (this was
        # the original bug — see the feasibility check).
        if title in self.RATE_DECISION_EVENTS:
            return self._rate_decision_implication(title, actual, priced_action)

        # FOMC Economic Projections (SEP dot plot): compared against the
        # Prior-SEP same-year median (SEP_FFR_MEDIANS, looked up by the event's
        # date), never a forecast — same 'N/A'-forecast
        # reasoning as the rate-decision branch above, must run before the
        # shared value parser.
        if title == 'FOMC Economic Projections':
            return self._sep_implication(title, actual, event_date)

        try:
            actual_val = float(actual.replace('%', '').replace('K', '').replace('M', '').replace('B', '').replace('T', ''))
            forecast_val = float(forecast.replace('%', '').replace('K', '').replace('M', '').replace('B', '').replace('T', '')) if forecast else None
            previous_val = float(previous.replace('%', '').replace('K', '').replace('M', '').replace('B', '').replace('T', '')) if previous else None
        except Exception as e:
            pulse_logger.log(f"⚠️ Failed to parse values for '{title}': {e}", level="WARNING")
            return 'pending', 'unknown', f'{title} — cannot parse values'

        # No consensus forecast is published for this event, and comparing
        # this year's revision to LAST year's (the generic previous_val path
        # below) produces a nonsensical signal — e.g. a mild -50K revision
        # scoring bullish purely for being smaller than a prior -911K print.
        # Score the revision's own absolute magnitude and sign directly,
        # via manually-calibrated tiers (see _magnitude_score) instead.
        if title == 'Preliminary Benchmark Payrolls Revision':
            if actual_val > 0:
                return 'beat', 'bullish', f'{title} — revised up {actual}, more jobs than previously believed, bullish for equities'
            elif actual_val < 0:
                return 'miss', 'bearish', f'{title} — revised down {actual}, fewer jobs than previously believed, bearish for equities'
            else:
                return 'inline', 'neutral', f'{title} — no net revision'

        inverted = self.is_inflation_metric(title)

        if forecast_val is not None:
            if actual_val > forecast_val:
                if inverted:
                    return 'beat', 'bearish', f'{title} came in hot ({actual} vs {forecast} expected) — higher inflation, bearish for equities'
                return 'beat', 'bullish', f'{title} beat forecast ({actual} vs {forecast})'
            elif actual_val < forecast_val:
                if inverted:
                    return 'miss', 'bullish', f'{title} came in cool ({actual} vs {forecast} expected) — lower inflation, bullish for equities'
                return 'miss', 'bearish', f'{title} missed forecast ({actual} vs {forecast})'
            else:
                return 'inline', 'neutral', f'{title} inline with forecast ({actual})'
        elif previous_val is not None:
            if actual_val > previous_val:
                if inverted:
                    return 'improved', 'bearish', f'{title} rose from previous ({actual} vs {previous}) — rising inflation, bearish for equities'
                return 'improved', 'bullish', f'{title} improved from previous ({actual} vs {previous})'
            elif actual_val < previous_val:
                if inverted:
                    return 'declined', 'bullish', f'{title} fell from previous ({actual} vs {previous}) — cooling inflation, bullish for equities'
                return 'declined', 'bearish', f'{title} declined from previous ({actual} vs {previous})'
            else:
                return 'unchanged', 'neutral', f'{title} unchanged from previous ({actual})'
        return 'pending', 'unknown', f'{title} — no comparison available'

    def _parse_rate_bps(self, value):
        """Parse an Action/Priced Action input into bps relative to no change.
        'Hold' (any case) -> 0. Accepts '+25', '25', '-25', '25bp', '25bps',
        '0.25%' (=25bp). Returns None if blank/unparseable/not entered yet —
        callers treat that as 'nothing to score against', same as any other
        pending value in this pipeline."""
        if value is None:
            return None
        s = str(value).strip()
        if not s or s.lower() in ('pending', 'n/a'):
            return None
        if s.lower() == 'hold':
            return 0
        s = s.lower().replace('bps', '').replace('bp', '').strip()
        try:
            if '%' in s:
                return round(float(s.replace('%', '')) * 100)
            return round(float(s))
        except (ValueError, TypeError):
            return None

    def _format_bps(self, bps):
        return 'Hold' if bps == 0 else f'{bps:+d}bp'

    def _rate_decision_implication(self, title, actual, priced_action):
        """Two-field model: Action (what they actually did) vs Priced Action
        (market-implied, probability-weighted expectation the morning of the
        meeting) — see RATE_SURPRISE_TABLE. Never compares the raw rate level
        to a forecast. A fully-priced outcome is 'as expected' (inline/
        neutral), never a beat or a miss."""
        action_bps = self._parse_rate_bps(actual)
        priced_bps = self._parse_rate_bps(priced_action)
        if action_bps is None:
            return 'pending', 'unknown', f'{title} — action not recognized ({actual!r})'
        if priced_bps is None:
            return 'pending', 'unknown', f'{title} — Priced Action not yet entered'
        entry = self.RATE_SURPRISE_TABLE.get((action_bps, priced_bps))
        if entry is None:
            diff = action_bps - priced_bps
            market_impact = 'neutral' if diff == 0 else ('bullish' if diff < 0 else 'bearish')
            pulse_logger.log(
                f"⚠️ Rate surprise table: no locked entry for action={self._format_bps(action_bps)} "
                f"vs priced={self._format_bps(priced_bps)} — estimating {market_impact} by sign only "
                f"(outside the 6 locked combinations)", level="WARNING"
            )
            result = 'inline' if diff == 0 else 'rate_surprise'
            return result, market_impact, (
                f'{title} — action {self._format_bps(action_bps)} vs priced '
                f'{self._format_bps(priced_bps)} (outside locked table — estimated {market_impact})'
            )
        score, market_impact = entry
        result = 'inline' if score == 0.0 else 'rate_surprise'
        verb = 'as expected — fully priced in' if score == 0.0 else (
            'dovish surprise' if score > 0 else 'hawkish surprise'
        )
        return result, market_impact, (
            f'{title} — action {self._format_bps(action_bps)} vs priced '
            f'{self._format_bps(priced_bps)} — {verb}'
        )

    def _sep_implication(self, title, actual, event_date=''):
        """FOMC Economic Projections (SEP dot plot) — NEXT-year year-end
        median only (GDP/unemployment/PCE/current-year/longer-run ignored).
        Compared same-year vs same-year against the prior SEP's median for
        that same next year (_sep_baseline). Neutral band is ±0.1
        around the baseline: dots move in eighths and the published median
        is one decimal, so this range reflects rounding/one-or-two-vote
        drift, not a real path change. No valid baseline on file → pending,
        never scored against a different SEP."""
        try:
            median = float(str(actual).replace('%', '').strip())
        except (ValueError, TypeError):
            return 'pending', 'unknown', f'{title} — cannot parse median ({actual!r})'
        baseline = self._sep_baseline(event_date)
        if baseline is None:
            return 'pending', 'unknown', (
                f'{title} — no prior-SEP baseline on file for {event_date or "unknown date"}, '
                f'not scored (add the last SEP to SEP_FFR_MEDIANS)'
            )
        delta = round((median - baseline) * 10)  # tenths from baseline
        if abs(delta) <= 1:
            return 'inline', 'neutral', (
                f'{title} — next-year median {median} vs prior SEP same-year '
                f'{baseline} — within rounding/vote-drift band, no path change'
            )
        market_impact = 'bearish' if delta > 0 else 'bullish'
        tone = 'hawkish' if market_impact == 'bearish' else 'dovish'
        return 'sep_surprise', market_impact, (
            f'{title} — next-year median {median} vs prior SEP same-year '
            f'{baseline} — {tone} shift'
        )

    def is_speech_event(self, title):
        if 'FOMC Statement' in title:
            return False  # rate decision — numeric event, not a speech
        speech_keywords = [
            'speaks', 'speech', 'press conference', 'testimony', 'testifies',
            'statement', 'remarks', 'interview', 'appearance'
        ]
        return any(keyword in title.lower() for keyword in speech_keywords)

    def _classify_speaker(self, title):
        t = title.lower()
        # A nominee testifying is not the Chair yet — guard first, before
        # the 'fed chair' substring match below would claim them.
        if 'nominee' in t:
            return 'Other'
        # The FOMC press conference IS the Fed Chair speaking, but its
        # title never contains 'fed chair' — without this line it scored
        # as 'Other' (0.25 flat) instead of at the Fed Chair cap
        # (0.55 x direction x confidence). Keyed on the event, not the
        # person: only FOMC-day pressers carry this title.
        if t.startswith('fomc') and 'press conference' in t:
            return 'Fed Chair'
        if 'fed chairman' in t or 'fed chair' in t:
            return 'Fed Chair'
        if 'president' in t:
            return 'Presidential'
        return 'Other'

    # Official Fed text for Fed Chair events — the presser fix.
    # Fed Chair events are scored from the Chair's own published words,
    # not from press coverage: coverage is a paraphrase, often without
    # the Chair's direct quotes, and no model or prompt can recover his
    # reasoning from it. One resolver, two sources:
    #   press conference -> federalreserve.gov PDF FOMCpresconfYYYYMMDD.pdf
    #   speech / testimony -> the Fed's speeches/testimony index (HTML)
    PRESSER_TRANSCRIPT_URL = "https://www.federalreserve.gov/mediacenter/files/FOMCpresconf{yyyymmdd}.pdf"
    FED_SPEECHES_INDEX_URL = "https://www.federalreserve.gov/newsevents/speeches.htm"
    # Deadline for the official text: next trading day 07:00 ET. The
    # presser happens after Pierre's morning session and the transcript
    # usually lands after the 16:00 snapshot, so the first read it can
    # affect is the NEXT morning's — by then the text has landed. No
    # provisional coverage score: a scored tag that later flips is a
    # number made in real time, against the north star.
    CHAIR_TEXT_MIN_CHARS = 2000

    def _chair_text_deadline(self, event_date):
        """Next trading day 07:00 ET after event_date ('YYYY-MM-DD')."""
        try:
            d = datetime.strptime(event_date, '%Y-%m-%d').date()
        except (ValueError, TypeError):
            return None
        d += timedelta(days=1)
        while d.weekday() >= 5:  # Sat/Sun -> Monday
            d += timedelta(days=1)
        return datetime(d.year, d.month, d.day, 7, 0, tzinfo=self.timezone)

    def _official_chair_text(self, event):
        """Return (text, url) for a Fed Chair event's official published
        words, or (None, reason). Presser: the Fed's own PDF. Other
        Fed Chair speeches/testimony: the Fed's speeches index (HTML).
        Rejects short/empty text (a scanned or empty PDF) as unparseable."""
        title = event.get('title', '')
        event_date = event.get('event_date', '')
        if title.lower().startswith('fomc') and 'press conference' in title.lower():
            yyyymmdd = (event_date or '').replace('-', '')
            if len(yyyymmdd) != 8:
                return None, 'no event_date for presser'
            url = self.PRESSER_TRANSCRIPT_URL.format(yyyymmdd=yyyymmdd)
            try:
                resp = fetch_with_retry(url, headers=self.headers, timeout=20)
                if resp.status_code != 200:
                    return None, f'transcript HTTP {resp.status_code}'
                try:
                    from pypdf import PdfReader
                except ImportError:
                    return None, 'pypdf unavailable'
                import io
                reader = PdfReader(io.BytesIO(resp.content))
                text = '\n'.join((page.extract_text() or '') for page in reader.pages)
                if len(text.strip()) < self.CHAIR_TEXT_MIN_CHARS:
                    return None, 'transcript unparseable (too short)'
                return text, url
            except Exception as e:
                return None, f'transcript fetch failed: {e}'
        # Speech / testimony: find the Chair's item on the Fed's index.
        try:
            resp = fetch_with_retry(self.FED_SPEECHES_INDEX_URL, headers=self.headers, timeout=20)
            if resp.status_code != 200:
                return None, f'speeches index HTTP {resp.status_code}'
            from bs4 import BeautifulSoup
            soup = BeautifulSoup(resp.content, 'html.parser')
            date_part = (event_date or '')[5:].replace('-', '/')  # MM/DD
            for a in soup.find_all('a', href=True):
                link_text = (a.get_text() or '').strip()
                if not link_text:
                    continue
                if 'chair' not in link_text.lower() and 'warsh' not in link_text.lower() and 'powell' not in link_text.lower():
                    continue
                href = a['href']
                full = href if href.startswith('http') else 'https://www.federalreserve.gov' + href
                try:
                    page = fetch_with_retry(full, headers=self.headers, timeout=20)
                    if page.status_code != 200:
                        continue
                    page_soup = BeautifulSoup(page.content, 'html.parser')
                    text = page_soup.get_text('\n')
                    if len(text.strip()) >= self.CHAIR_TEXT_MIN_CHARS:
                        return text, full
                except Exception:
                    continue
            return None, 'no official text found on Fed speeches index'
        except Exception as e:
            return None, f'speeches index fetch failed: {e}'

    def _haiku_chair_path(self, event_title, transcript, decision='', sep_context=''):
        """Judge the Chair's stance on the FUTURE rate path, RELATIVE to
        the committee's published projections — from his own words only.
        Returns (label, confidence, quote); label in
        bearish/bullish/no_signal. Mechanical post-checks: the quote must
        appear verbatim in the transcript, else no_signal; confidence
        clamped to 0.5-1.0. The SEP rule scores the dots; this scores
        only the Chair's deviation from them."""
        try:
            client = anthropic.Anthropic()
            prompt = (
                "You read the official transcript of a Federal Reserve Chair's remarks.\n"
                "You judge ONE thing: the Chair's stance on the FUTURE path of the federal funds rate, "
                "RELATIVE to the committee's published projections (given below).\n\n"
                f"Context (facts, not to be re-scored):\n"
                f"- Decision announced today: {decision or 'not given'}. EC scores this separately. Ignore it.\n"
                f"- SEP median path: {sep_context or 'not given'}. Already scored. Ignore it as a fact.\n\n"
                "Read ONLY lines spoken by the Chair (lines labelled 'CHAIR' or 'CHAIRMAN'). "
                "Reporters' questions are context, never evidence.\n\n"
                "Return exactly one label:\n"
                "- bearish: the Chair signals MORE or FASTER tightening than the projections imply, or adds resolve beyond them "
                "(e.g. 'prepared to do more', rules out cuts, calls the path a floor, not a ceiling).\n"
                "- bullish: the Chair signals LESS tightening, or easing sooner, than the projections imply, or distances himself from them "
                "(e.g. 'the dots are not a plan', 'could pause', 'tightening may be done').\n"
                "- no_signal: the Chair only restates the projections or today's decision, gives no path guidance, says it's "
                "data-dependent without a lean, or contradicts himself across answers.\n\n"
                "Rules:\n"
                "- Growth, labour or inflation commentary counts ONLY if the Chair ties it to the rate path in the same answer. "
                "'The economy is strong' is NOT bullish or bearish on its own.\n"
                "- Conditional statements ('if inflation persists, we would...') count only if the Chair says the condition is currently being met.\n"
                "- If the opening statement and the Q&A disagree, use the Q&A answers given most directly to path questions. "
                "If they still conflict, return no_signal.\n\n"
                "Output JSON only: {\"label\": \"...\", \"confidence\": 0.5-1.0, "
                "\"quote\": \"<verbatim Chair sentence, max 40 words>\"}. "
                "The quote MUST appear verbatim in the transcript; otherwise output no_signal."
            )
            response = client.messages.create(
                model='claude-haiku-5-5',
                max_tokens=400,
                messages=[{'role': 'user', 'content': prompt + '\n\nTRANSCRIPT:\n' + transcript[:60000]}]
            )
            text = ''.join(
                getattr(b, 'text', '') or '' for b in (getattr(response, 'content', None) or [])
                if getattr(b, 'type', None) == 'text'
            )
            import json as _json
            parsed = _json.loads(text.strip())
            label = str(parsed.get('label', 'no_signal')).strip().lower()
            if label not in ('bearish', 'bullish', 'no_signal'):
                return 'no_signal', 0.5, ''
            try:
                conf = float(parsed.get('confidence', 0.5))
            except (ValueError, TypeError):
                conf = 0.5
            conf = max(0.5, min(1.0, conf))
            quote = str(parsed.get('quote', '')).strip()
            if quote and quote not in transcript:
                pulse_logger.log("🎙️ Chair-path quote not verbatim in transcript — no_signal", level="WARNING")
                return 'no_signal', 0.5, ''
            return label, conf, quote
        except Exception as e:
            pulse_logger.log(f"⚠️ Chair-path classification failed for {event_title}: {e} — no_signal", level="WARNING")
            return 'no_signal', 0.5, ''

    def auto_detect_speech_sentiment(self, event_title, speaker_type='Other'):
        """Query TheNewsAPI after speech starts, return (label, confidence, tier) tuple.
        tier is only meaningful for Presidential speeches; defaults to 'T2' for others."""
        api_key = os.environ.get('THENEWS_API_KEY', '')
        if not api_key:
            return None, 0.5, 'T2'
        try:
            url = "https://api.thenewsapi.com/v1/news/all"
            params = {
                'api_token': api_key,
                'search': event_title,
                'language': 'en',
                'limit': 10,
                'published_after': (datetime.now(pytz.utc) - timedelta(hours=3)).strftime('%Y-%m-%dT%H:%M:%S')
            }
            response = fetch_with_retry(url, params=params, timeout=10)
            articles = response.json().get('data', [])
            if not articles:
                # No usable rate-policy signal found — NOT a neutral speech.
                # Callers must not save this as an actual; the event stays
                # result 'speech' and is skipped in scoring.
                return 'no_signal', 0.5, 'T2'

            bearish_keywords = ['hawkish', 'hike', 'tighten', 'inflation concern', 'higher for longer', 'no cuts', 'tariff', 'restrictive']
            bullish_keywords = ['dovish', 'cut', 'ease', 'pivot', 'supportive', 'pause', 'accommodative', 'rate cut']

            bearish_count = 0
            bullish_count = 0
            for article in articles:
                text = (article.get('title', '') + ' ' + article.get('description', '')).lower()
                if any(kw in text for kw in bearish_keywords):
                    bearish_count += 1
                if any(kw in text for kw in bullish_keywords):
                    bullish_count += 1

            total = bearish_count + bullish_count
            confidence = max(bearish_count, bullish_count) / total if total > 0 else 0.5

            if bearish_count > bullish_count:
                sentiment = 'bearish'
            elif bullish_count > bearish_count:
                sentiment = 'bullish'
            else:
                # No rate-policy keywords, or a tie: no signal found, not
                # a neutral verdict on the speech itself.
                sentiment = 'no_signal'

            tier = 'T2'
            if speaker_type == 'Presidential':
                tier = self._haiku_presidential_tier(event_title, articles)

            return sentiment, confidence, tier
        except Exception as e:
            pulse_logger.log(f"⚠️ Speech auto-detect lookup_error for {event_title}: {e}", level="WARNING")
            return 'no_signal', 0.5, 'T2'

    def _haiku_presidential_tier(self, event_title, articles):
        """Classify a Presidential speech by market-impact tier via Haiku.
        Returns 'T1', 'T2', or 'T3'. Defaults to 'T2' on any failure."""
        if not articles:
            return 'T2'
        try:
            article_texts = '\n'.join(
                f"- {a.get('title', '')} {a.get('description', '')}"
                for a in articles[:8]
            ).strip()
            prompt = (
                f"A US Presidential speech titled '{event_title}' just occurred. "
                f"Here are recent news article headlines and descriptions about it:\n\n"
                f"{article_texts}\n\n"
                "Classify the speech's market impact as exactly one of:\n"
                "T1 — Major impact: new tariffs, trade war escalation, significant sanctions, "
                "Fed policy commentary, declarations of economic emergency, or any announcement "
                "that directly and materially moves equity markets.\n"
                "T2 — Notable: policy updates without major new measures, diplomatic developments, "
                "general economic commentary, or statements that may influence but do not shock markets.\n"
                "T3 — Routine: ceremonial appearances, non-economic topics, congratulatory remarks, "
                "or any speech with negligible direct market relevance.\n\n"
                "Respond with ONLY the label: T1, T2, or T3"
            )
            client = anthropic.Anthropic()
            response = client.messages.create(
                model='claude-haiku-5-5',
                max_tokens=8,
                thinking={"type": "disabled"},  # thinking is on by default and ate the 8 tokens
                messages=[{'role': 'user', 'content': prompt}]
            )
            # Thinking-first models put a ThinkingBlock (no .text) ahead of
            # the text block; join only text blocks ('' -> default T2 below).
            text = ''.join(
                getattr(b, 'text', '') or '' for b in (getattr(response, 'content', None) or [])
                if getattr(b, 'type', None) == 'text'
            )
            tier = text.strip().upper()
            if tier not in ('T1', 'T2', 'T3'):
                pulse_logger.log(f"⚠️ Haiku returned unexpected presidential tier '{tier}' — defaulting to T2", level="WARNING")
                return 'T2'
            pulse_logger.log(f"🎙️ Presidential speech tier (Haiku): {tier} — {event_title}")
            return tier
        except Exception as e:
            pulse_logger.log(f"⚠️ Presidential tier classification failed: {e} — defaulting to T2", level="WARNING")
            return 'T2'

    def _magnitude_score(self, event, direction):
        """Return magnitude-weighted score for a numerical beat/miss event.

        Event name is read from event['title'] — the key used throughout fetch().
        Relative deviation = abs(actual - forecast) / abs(forecast).
        Bands: ≤20% → ±0.40 | 21–50% → ±0.63 | >50% → ±0.88
        When the event title is in POLARITY, sign = POLARITY[title] × sign(surprise).
        Falls back to the market_impact direction for unrecognised events (with warning).
        Falls back to flat direction if forecast is zero or values can't be parsed.
        """
        if direction == 0.0:
            return 0.0
        title = event.get('title', '')
        # Manually-calibrated tiers (not forecast-relative-deviation, not a
        # historical-sigma calculation — see feasibility check: ~11 known
        # annual points, non-stationary, too thin to trust a stdev on).
        # Cutoffs sit in the two largest gaps in the actual historical
        # distribution (187K→489K and 598K→861K). Base magnitudes mirror
        # the standard 0.40/0.63/0.88 bands, reduced 0.4x — a revision
        # restates history rather than signaling new momentum, so it
        # shouldn't move the pillar as hard as a genuine forecast surprise.
        if title == 'Preliminary Benchmark Payrolls Revision':
            actual_str = event.get('actual', '')
            try:
                actual_val = float(str(actual_str).replace('%', '').replace('K', '').replace('M', '')
                                    .replace('B', '').replace('T', '').strip())
            except (ValueError, TypeError):
                return direction
            abs_val = abs(actual_val)
            magnitude = 0.35 if abs_val > 700 else 0.25 if abs_val > 200 else 0.16
            sign = 1 if actual_val > 0 else (-1 if actual_val < 0 else 0)
            return magnitude * sign
        forecast_str = event.get('forecast', '')
        actual_str = event.get('actual', '')
        if not forecast_str or forecast_str in ('N/A', ''):
            return direction
        try:
            def _parse(s):
                return float(str(s).replace('%', '').replace('K', '').replace('M', '')
                             .replace('B', '').replace('T', '').strip())
            actual_val = _parse(actual_str)
            forecast_val = _parse(forecast_str)
        except (ValueError, TypeError):
            return direction
        if forecast_val == 0:
            return direction  # avoid division by zero
        rel_dev = abs(actual_val - forecast_val) / abs(forecast_val)
        magnitude = 0.88 if rel_dev > 0.50 else 0.63 if rel_dev > 0.20 else 0.40
        title = event.get('title', '')
        if title in self.POLARITY:
            sign_surprise = 1 if actual_val > forecast_val else (-1 if actual_val < forecast_val else 0)
            return magnitude * self.POLARITY[title] * sign_surprise
        pulse_logger.log(f"⚠️ EC scoring: '{title}' not in POLARITY map — using market_impact direction", level="WARNING")
        return magnitude if direction > 0 else -magnitude

    def _rate_decision_score(self, event):
        """Independently re-derive the locked score from the event's own
        actual/priced_action fields — same pattern as the Preliminary
        Benchmark Payrolls Revision special case in _magnitude_score() above
        (classification and scoring are two independent re-derivations from
        raw fields, not one value threaded through). Returns 0.0 when
        Priced Action hasn't been entered yet — nothing to score against."""
        action_bps = self._parse_rate_bps(event.get('actual'))
        priced_bps = self._parse_rate_bps(event.get('priced_action'))
        if action_bps is None or priced_bps is None:
            return 0.0
        entry = self.RATE_SURPRISE_TABLE.get((action_bps, priced_bps))
        if entry is not None:
            return entry[0]
        diff = action_bps - priced_bps
        if diff == 0:
            return 0.0
        # Outside the locked table — sign-only fallback, flat magnitude
        # matching the smallest locked surprise size rather than guessing
        # a bigger one.
        return 0.55 if diff < 0 else -0.55

    def _sep_score(self, event):
        """Independently re-derive the SEP path score from the event's own
        actual field (next-year median) vs the prior SEP's same-year median
        (_sep_baseline; 0.0 when none is on file). 0.25 per 25bp step, capped
        at 2 steps (±0.50):
        +50bp = -0.50, +25bp = -0.25, -25bp = +0.25. Higher median (more
        hikes priced) = bearish; lower = bullish. Symmetric and regime-
        agnostic — the same rule scores a hiking, cutting, or pausing
        path, and the rate decision itself stays separately neutral when
        fully priced."""
        try:
            median = float(str(event.get('actual', '')).replace('%', '').strip())
        except (ValueError, TypeError):
            return 0.0
        baseline = self._sep_baseline(event.get('event_date', ''))
        if baseline is None:
            return 0.0
        delta = round((median - baseline) * 10)  # tenths from baseline
        if abs(delta) <= 1:
            return 0.0
        steps = min(self.SEP_PATH_MAX_STEPS, max(1, round(abs(delta) / 2.5)))
        magnitude = steps * self.SEP_PATH_STEP_SCORE
        return -magnitude if delta > 0 else magnitude

    def _count_red_folder_days(self, events):
        """Count calendar days with at least one high-impact event (excluding
        SCORING_EXCLUSIONS), PLUS one independent count for each occurrence of
        an INDEPENDENT_RED_FOLDER_EVENTS title — these never day-dedupe with
        each other or with unrelated events, and count regardless of their own
        impact tag (see INDEPENDENT_RED_FOLDER_EVENTS for why).

        Canonical implementation — also used by recommendation.py's Prop Firm
        quiet/standard week determination, so both paths stay in sync instead
        of maintaining independent copies that can silently drift apart."""
        red_days = {}  # day -> [event titles], for diagnostic logging
        independent_count = 0
        independent_detail = []
        for e in events:
            title = e.get('title', '')
            if title in self.SCORING_EXCLUSIONS:
                continue
            if title in self.INDEPENDENT_RED_FOLDER_EVENTS:
                independent_count += 1
                independent_detail.append(title)
                continue
            if e.get('impact', '').lower() == 'high':
                time_est = e.get('time_est', '')
                day = time_est.split(',')[0] if ',' in time_est else time_est[:10]
                if day:
                    red_days.setdefault(day, []).append(title or '(untitled)')
        if red_days:
            detail = '; '.join(
                f"{day}: {', '.join(titles)}" for day, titles in sorted(red_days.items())
            )
            pulse_logger.log(f"🔍 Red folder day breakdown — {detail}")
        if independent_detail:
            pulse_logger.log(f"🔍 Independent red-folder events — {', '.join(independent_detail)}")
        return len(red_days) + independent_count

    def calculate_score(self, events):
        if not events:
            return 0.0
        score = 0.0
        count = 0
        fed_total = 0.0
        flat_map = {'bullish': 1.0, 'bearish': -1.0, 'neutral': 0.0}
        for event in events:
            # Watch-only events — show in dashboard but do not score.
            # One exception: a no-number Fed event read as a surprise casts
            # its own capped, expiring vote (utils/fed_auto.py).
            if event.get('title') in self.SCORING_EXCLUSIONS:
                vote = fed_auto.vote_for(event, events, datetime.now(self.timezone),
                                         self.timezone, self.SCORING_EXCLUSIONS)
                event.pop('fed_vote', None)
                if vote is not None:
                    # Added on top of the average, not into it: averaged in,
                    # a small bearish vote would make a bearish week milder.
                    fed_total += vote
                    event['fed_vote'] = vote
                continue
            # Skip pending and unknown
            if event.get('result') in ['pending', 'unknown', 'speech']:
                continue
            # Skip neutral speech — no new info, nothing changed
            if event.get('is_speech') and event.get('market_impact') == 'neutral':
                continue
            result = event.get('result', '')
            market_impact = event.get('market_impact', 'neutral')
            if result not in ['beat', 'miss', 'inline', 'improved', 'declined', 'unchanged', 'bearish', 'bullish', 'rate_surprise', 'sep_surprise']:
                continue
            if market_impact not in flat_map:
                continue
            direction = flat_map[market_impact]
            # Magnitude-weighted scoring for numerical events with actual vs forecast.
            # 'improved'/'declined'/'unchanged' compare against previous (no forecast) — flat.
            # Speech events: cap × direction × confidence (Other: flat cap, no confidence scaling).
            # Rate decision events (Federal Funds Rate) and FOMC Economic Projections
            # (SEP): checked FIRST, ahead of the generic beat/miss/inline dispatch,
            # since their 'inline' result (fully-priced / within-neutral-band outcome)
            # must route to their own locked table/bands, not _magnitude_score().
            if event.get('title') == 'FOMC Economic Projections':
                evt_score = self._sep_score(event)
            elif event.get('title') in self.RATE_DECISION_EVENTS:
                evt_score = self._rate_decision_score(event)
            elif result in ('beat', 'miss', 'inline'):
                evt_score = self._magnitude_score(event, direction)
            elif event.get('is_speech'):
                speaker_type = event.get('speaker_type', 'Other')
                if speaker_type == 'Fed Chair':
                    # One-time elevated cap for the 2026-08-28 Jackson Hole keynote
                    # (Warsh's first address as Chair). Keyed to the EVENT'S OWN date
                    # field — not the clock at scoring time — so it applies to exactly
                    # this one event and expires naturally: no future event carries
                    # this event_date, so every subsequent Fed Chair speech (including
                    # future Jackson Holes) reverts to 0.55 with no manual unset step.
                    cap = 0.70 if event.get('event_date') == '2026-08-28' else 0.55
                    confidence = event.get('confidence', 0.75)
                    evt_score = cap * direction * confidence
                elif speaker_type == 'Presidential':
                    _tier = event.get('speech_tier', 'T2')
                    cap = 0.55 if _tier == 'T1' else 0.10 if _tier == 'T3' else 0.25
                    confidence = event.get('confidence', 0.75)
                    evt_score = cap * direction * confidence
                else:
                    evt_score = 0.25 * direction
            else:
                evt_score = direction
            score += evt_score
            count += 1
            event['evt_score'] = round(evt_score, 4)
            # SEP/dots + press conference tone — a second, separate, capped signal.
            # Never combined into evt_score above: it contributes its own independent
            # term to the pillar average, exactly the way a distinct calendar event
            # would, so it can never dominate or distort the rate-decision's own number.
            dots = event.get('dots_signal')
            if event.get('title') in self.RATE_DECISION_EVENTS and dots not in (None, ''):
                try:
                    cap = self.DOTS_SIGNAL_CAP
                    dots_score = max(-cap, min(cap, float(dots)))
                    score += dots_score
                    count += 1
                    event['dots_evt_score'] = round(dots_score, 4)
                except (ValueError, TypeError):
                    pulse_logger.log(
                        f"⚠️ Invalid dots_signal value for '{event.get('title')}': {dots!r}",
                        level="WARNING"
                    )
        return round(max(-1.0, min(1.0, score / max(count, 1) + fed_total)), 2)

    def apply_previous_overrides(self, events):
        """Attach display-only Previous corrections (see
        utils/previous_override.py). Never raises: a failure here must not
        take the pillar down, and nothing here feeds scoring."""
        try:
            overrides = manual_input_pipeline.get_previous_overrides()
            events, expired = merge_previous_overrides(events, overrides)
            if expired:
                manual_input_pipeline.drop_previous_overrides(expired)
                for key in expired:
                    pulse_logger.log(f"↺ Previous override dropped — feed value changed | {key}")
        except Exception as e:
            pulse_logger.log(f"⚠️ Previous override merge failed: {e}", level="WARNING")
        return events

    def _fed_page_text(self, url):
        """Article text of an official federalreserve.gov page, or None."""
        try:
            resp = fetch_with_retry(url, headers=self.headers, timeout=20)
            if resp.status_code != 200:
                pulse_logger.log(f"🏛️ Fed auto: HTTP {resp.status_code} | {url}")
                return None
            from bs4 import BeautifulSoup
            soup = BeautifulSoup(resp.content, 'html.parser')
            article = soup.find(id='article') or soup
            return article.get_text(' ', strip=True) or None
        except Exception as e:
            pulse_logger.log(f"⚠️ Fed auto: fetch failed | {url} | {e}", level="WARNING")
            return None

    def _fed_ask(self, prompt, max_tokens):
        try:
            response = anthropic.Anthropic().messages.create(
                model=fed_auto.MODEL, max_tokens=max_tokens,
                thinking={"type": "disabled"},
                messages=[{"role": "user", "content": prompt}])
            return ''.join(b.text for b in response.content if getattr(b, 'type', '') == 'text').strip() or None
        except Exception as e:
            pulse_logger.log(f"⚠️ Fed auto: Haiku call failed | {e}", level="WARNING")
            return None

    def run_fed_auto(self, events):
        """Auto baseline / verdict for no-number Fed events. Never raises."""
        try:
            from pipelines.probability_calendar import FOMC_DECISION_DATES
            fed_auto.run(
                events, datetime.now(self.timezone), self.timezone,
                get_reads=manual_input_pipeline.get_fed_reads,
                save_read=manual_input_pipeline.save_fed_read,
                fetch_text=self._fed_page_text,
                fetch_presser=lambda d: self._official_chair_text(
                    {'title': 'FOMC Press Conference', 'event_date': d})[0],
                ask=self._fed_ask, sep_medians=self.SEP_FFR_MEDIANS,
                decision_dates=FOMC_DECISION_DATES, log=pulse_logger.log)
        except Exception as e:
            pulse_logger.log(f"⚠️ Fed auto failed: {e}", level="WARNING")

    def apply_fed_reads(self, events):
        """Attach expected-vs-surprise reads to no-number Fed events (see
        utils/fed_read.py). Never raises. calculate_score() counts one only
        when its tag is a bullish/bearish surprise (utils/fed_auto.py)."""
        try:
            events = merge_fed_reads(events, manual_input_pipeline.get_fed_reads(), self.timezone)
        except Exception as e:
            pulse_logger.log(f"⚠️ Fed read merge failed: {e}", level="WARNING")
        return events

    def _log_previous_changes(self, events):
        """Log every change in the feed's Previous between refreshes, so a
        revision's arrival time (or the feed lagging it) is on record."""
        try:
            cached = cache.load(self.cache_key) or {}
            old = {(e.get('title'), e.get('event_date', '')): e.get('previous')
                   for e in ((cached.get('data') or {}).get('events') or [])}
            for e in events:
                k = (e.get('title'), e.get('event_date', ''))
                if k in old and old[k] != e.get('previous'):
                    pulse_logger.log(
                        f"📝 EC previous changed | {k[0]} | {k[1]} | {old[k]} → {e.get('previous')}")
        except Exception as ex:
            pulse_logger.log(f"⚠️ Previous change log failed: {ex}", level="WARNING")

    def apply_manual_inputs(self, events):
        manual_inputs = manual_input_pipeline.get_inputs()
        for event in events:
            title = event['title']
            if title == 'FOMC Statement':
                # Informational-only companion to Federal Funds Rate — never
                # accepts manual data, even a stale pre-rework legacy entry
                # sitting in /data/permanent_manual_inputs.json from before
                # this event was excluded. Stays pinned to fetch()'s fixed
                # informational state.
                continue
            if is_fed_read_event(title):
                # No-number Fed event (utils/fed_read.py): takes a written,
                # display-only read, never an actual. A stray numeric entry
                # from before this change is ignored, so the card can't show it.
                continue
            key = manual_input_pipeline.make_key(title, event.get('event_date', ''))
            # Lookup order: 1) exact compound key, 2) bare title legacy fallback.
            # Tier-3 title-prefix wildcard removed — caused cross-date contamination
            # when the same event title appeared on multiple days in the same week.
            manual = manual_inputs.get(key) or manual_inputs.get(title)
            if (manual and event.get('is_speech') and manual.get('actual') == 'neutral'
                    and manual.get('confidence', 0.75) == 0.5):
                # Stored auto-detect neutral (the old default): the detector
                # found no rate-policy signal, which is 'no_signal', not a
                # verdict. A human manual neutral carries confidence 0.75
                # and is kept. Ignore the auto one so it is never re-applied.
                pulse_logger.log(f"🎙️ Ignoring stored auto-neutral for speech: {title} — no signal, not tagged")
                manual = None
            if manual:
                event['actual'] = manual['actual']
                event['story_url'] = manual.get('story_url')
                event['story_context'] = manual.get('story_context')
                event['confidence'] = manual.get('confidence', 0.75)
                if title in self.RATE_DECISION_EVENTS:
                    event['priced_action'] = manual.get('priced_action')
                    event['dots_signal'] = manual.get('dots_signal')
                result, market_impact, reason = self.get_market_implication(
                    event['title'], manual['actual'], event['forecast'], event['previous'],
                    priced_action=manual.get('priced_action'),
                    event_date=event.get('event_date', '')
                )
                event['result'] = result
                event['market_impact'] = market_impact
                event['reason'] = reason
            elif event.get('is_speech') and event.get('actual') not in ('Pending', '', None):
                # No current manual input — reset stale speech event to default state.
                # Handles the case where a manual input was deleted but the EC pipeline
                # cache still holds the old result/market_impact/evt_score.
                event['actual'] = 'Pending'
                event['result'] = 'speech'
                event['market_impact'] = 'unknown'
                event['reason'] = f"{title} — No data to parse. Market will reprice on tone. No trade 30 minutes before."
                event.pop('evt_score', None)
                event.pop('confidence', None)
                event.pop('story_url', None)
                event.pop('story_context', None)
        return events

    def fetch(self):
        try:
            response = fetch_with_retry(self.url, headers=self.headers, timeout=10)

            if response.status_code == 429:
                pulse_logger.log("⚠️ Forex Factory rate limited — using cached data", level="WARNING")
                cached = cache.load(self.cache_key)
                if cached:
                    cached['data']['events'] = self.apply_manual_inputs(cached['data'].get('events', []))
                    cached['data']['status'] = 'stale'
                    return cached['data']
                return {
                    'pillar': 'economic_calendar',
                    'timestamp': datetime.now(self.timezone).isoformat(),
                    'events': [],
                    'pillar_score': 0,
                    'warnings': ['⚠️ Economic calendar temporarily unavailable — rate limited'],
                    'status': 'stale'
                }

            if not response.text.strip():
                raise ValueError("Empty response from Forex Factory")

            blocklist = self._load_blocklist()

            raw_events = response.json()
            events = []
            date_strs = {}
            ff_keys = set()
            for event in raw_events:
                if not self.is_market_moving(event):
                    continue
                title = event.get('title', '')
                forecast = event.get('forecast', '')
                previous = event.get('previous', '')
                date_str = event.get('date', '')
                time_est = self.convert_to_est(date_str)
                bl_key = self._blocklist_key(title, time_est)
                ff_keys.add(bl_key)
                if bl_key in blocklist and not bl_key.startswith('__'):
                    pulse_logger.log(f"🚫 EC blocklist: skipping '{title}'")
                    continue
                event_date = date_str[:10] if date_str else ''
                event_row = {
                    'title': title,
                    'time_est': time_est,
                    'event_date': event_date,
                    'forecast': forecast or 'N/A',
                    'previous': previous or 'N/A',
                    'actual': 'Pending',
                    'impact': event.get('impact', ''),
                    'result': 'pending',
                    'market_impact': 'unknown',
                    'reason': self._event_definition(title) or f'{title} not yet released'
                }
                if self.is_speech_event(event_row['title']):
                    event_row['is_speech'] = True
                    event_row['speaker_type'] = self._classify_speaker(title)
                    event_row['result'] = 'speech'
                    event_row['market_impact'] = 'unknown'
                    event_row['reason'] = f"{event_row['title']} — No data to parse. Market will reprice on tone. No trade 30 minutes before."
                    date_strs[title] = date_str
                else:
                    event_row['is_speech'] = False

                # FOMC Statement: informational-only companion to Federal Funds
                # Rate (see RATE_DECISION_EVENTS) — fixed state so no entry form
                # (old or new) ever renders for it. Placed after the is_speech
                # branch so it always wins regardless of is_speech_event()'s own
                # verdict for this title (which is already explicitly False today).
                if title == 'FOMC Statement':
                    event_row['result'] = 'excluded'
                    event_row['market_impact'] = 'unknown'
                    event_row['actual'] = 'N/A'
                    event_row['reason'] = (
                        f'{title} — No data to parse. Action vs Priced Action is '
                        f'scored on Federal Funds Rate instead — see that event.'
                    )

                events.append(event_row)

            # Self-clean: drop blocklist entries FF no longer serves
            if blocklist:
                stale = [k for k in blocklist if k not in ff_keys and not k.startswith('__')]
                if stale:
                    for k in stale:
                        del blocklist[k]
                    self._save_blocklist(blocklist)
                    pulse_logger.log(f"🧹 EC blocklist self-cleaned: {stale}")

            # Apply saved manual inputs before speech detection so actual reflects prior tags
            events = self.apply_manual_inputs(events)

            today_str = datetime.now(self.timezone).strftime('%Y-%m-%d')
            for event_row in events:
                if not event_row.get('is_speech'):
                    continue
                if event_row.get('event_date', '') != today_str:
                    continue
                date_str = date_strs.get(event_row['title'], '')
                if date_str:
                    try:
                        speech_dt = datetime.fromisoformat(date_str.replace('Z', '+00:00'))
                        if speech_dt.tzinfo is None:
                            speech_dt = pytz.utc.localize(speech_dt)
                        else:
                            speech_dt = speech_dt.astimezone(pytz.utc)
                        trigger_time = speech_dt + timedelta(minutes=30)
                        now_utc = datetime.now(pytz.utc)

                        if now_utc >= trigger_time:
                            all_inputs = manual_input_pipeline.get_inputs()
                            t = event_row['title']
                            today_key = manual_input_pipeline.make_key(t, event_row.get('event_date', ''))
                            existing = all_inputs.get(today_key) or all_inputs.get(t)
                            if (t, event_row.get('event_date', '')) in self._speech_no_signal_seen:
                                existing = True  # already checked: no signal, don't re-run
                            if not existing:
                                speaker_type_local = event_row.get('speaker_type', 'Other')
                                if speaker_type_local == 'Fed Chair':
                                    # Fed Chair events are scored from the
                                    # Chair's own published words, never from
                                    # press coverage. Try the official text
                                    # each cycle from +30 min until the
                                    # deadline (next trading day 07:00 ET);
                                    # until it lands the board shows awaiting
                                    # and the event is UNSCORED — no
                                    # provisional coverage tag, so no number
                                    # Pierre has seen can later flip.
                                    deadline = self._chair_text_deadline(event_row.get('event_date', ''))
                                    if deadline is not None and datetime.now(self.timezone) > deadline:
                                        self._speech_no_signal_seen.add((t, event_row.get('event_date', '')))
                                        pulse_logger.log(f"🎙️ Official text unavailable by deadline for: {event_row['title']} — not tagged")
                                    else:
                                        event_row['reason'] = (
                                            f"{event_row['title']} — Fed Chair remarks: awaiting official text. "
                                            "Scored from the Chair's own published words when they land."
                                        )
                                        text, src = self._official_chair_text(event_row)
                                        if text is None:
                                            pulse_logger.log(f"🎙️ Awaiting official text for: {event_row['title']} ({src})")
                                        else:
                                            # SEP context (already scored, never
                                            # re-scored): the projections event's
                                            # actual, best effort from the cache.
                                            sep_ctx = ''
                                            try:
                                                _cached = cache.load('economic_calendar') or {}
                                                for _ev in ((_cached.get('data') or {}).get('events') or []):
                                                    if _ev.get('title') == 'FOMC Economic Projections' and _ev.get('actual') not in (None, '', 'Pending', 'N/A'):
                                                        sep_ctx = f"next-year median {_ev.get('actual')}%"
                                                        break
                                            except Exception:
                                                sep_ctx = ''
                                            label, conf, quote = self._haiku_chair_path(
                                                event_row['title'], text, sep_context=sep_ctx)
                                            if label == 'no_signal':
                                                self._speech_no_signal_seen.add((t, event_row.get('event_date', '')))
                                                pulse_logger.log(f"🎙️ Chair's words add nothing beyond the dots for: {event_row['title']} — not tagged")
                                            else:
                                                manual_input_pipeline.save_actual(event_row['title'], label, None, event_date=event_row.get('event_date', ''), confidence=conf)
                                                pulse_logger.log(
                                                    f"✅ Chair-path tag {event_row['title']}: {label} (confidence: {conf:.2f}) | "
                                                    f"source: {src} | quote: {quote[:120]}")
                                else:
                                    pulse_logger.log(f"🎙️ Auto-detecting speech sentiment for: {event_row['title']}")
                                    sentiment, conf, tier = self.auto_detect_speech_sentiment(
                                        event_row['title'], speaker_type=speaker_type_local
                                    )
                                    if sentiment == 'no_signal':
                                        self._speech_no_signal_seen.add((t, event_row.get('event_date', '')))
                                        pulse_logger.log(f"🎙️ No rate-policy signal for: {event_row['title']} — not tagged, judged by Geo")
                                    elif sentiment:
                                        manual_input_pipeline.save_actual(event_row['title'], sentiment, None, event_date=event_row.get('event_date', ''), confidence=conf)
                                        pulse_logger.log(f"✅ Auto-tagged {event_row['title']} as {sentiment} (confidence: {conf:.2f})")
                                        if speaker_type_local == 'Presidential' and tier:
                                            event_row['speech_tier'] = tier
                    except Exception as e:
                        pulse_logger.log(f"⚠️ Speech trigger check failed: {e}", level="WARNING")

            events = self.apply_manual_inputs(events)
            events = self.apply_previous_overrides(events)
            self.run_fed_auto(events)
            events = self.apply_fed_reads(events)
            score = self.calculate_score(events)
            warnings = []

            # Weak EC Mode — dampen score when the week has ≤1 meaningful red folder day
            red_folder_days = self._count_red_folder_days(events)
            weak_ec_week = red_folder_days <= 1
            if weak_ec_week:
                score = round(score * 0.5, 2)

            for e in events:
                if e.get('fed_read_event') and e.get('fed_read'):
                    without = [{k: v for k, v in x.items() if k != 'fed_read'} for x in events]
                    base = self.calculate_score(without)
                    if weak_ec_week:
                        base = round(base * 0.5, 2)
                    pulse_logger.log(
                        f"🏛️ Fed auto: {'vote=' + str(e['fed_vote']) if 'fed_vote' in e else 'no vote'} | "
                        f"EC without={base} with={score} | {e.get('title')}")

            result_data = {
                'pillar': 'economic_calendar',
                'timestamp': datetime.now(self.timezone).isoformat(),
                'events': events,
                'pillar_score': score,
                'weak_ec_week': weak_ec_week,
                'red_folder_days': red_folder_days,
                'warnings': warnings,
                'status': 'live'
            }
            self._log_previous_changes(events)
            cache.save(self.cache_key, result_data)
            pulse_logger.log(f"✓ Economic Calendar updated | {len(events)} USD high/medium impact events | Score: {score}")
            return result_data

        except Exception as e:
            error_handler.handle(e, "Economic Calendar")
            cached = cache.load(self.cache_key)
            if cached:
                cached['data']['events'] = self.apply_manual_inputs(cached['data'].get('events', []))
                cached['data']['status'] = 'stale'
                return cached['data']
            return {
                'pillar': 'economic_calendar',
                'timestamp': datetime.now(self.timezone).isoformat(),
                'events': [],
                'pillar_score': 0,
                'warnings': [],
                'status': 'unavailable'
            }

economic_calendar_pipeline = EconomicCalendarPipeline()
