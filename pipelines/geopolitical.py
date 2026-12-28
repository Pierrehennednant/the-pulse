import hashlib
import json
import os
import re
import threading
import time
import requests
import concurrent.futures
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo
from dateutil import parser as dateutil_parser
import pytz
import anthropic
from transformers import pipeline as hf_pipeline
from config import TIMEZONE, SENTIMENT_MODEL, THENEWS_API_KEY
from utils.file_lock import atomic_write_json
from utils.retry import fetch_with_retry
from utils.cache import cache
from utils.logger import pulse_logger
from utils.error_handler import error_handler

MAX_ARTICLE_AGE_HOURS = 48


# ── Geo event memory (7-day echo guard) + 14-day after-action cap ─────────
# Deterministic, code-side overrides applied AFTER Haiku proposes kind/tier
# and BEFORE anything persists kind (gemini_classifications.json,
# pinned_stories.json) or scores it (calculate_score()). Not a second
# classifier: no model call, just a small explicit normalizer that turns an
# article into an event key (actor|action|object|time_bucket) plus an
# event-date resolver. See GeopoliticalPipeline._apply_event_rules().
GEO_EVENT_MEMORY_FILE = "/data/geo_event_memory.json"
EVENT_MEMORY_TTL_DAYS = 7
AGE_CAP_DAYS = 14
EVENT_MAX_IDENTITIES = 25
_EVENT_TZ = pytz.timezone(TIMEZONE)

# Article display time ("Oct 10, 02:00 PM EDT") is New York wall time. The
# label is EDT/EST by date; strings stored before this fix always say "EST"
# (even in daylight time) and are read back as NY wall time on that date too.
_NY_TZ = ZoneInfo('America/New_York')
_ET_LABEL_RE = re.compile(r'\s*\b(?:EST|EDT|ET)\s*$')


def _first_text(response):
    """Joined text of the response's text content blocks, or '' if none.
    Models that return a thinking block first (claude-haiku-5-5) put a
    ThinkingBlock (no .text attribute) ahead of the text block, so indexing
    the first block's .text raised "'ThinkingBlock' object has no attribute
    'text'". Callers treat '' exactly like the empty/bad response they
    already handle."""
    blocks = getattr(response, 'content', None) or []
    return ''.join(
        getattr(b, 'text', '') or '' for b in blocks
        if getattr(b, 'type', None) == 'text'
    )


def _parse_divergence_reply(text):
    """'diverged' / 'unchanged' from a one-word Haiku reply, tolerant of case,
    punctuation and extra words ("Unchanged.", "**DIVERGED**"); None when
    neither or both tokens appear (unparseable)."""
    words = set(re.findall(r'[A-Z]+', (text or '').upper()))
    d, u = 'DIVERGED' in words, 'UNCHANGED' in words
    if d == u:
        return None
    return 'diverged' if d else 'unchanged'


def _et_display(dt):
    """Aware datetime -> 'Mon DD, HH:MM AM EDT|EST' in New York time."""
    local = dt.astimezone(_NY_TZ)
    return local.strftime('%b %d, %I:%M %p ') + local.tzname()


def _parse_article_ts(ts):
    """Article timestamp (ISO, or ET display string) -> datetime. ET display
    strings (EST/EDT/ET label, incl. legacy 'EST' written during EDT) are
    New York wall time on their own date (zoneinfo picks EDT/EST; ambiguous
    fall-back hour: the label picks the occurrence, else the first/EDT one). Anything else parses exactly as
    before (dateutil, EST/EDT map). May return a naive datetime for unlabeled
    strings, as before; raises on garbage, as before."""
    m = _ET_LABEL_RE.search(ts)
    if m:
        wall = dateutil_parser.parse(ts[:m.start()],
                                     default=datetime.now(_NY_TZ).replace(tzinfo=None, second=0, microsecond=0))
        if wall.tzinfo is None:
            # In the repeated fall-back hour a correct EDT/EST label picks the
            # occurrence; otherwise (legacy 'EST' in summer, 'ET') the zone decides.
            label = m.group(0).strip()
            for fold in (0, 1):
                cand = wall.replace(tzinfo=_NY_TZ, fold=fold)
                if cand.tzname() == label:
                    return cand
            return wall.replace(tzinfo=_NY_TZ)
    return dateutil_parser.parse(ts, default=datetime.now(timezone.utc),
                                 tzinfos={"EST": -18000, "EDT": -14400})

_EVENT_OUTLETS = (
    'bloomberg news', 'bloomberg', 'cnbc', 'reuters', 'the associated press', 'associated press',
    'ap news', 'ap', 'the wall street journal', 'wall street journal', 'wsj', 'financial times', 'ft',
    'marketwatch', 'fox business', 'politico', 'axios', 'the hill', 'cbs news', 'nbc news',
    'abc news', 'the washington post', 'washington post', 'the new york times', 'new york times',
    'nyt', 'yahoo finance', 'cnn', 'bbc news', 'bbc',
)
_EVENT_OUTLET_ALT = '|'.join(re.escape(o) for o in sorted(_EVENT_OUTLETS, key=len, reverse=True))
# " - CNBC", " | Bloomberg", " — Reuters" (optionally ".com") at the very end of a headline.
_EVENT_OUTLET_SUFFIX_RE = re.compile(
    r'(?:\s+[-\u2013\u2014]\s+|\s*\|\s*)(?:' + _EVENT_OUTLET_ALT + r')(?:\.com)?\s*$', re.I)
_EVENT_OUTLET_WORD_RE = re.compile(r'\b(?:' + _EVENT_OUTLET_ALT + r')(?:\.com)?\b')
_EVENT_HEADLINE_PREFIX_RE = re.compile(
    r'^(?:live updates?|live|breaking|exclusive|update|analysis)\s*:\s*'
    r'|^(?:(?:mon|tues|wednes|thurs|fri|satur|sun)day|'
    r'(?:jan|feb|mar|apr|may|jun|jul|aug|sep|sept|oct|nov|dec)[a-z]*\.?\s+\d{1,2}(?:,\s*\d{4})?|'
    r'\d{4}-\d{2}-\d{2})\s*[:\-\u2013\u2014|]\s*')

# Obvious synonyms only (spec): exports/shipments, rescission/claw back/
# pocket rescission, intelligence warns/intelligence assessment.
_EVENT_SYNONYMS = (
    (r'\bdanish defen[cs]e intelligence service\b', 'ddis'),
    (r'\b(?:crude|oil) shipments?\b', lambda m: m.group(0).split()[0] + ' exports'),
    (r'\bshipments?\b', 'exports'),
    (r'\bexport(?:ed|ing)\b', 'exports'),
    (r'\bpocket rescissions?\b', 'rescission'),
    (r'\bclaw(?:s|ed|ing)?[\s-]?backs?\b', 'rescission'),
    (r'\brescissions?\b|\brescind(?:s|ed|ing)?\b', 'rescission'),
    (r'\bintelligence (?:agency |service |officials? )?(?:warns|warned|warning|warnings|says|said|assessment|assesses|assessed|reports?|estimates?)\b',
     'intelligence assessment'),
    (r'\bthreat assessment\b', 'intelligence assessment'),
    (r'\bwar-time\b|\bwar time\b', 'wartime'),
    (r'\bair ?strikes?\b', 'strike'),
)

# Canonical actor -> surface forms (applied to normalized, lowercased text;
# "U.S."/"US" are rewritten to united_states case-sensitively beforehand).
_EVENT_ACTORS = (
    ('us', r'united_states|\bamerican?s?\b|\bwhite house\b|\bpentagon\b|\btrump(?:\'s)?\b|\bomb\b|\bstate department\b'),
    ('saudi', r'\bsaudis?\b|\briyadh\b|\baramco\b'),
    ('iran', r'\biran(?:ian)?s?\b|\btehran\b|\birgc\b'),
    ('russia', r'\brussian?s?\b|\bkremlin\b|\bmoscow\b|\bputin\b'),
    ('ukraine', r'\bukrain(?:e|ian)s?\b|\bkyiv\b|\bzelensk(?:y|yy)\b'),
    ('china', r'\bchin(?:a|ese)\b|\bbeijing\b|\bxi jinping\b'),
    ('israel', r'\bisraeli?s?\b|\bidf\b|\bnetanyahu\b'),
    ('denmark', r'\bdenmark\b|\bdanish\b|\bddis\b'),
    ('nato', r'\bnato\b'),
    ('opec', r'\bopec\b'),
    ('cuba', r'\bcuban?s?\b|\bhavana\b'),
    ('venezuela', r'\bvenezuelan?s?\b|\bcaracas\b|\bmaduro\b'),
    ('kuwait', r'\bkuwait(?:i|is)?\b'),
    ('iraq', r'\biraqi?s?\b|\bbaghdad\b'),
    ('syria', r'\bsyrian?s?\b|\bdamascus\b'),
    ('lebanon', r'\blebanon\b|\blebanese\b|\bhezbollah\b'),
    ('yemen', r'\byemen(?:i)?\b|\bhouthis?\b'),
    ('qatar', r'\bqatar(?:i)?\b'),
    ('uae', r'\buae\b|\bemirat(?:es|i)\b'),
    ('taiwan', r'\btaiwan(?:ese)?\b'),
    ('north_korea', r'\bnorth korean?\b|\bpyongyang\b'),
    ('japan', r'\bjapan(?:ese)?\b'),
    ('india', r'\bindian?\b'),
    ('pakistan', r'\bpakistan(?:i)?\b'),
    ('eu', r'\beuropean union\b|\beu\b|\bbrussels\b'),
    ('uk', r'united_kingdom|\bbritain\b|\bbritish\b'),
    ('germany', r'\bgerman(?:y)?\b|\bberlin\b'),
    ('france', r'\bfrance\b|\bfrench\b|\bparis\b'),
    ('poland', r'\bpoland\b|\bpolish\b|\bwarsaw\b'),
    ('mexico', r'\bmexic(?:o|an)\b'),
    ('canada', r'\bcanad(?:a|ian)\b'),
    ('turkey', r'\bturkey\b|\bturkish\b|\bankara\b'),
)
_EVENT_ACTOR_RES = tuple((name, re.compile(pat)) for name, pat in _EVENT_ACTORS)
_EVENT_MONTHS = {'jan': 1, 'feb': 2, 'mar': 3, 'apr': 4, 'may': 5, 'jun': 6, 'jul': 7, 'aug': 8,
                 'sep': 9, 'oct': 10, 'nov': 11, 'dec': 12}
_EVENT_DATE_RE = re.compile(
    r'\b(jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|june?|july?|aug(?:ust)?|sept?(?:ember)?|'
    r'oct(?:ober)?|nov(?:ember)?|dec(?:ember)?)\.?\s+(\d{1,2})(?:st|nd|rd|th)?\b(?:,?\s+(\d{4})\b)?'
    r'|\b(\d{4})-(\d{2})-(\d{2})\b')
_EVENT_ACTION_NOUN_RE = re.compile(
    r'\b(?:strikes?|attacks?|bombings?|raids?|drones?|missiles?|killed|reports?|assessments?|orders?|deals?|'
    r'agreements?|announcements?|announced|rescission|invasion|incidents?|explosions?|shootings?|sanctions|'
    r'tariffs|memo|ceasefire|offensive|assault|ambush|ddis|signed|launched)\b')
_EVENT_DEADLINE_BEFORE_RE = re.compile(
    r'\b(?:by|until|till|through|thru|no later than|deadline(?: of)?|due(?: on| by)?|scheduled for|'
    r'expected (?:on|by)|slated for|starting|beginning|next)\s*(?:the\s+)?$')
_EVENT_WEEKDAYS = ('monday', 'tuesday', 'wednesday', 'thursday', 'friday', 'saturday', 'sunday')
_EVENT_WEEKDAY_RE = re.compile(r'\b(' + '|'.join(_EVENT_WEEKDAYS) + r')\b')
_EVENT_RELATIVE_OLD_RE = re.compile(
    r"\blast (?:spring|summer|fall|autumn|winter|year)'?s?\s+(?:[\w$.\-]+\s+){0,3}?"
    r"(?:strikes?|attacks?|bombing|raid|invasion|rescission|deal|agreement|order|memo|incident|shooting|explosion|crash)\b"
    r"|\b(?:\w+|\d+) (?:months?|years?) (?:after|since) (?:the|a|an|that) (?:[\w\-]+\s+){0,2}?"
    r"(?:strike|attack|bombing|raid|invasion|incident|shooting|explosion|crash)\b"
    r"|\b(?:investigation|probe|inquiry|review) into (?:last|the) (?:spring|summer|fall|autumn|winter|year)'?s?\s+"
    r"(?:[\w\-]+\s+){0,2}?(?:strike|attack|bombing|raid|incident)\b"
    r"|\banniversary of (?:the )?(?:[\w\-]+\s+){0,2}?(?:strike|attack|bombing|raid|invasion|war)\b")
_EVENT_WHEN_NOW = r'(?:today|tonight|overnight|this morning|this week|on (?:monday|tuesday|wednesday|thursday|friday|saturday|sunday))'
_EVENT_NEW_VERB = r'(?:launched|launches|struck|strikes|ordered|orders|signed|signs|announced|announces|imposed|imposes|deployed|deploys|fired|attacked|bombed)'
_EVENT_NEW_ACTION_RE = re.compile(
    r'\bnew (?:wave of |round of |series of )?(?:strikes?|attacks?|drone strikes?|missile strikes?|deployment orders?|'
    r'deployments?|orders?|sanctions|restrictions|tariffs|package|aid package|offensive|assault)\b'
    r'|\b' + _EVENT_WHEN_NOW + r'\b[^.;]{0,60}\b' + _EVENT_NEW_VERB + r'\b'
    r'|\b' + _EVENT_NEW_VERB + r'\b[^.;]{0,40}\b' + _EVENT_WHEN_NOW + r'\b'
    r'|\b(?:is|are) (?:now )?(?:canceling|cancelling|freezing|deploying|imposing|launching|striking|ordering|blocking|bombing)\b')
_EVENT_NOW_CUE_RE = re.compile(
    r'\b(?:today|tonight|overnight|this (?:week|morning|afternoon|evening|month)|yesterday|now|currently|latest|'
    r'new|breaking|just|announced|announces|says|said|warns|warned|reports?|reported|hits?|surged?|surges|'
    r'is|are|has|have|will|' + '|'.join(_EVENT_WEEKDAYS) + r')\b')
_EVENT_AMOUNT_RE = re.compile(r'\$\s?(\d+(?:\.\d+)?)\s?(trillion|billion|million|tn|bn|mn|t|b|m)\b')
_EVENT_STOPWORDS = frozenset((
    'the', 'a', 'an', 'of', 'to', 'in', 'on', 'for', 'and', 'or', 'as', 'at', 'by', 'with', 'from', 'is',
    'are', 'was', 'were', 'be', 'been', 'its', 'it', 'that', 'this', 'after', 'over', 'says', 'say', 'said',
    'amid', 'into', 'than', 'but', 'not', 'has', 'have', 'had', 'will', 'would', 'could', 'can', 'may',
    'his', 'her', 'their', 'our', 'we', 'he', 'she', 'they', 'sources', 'report', 'reports',
))
_EVENT_ABBREV_END_RE = re.compile(
    r'\b(?:jan|feb|mar|apr|jun|jul|aug|sep|sept|oct|nov|dec|mr|mrs|ms|dr|gen|sen|rep|gov|lt|col|st|no|vs|inc|corp|co|jr|sr|u\.s|u\.k)\.$',
    re.I)


def _event_headline_norm(headline):
    """Identity form of a headline: lowercase, outlet suffix stripped
    (" - CNBC", " | Bloomberg"), whitespace collapsed."""
    h = ' '.join((headline or '').split()).lower()
    prev = None
    while prev != h:
        prev = h
        h = _EVENT_OUTLET_SUFFIX_RE.sub('', h).strip()
    return h


def _event_norm_text(text):
    """Key-builder normalization: US forms -> united_states (case-sensitive,
    so the pronoun "us" never becomes an actor), lowercase, curly quotes
    flattened, outlet names stripped, obvious synonyms mapped."""
    t = text or ''
    t = re.sub(r'\bU\.S\.(?:A\.)?|\bUSA\b|\bUS\b', ' united_states ', t)
    t = re.sub(r'\bU\.K\.|\bUK\b', ' united_kingdom ', t)
    t = (t.replace('\u2019', "'").replace('\u2018', "'")
          .replace('\u201c', '"').replace('\u201d', '"'))
    t = t.lower()
    t = _EVENT_OUTLET_WORD_RE.sub(' ', t)
    for pat, rep in _EVENT_SYNONYMS:
        t = re.sub(pat, rep, t)
    return ' '.join(t.split())


def _event_first_sentence(text):
    """First sentence of a summary/description (abbreviation-aware, so
    "Sept. 24" or "Gen. Barnes" don't end it)."""
    text = ' '.join((text or '').split())
    if not text:
        return ''
    parts = re.split(r'(?<=[.!?;])\s+', text)
    out = parts[0]
    i = 1
    while i < len(parts) and _EVENT_ABBREV_END_RE.search(out):
        out = out + ' ' + parts[i]
        i += 1
    return out


def _event_published_date(date_str='', *timestamps):
    """Article publish date as an ET calendar date, or None."""
    ds = (date_str or '').strip()
    if re.match(r'^\d{4}-\d{2}-\d{2}$', ds):
        try:
            return datetime.strptime(ds, '%Y-%m-%d').date()
        except Exception:
            pass
    for ts in timestamps:
        ts = (ts or '').strip()
        if not ts:
            continue
        try:
            dt = _parse_article_ts(ts)
            # Display strings ("Sep 25, 01:43 PM EST") are already ET wall time.
            if re.search(r'\b(?:EST|EDT)\b', ts) or dt.tzinfo is None:
                return dt.date()
            return dt.astimezone(_EVENT_TZ).date()
        except Exception:
            continue
    return None


def _event_parse_iso(ts):
    try:
        dt = datetime.fromisoformat(str(ts).replace('Z', '+00:00'))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    except Exception:
        return None


def _event_resolve_md(month, day, year, ref):
    """Calendar date for a month/day (year optional, inferred as the
    occurrence nearest to `ref`, the article date)."""
    try:
        if year:
            return datetime(int(year), month, day).date()
        # Nearest plausible date to the article date: "starting Oct. 5" in a
        # Oct. 1 article is 2026-10-05 (a future start, which
        # _event_action_dates() then ignores), never 2025-10-05.
        cands = []
        for y in (ref.year - 1, ref.year, ref.year + 1):
            try:
                cands.append(datetime(y, month, day).date())
            except ValueError:
                continue
        return min(cands, key=lambda d: abs((d - ref).days)) if cands else None
    except Exception:
        return None


def _event_action_dates(text, ref):
    """Explicit calendar dates in `text` that read as an ACTION date: an
    action noun within ~50 chars, not a deadline ("by Sept. 25"), not in
    the future relative to the article. Returned in text order."""
    out = []
    for m in _EVENT_DATE_RE.finditer(text or ''):
        if m.group(1):
            d = _event_resolve_md(_EVENT_MONTHS[m.group(1)[:3]], int(m.group(2)), m.group(3), ref)
        else:
            try:
                d = datetime(int(m.group(4)), int(m.group(5)), int(m.group(6))).date()
            except Exception:
                d = None
        if d is None or d > ref + timedelta(days=1):
            continue
        if _EVENT_DEADLINE_BEFORE_RE.search(text[max(0, m.start() - 30):m.start()]):
            continue
        window = text[max(0, m.start() - 50):m.end() + 50]
        if not _EVENT_ACTION_NOUN_RE.search(window):
            continue
        out.append(d)
    return out


def _event_age_texts(ctx):
    """(subject, full) normalized texts for Rule B. Haiku's reason /
    tier_reasoning are commentary about the article, not the article, so
    they're excluded from event-date resolution."""
    subject = ' '.join([ctx.get('headline') or '',
                        _event_first_sentence(ctx.get('summary')),
                        _event_first_sentence(ctx.get('description'))])
    full = ' '.join([ctx.get('headline') or '', ctx.get('summary') or '', ctx.get('description') or ''])
    return _event_norm_text(subject), _event_norm_text(full)


def _event_has_new_action(full, ref, today, old_date=None):
    """Rule B exception: the article ALSO reports a new action now, dated
    within AGE_CAP_DAYS. A named general, leaked memo, survivors or "how
    the attack unfolded" match none of these."""
    for d in _event_action_dates(full, ref):
        if d != old_date and 0 <= (today - d).days <= AGE_CAP_DAYS:
            return True
    return bool(_EVENT_NEW_ACTION_RE.search(full))


def _event_resolve_age(ctx, today):
    """Rule B event-date resolution. Returns dict(status=old|recent|none,
    event_date=str, age_days=int|None, exception=bool)."""
    pub = ctx.get('published_date')
    ref = pub or today
    subject, full = _event_age_texts(ctx)
    dates = _event_action_dates(subject, ref) or _event_action_dates(full, ref)
    if dates:
        ev = dates[0]
        age = (today - ev).days
        if age > AGE_CAP_DAYS:
            if _event_has_new_action(full, ref, today, old_date=ev):
                return {'status': 'recent', 'event_date': ev.isoformat(), 'age_days': age, 'exception': True}
            return {'status': 'old', 'event_date': ev.isoformat(), 'age_days': age, 'exception': False}
        return {'status': 'recent', 'event_date': ev.isoformat(), 'age_days': age, 'exception': False}
    m = _EVENT_RELATIVE_OLD_RE.search(full)
    if m:
        if _event_has_new_action(full, ref, today):
            return {'status': 'recent', 'event_date': 'relative', 'age_days': None, 'exception': True}
        return {'status': 'old', 'event_date': f'relative:"{m.group(0)}"', 'age_days': None, 'exception': False}
    if pub and _EVENT_NOW_CUE_RE.search(full):
        return {'status': 'recent', 'event_date': pub.isoformat(), 'age_days': (today - pub).days, 'exception': False}
    return {'status': 'none', 'event_date': None, 'age_days': None, 'exception': False}


def _event_actor_hits(text):
    hits = []
    for name, rx in _EVENT_ACTOR_RES:
        m = rx.search(text)
        if m:
            hits.append((m.start(), name))
    hits.sort()
    return [n for _, n in hits]


def _event_amount(text):
    m = _EVENT_AMOUNT_RE.search(text or '')
    if not m:
        return None
    val = float(m.group(1))
    unit = m.group(2)[0]
    millions = val * {'t': 1_000_000, 'b': 1000, 'm': 1}[unit]
    if millions >= 1000:
        return f"{round(millions / 1000, 2):g}b"
    return f"{round(millions, 1):g}m"


def _event_amount_millions(obj):
    m = re.match(r'^(\d+(?:\.\d+)?)(m|b)$', obj or '')
    if not m:
        return None
    return float(m.group(1)) * (1000 if m.group(2) == 'b' else 1)


# ── Event identity (one event, one identity) ─────────────────────────────
# Every scoring-eligible item gets an identity — there is no action
# whitelist, so every pair of items is comparable. An identity records:
#   KIND    — the core action of the item (attack, call, talks, deal, rate
#             move, tariff, sanction, output decision, pause...), read from
#             the headline + lead sentence + first summary sentence, with
#             negated clauses ("no ceasefire was announced") removed. An item
#             with no action kind is a remark/commentary.
#   ACTORS  — countries/blocs anywhere in the text, and those in the headline.
#   SPEAKER — a named person/institution whose remark IS the headline
#             ("Fed's Kashkari says ...", "Trump told Putin ...").
#   OBJECT  — what the action is about: object concepts (energy grid, oil,
#             inflation, servers ...), named proper nouns and named sites,
#             with the speaker's own name/title removed.
# The CONCEPT lexicon is synonym classes, not event patterns: it never
# decides WHETHER an item has an identity, only how words are spelled for
# comparison ("hits" / "launches massive strikes" / "pounds" / "attack on"
# are all #attack).
# Same event = ALL of:
#   1. same actors   — actor sets overlap when both name actors; headline
#                      actor sets overlap when both headlines name actors;
#                      no actor in the new headline that the row never names.
#   2. same core event — the KIND sets intersect (or both are remarks).
#   3. same speaker  — a headline remark matches only a row in which that
#                      named speaker appears; two remarks by different named
#                      speakers are different events.
#   4. same object   — the OBJECT sets intersect (when both have objects;
#                      otherwise two or more shared actors carry the object).
#   5. score         — weighted token agreement (shared weight / smaller
#                      identity) >= EVENT_IDENTITY_MIN_OVERLAP.
# A match is then checked for a NEW FACT (stage escalation, newly disclosed
# amount, a policy action on a new object, or — for an act of the same kind
# on a different day — a new named site/place or a new-act/new-round cue) — a new fact is its own
# event (first_print), never a fold.
EVENT_CORE_WEIGHT = 3
EVENT_IDENTITY_MIN_OVERLAP = 0.42
EVENT_SAME_ACTION_DAY_WINDOW = 1  # kinetic acts within ±1 day = same barrage/campaign day
# Live Tier 1 fold (see _event_t1_live_match()): a Tier 1 first_print that
# matches a live Tier 1 card on actor + action + place folds into it unless it
# carries one of these materially new escalation classes the card never named.
# Casualty counts, rewrites, tallies and "escalation" wording are NOT here.
_T1_ESCALATION_CLASSES = (
    ('nuclear', re.compile(r'\bnuclear\b|\bradiolog\w*')),
    ('chemical', re.compile(r'\bchemical (?:weapons?|attacks?)\b|\bnerve agents?\b')),
    ('ground-invasion', re.compile(r'\binva(?:de|des|ded|ding|sion)\b|\bground (?:offensive|invasion|troops|forces|operation)s?\b')),
    ('strait-closure', re.compile(r'\bblockade\w*|\bclos(?:e|es|ed|ing|ure of) (?:the )?(?:strait|hormuz|bab el-mandeb|red sea)\b')),
    ('war-declaration', re.compile(r'\bdeclar(?:e|es|ed|ing|ation of) war\b|\bstate of war\b')),
    ('energy-infrastructure', re.compile(r'\b(?:oil|gas) (?:fields?|facilit(?:y|ies)|terminals?|plants?|export)\b|'
                                         r'\brefiner(?:y|ies)\b|\bpipelines?\b|\babqaiq\b|\bras tanura\b|\bdesalination\b')),
)

_EVENT_CONCEPTS = (
    # Moving forces is its own act, not an attack ("third carrier strike
    # group", "sends 2,000 Marines").
    ('deploy', r'\b(?:(?:re)?deploy(?:s|ed|ing|ments?)?|dispatch(?:es|ed|ing)?|'
               r'(?:aircraft )?carrier (?:strike )?groups?|aircraft carriers?|(?:strike|amphibious ready) groups?|'
               r'military build-?up|(?:send|sends|sending|sent|order(?:s|ed)?)\s+(?:[\w,-]+\s+){0,3}?'
               r'(?:troops|warships|marines|soldiers|destroyers|bombers|fighter jets|carriers?))\b'),
    ('attack', r'\b(?:strikes?(?!\s+(?:groups?|forces?|fighters?|package))|struck|striking|'
               r'(?:hits?|hitting)(?!\s+(?:an?\s+)?(?:\$|\d|(?:(?:new|fresh|record|all-time|multi-year)\s+)*(?:highs?|lows?|records?)\b))|'
               r'pound(?:s|ed|ing)?|attack(?:s|ed|ing)?|'
               r'barrages?|bombard\w*|shell(?:s|ed|ing)|bomb(?:s|ed|ing|ings)?|missiles?|drones?|'
               r'salvos?|assaults?|offensive)\b'),
    ('energy', r'\b(?:energy|power|grid|electric\w*|plants?|substations?|thermal|utilit(?:y|ies))\b'),
    ('outage', r'\b(?:outages?|blackouts?|shutoffs?|power cuts?|emergency cuts?)\b'),
    ('ceasefire', r'\b(?:ceasefires?|cease-fires?|truces?|pauses?|halt(?:s|ed)?|armistice)\b'),
    ('call', r'\b(?:phone calls?|calls? with|by phone|phone|spoke (?:with|to|by)|talked (?:with|to|by)|readout)\b'),
    ('talks', r'\b(?:talks?|negotiat\w*|discuss\w*|weigh(?:s|ing)?(?!\s+on\b)|mediat\w*|breakthrough)\b'),
    ('deal', r'\b(?:deals?|agreements?|accords?|pacts?|framework)\b'),
    ('reopen', r'\b(?:reopen\w*|re-open\w*)\b'),
    ('output', r'\b(?:output|production|barrels (?:a|per) day|bpd)\b'),
    ('oil', r'\b(?:oil|crude|fuel|gas(?:oline)?|petrol|diesel)\b'),
    ('price', r'\b(?:prices?|costs?)\b'),
    ('fed', r'\b(?:fed|federal reserve|fomc|central bank)\b'),
    ('ratemove', r'\b(?:rate (?:hikes?|increases?|cuts?|rises?)|hikes?|hiked|'
                 r'(?:rais|cut|lower|hik)(?:e|es|ed|ing|s)? (?:its |the |their )?(?:benchmark |key |policy )?'
                 r'(?:interest )?rates?|basis points?|quarter(?:-| )point|half(?:-| )point)\b'),
    ('rate', r'\b(?:interest rates?|rates?)\b'),
    ('inflation', r'\b(?:inflation\w*|cpi)\b'),
    ('tariff', r'\b(?:tariffs?|levy|levies|import dut(?:y|ies))\b'),
    ('sanction', r'\b(?:sanction\w*|designat\w*|blacklist\w*)\b'),
    # Export controls: licence curbs, entity listings, chip/tech export bans
    # and the loopholes they close (a trade-restriction ACTION, like tariff).
    ('export_control', r'\b(?:export[- ]controls?|export (?:curbs?|restrictions?|bans?|rules?|licen[cs]es?)|'
                       r'entity list\w*|(?:chips?|semiconductors?) (?:curbs?|restrictions?|bans?|rules?|exports?|loopholes?)|'
                       r'(?:third-country|transshipment|export) loopholes?|crack(?:s|ed|ing)? down on [\w-]+ loopholes?)\b'),
    ('tanker', r'\b(?:tankers?|vessels?|ships?)\b'),
    ('jobs', r'\b(?:payrolls?|jobs?|employment|labor market)\b'),
    ('voter', r'\b(?:voters?|electorate)\b'),
    ('company', r'\b(?:companies|company|firms?|businesses|corporate)\b'),
    ('server', r'\b(?:servers?|data centers?|data centres?)\b'),
)
_EVENT_CONCEPT_RES = tuple((n, re.compile(p)) for n, p in _EVENT_CONCEPTS)
# Which concepts name the core ACTION (kind) vs what it is ABOUT (object).
_EVENT_KIND_CONCEPTS = frozenset({'attack', 'ceasefire', 'call', 'talks', 'deal', 'output', 'ratemove',
                                  'tariff', 'sanction', 'export_control', 'deploy'})
# A coercive act named only as a threat, warning or possibility ("warns of
# new Iran strikes", "could impose tariffs") is kind 'threat', not the act.
_EVENT_THREAT_KINDS = frozenset({'attack', 'tariff', 'sanction', 'export_control'})
# Trade-restriction actions: the policy itself is the event's object (see
# _event_same_event_gates()).
_EVENT_POLICY_KINDS = frozenset({'tariff', 'sanction', 'export_control'})
# Kind compatibility for event-memory folds (see _event_kind_class()): each
# core-action concept belongs to one event CLASS; an article whose headline
# class is incompatible with the event row's headline class never folds into
# it (a strike never folds into a talks/deal row, and vice versa). Concepts
# not listed ('threat', 'output', 'ratemove') and mixed/empty headlines are
# class None = unknown, which keeps the existing fold behavior.
_EVENT_KIND_CLASS = {'attack': 'kinetic', 'deploy': 'kinetic',
                     'talks': 'diplomacy', 'deal': 'diplomacy', 'call': 'diplomacy', 'ceasefire': 'diplomacy',
                     'tariff': 'economic', 'sanction': 'economic', 'export_control': 'economic'}
_EVENT_KIND_INCOMPATIBLE = frozenset({frozenset({'kinetic', 'diplomacy'}), frozenset({'kinetic', 'economic'})})
_EVENT_THREAT_RE = re.compile(
    r"\b(?:warn(?:s|ed|ing)?|threat(?:s|en|ens|ened|ening)?|vow(?:s|ed)?|signal(?:s|ed|ing|led|ling)?|"
    r"could|may(?!\s+\d)|might|would|plans? to|planning to|intends? to|consider(?:s|ing)?|"
    r"ready to|possible|potential)\b")
_EVENT_OBJECT_CONCEPTS = frozenset({'energy', 'outage', 'reopen', 'oil', 'price', 'fed', 'rate', 'inflation',
                                    'tanker', 'jobs', 'server'})
_EVENT_IDENTITY_STOP = frozenset(_EVENT_STOPWORDS | {
    'officials', 'official', 'according', 'statement', 'statements', 'monday', 'tuesday', 'wednesday',
    'thursday', 'friday', 'saturday', 'sunday', 'january', 'february', 'march', 'april', 'june', 'july',
    'august', 'september', 'sept', 'october', 'november', 'december', 'jan', 'feb', 'mar', 'apr', 'jun',
    'jul', 'aug', 'sep', 'oct', 'nov', 'dec', 'today', 'tonight', 'overnight', 'yesterday', 'week',
    'weeks', 'month', 'months', 'year', 'years', 'morning', 'evening', 'night', 'day', 'days', 'new',
    'also', 'more', 'about', 'before', 'since', 'last', 'first', 'people', 'familiar', 'matter', 'which',
    'who', 'what', 'when', 'while', 'where', 'there', 'these', 'those', 'some', 'any', 'all', 'one',
    'two', 'three', 'been', 'being', 'did', 'does', 'told', 'tell', 'telling', 'earlier', 'later',
    'still', 'just', 'only', 'other', 'such', 'very', 'should', 'might', 'must', 'per', 'via', 'among',
    'across', 'around', 'ahead', 'during', 'under', 'between', 'both', 'each', 'few', 'most', 'much',
    'own', 'same', 'then', 'too', 'now', 'here', 'how', 'why', 'out', 'off', 'again', 'once', 'no',
    'est', 'edt', 'gmt', 'utc', 'recap', 'article', 'reported', 'reporting', 'says', 'saying',
    'analysts', 'analyst', 'note', 'interview', 'program', 'show', 'continue', 'continued',
    'expected', 'major', 'large', 'big', 'biggest', 'massive', 'several', 'many', 'including',
    'repeated', 'repeats', 'restates', 'restated', 'reports', 'its', 'it', 'them', 'him', 'she',
    'did', 'make', 'made', 'making', 'take', 'takes', 'took', 'taken', 'give', 'gave', 'like', 'way',
    'ways', 'time', 'times', 'next', 'previous', 'previously', 'already', 'set', 'see', 'seen',
})
# Stage ladder for "new status/stage" facts: 1 = talk/consider/close,
# 2 = announced/disclosed, 3 = signed/agreed/applied/in force/reopened/
# confirmed. Counted only outside negated, hedged or restating clauses.
_EVENT_STAGE3_RE = re.compile(
    r'\b(?:sign(?:s|ed|ing)?|agreed|agrees|appl(?:ied|ies)|impos(?:ed|es)|takes? effect|took effect|'
    r'effective (?:today|immediately)|reopen(?:ed|s)|confirm(?:ed|s)|ratif(?:ied|ies)|enact(?:ed|s)|'
    r'approved|approves)\b')
_EVENT_STAGE2_RE = re.compile(r'\b(?:announc(?:e|es|ed|ing)|disclos(?:e|es|ed)|unveil(?:s|ed)|issued)\b')
_EVENT_STAGE1_RE = re.compile(
    r'\b(?:talks?|negotiat\w*|discuss\w*|weigh(?:s|ing)?|consider\w*|close to|getting close|nearing|'
    r'proposal|proposed|possible|potential)\b')
_EVENT_POLICY_NOUN_RE = re.compile(
    r'\b(?:deals?|agreements?|accords?|pacts?|treat(?:y|ies)|framework|ceasefires?|cease-fires?|truces?|'
    r'pauses?|halt|tariffs?|levy|levies|dut(?:y|ies)|sanctions?|sanctions list|bans?|embargo|restrictions?|'
    r'export controls?|orders?|decrees?|law|bill|reopening|strait|blockade|curfew|quotas?)\b')
_EVENT_NEGATION_RE = re.compile(r"\b(?:no|not|never|without|nor|yet to|denied|den(?:y|ies))\b|n't\b")
_EVENT_HEDGE_RE = re.compile(r"\b(?:could|may|might|would|expected to|poised to|likely to|set to|plans? to)\b")
_EVENT_RESTATE_RE = re.compile(
    r'\b(?:already|earlier|previously|yesterday|last week|days? after|a day after|restat\w*|recap\w*|'
    r'repeat(?:s|ed)?|reiterat\w*|same)\b')
_EVENT_SITE_RE = re.compile(
    r"\b([A-Z][a-z]+(?:[-'][A-Za-z]+)?)\s+(?:(?:thermal|electrical|nuclear|hydroelectric|hydro|power|oil|"
    r"gas|coal|heat|combined)\s+){0,2}(?:power plant|power station|plant|substation|station|refinery|"
    r"terminal|port|air base|airbase|base|airport|dam|depot|facility|oilfield|field|pipeline|bridge)\b")
_EVENT_SITE_EXCLUDE = frozenset({'the', 'a', 'an', 'this', 'that', 'its', 'power', 'thermal', 'nuclear',
                                 'electrical', 'new', 'one', 'another', 'key', 'main', 'major', 'local'})
# Identity-only cue that an action is a NEW ROUND of the same kind of act
# ("a new set of tankers", "another round of strikes", "not previously
# named"). Kept separate from _EVENT_NEW_ACTION_RE, which Rule B uses.
_EVENT_NEW_ROUND_RE = re.compile(
    r'\bnew (?:set|group|batch|tranche|round|wave|series|list|package|slate) of\b|'
    r'\banother (?:set|group|batch|tranche|round|wave|series)\b|\badditional (?:sanctions|tariffs|strikes|designations)\b|'
    r'\bnot (?:previously|already|yet) (?:been )?(?:named|listed|designated|sanctioned|targeted|hit)\b')
# Named speaker: a capitalized name run directly before a speech verb
# ("Minneapolis Fed President Neel Kashkari said", "Fed's Kashkari says",
# "Trump told"). The last word of the run is the speaker; the whole run is
# the speaker's title and is not part of the item's OBJECT.
_EVENT_SPEECH_VERBS = (r'(?i:says|said|say|warns|warned|warn|told|tells|repeated|repeats|reiterated|reiterates|'
                       r'argued|argues|added|adds|noted|notes|insisted|insists|claims|claimed|stated|states)')

# ---------------------------------------------------------------------------
# Pure-talk time-marker rule.
# A talk headline (a speech verb in the headline's main clause) is pure talk
# unless the full text carries a concrete fact. A casualty number or a finite
# action verb counts as a concrete fact ONLY when its own clause also carries
# a current time marker (overnight / today / this morning / a weekday name /
# just / hours ago); an old marker (last week / a week after / earlier this
# month / previously / days ago / ...) in that clause cancels the fact.
# Escalation classes and target classes count as concrete facts exactly as
# before — no time marker required.
# ---------------------------------------------------------------------------
_TALK_WORD_RE = re.compile(r'\b' + _EVENT_SPEECH_VERBS + r'\b')

_TALK_CURRENT_MARKER_RE = re.compile(
    r'\b(?:overnight|today|this morning|monday|tuesday|wednesday|thursday|'
    r'friday|saturday|sunday|just|hours ago)\b', re.IGNORECASE)
_TALK_OLD_MARKER_RE = re.compile(
    r'\b(?:last week|a week after|earlier this month|previously|days ago|'
    r'last month|weeks ago|months ago|years ago)\b', re.IGNORECASE)

_TALK_CASUALTY_RE = re.compile(
    r'\b\d[\d,]*(?:\.\d+)?\b.{0,40}?\b(?:killed|kills|dead|deaths|death toll|'
    r'fatalities|casualties|wounded|injured|injuries)\b'
    r'|\b(?:killed|kills|dead|deaths|death toll|fatalities|casualties|'
    r'wounded|injured|injuries)\b.{0,40}?\b\d[\d,]*(?:\.\d+)?\b',
    re.IGNORECASE)

_TALK_ACTION_VERBS = (
    'strike', 'strikes', 'struck', 'striking',
    'attack', 'attacks', 'attacked', 'attacking',
    'launch', 'launches', 'launched', 'launching',
    'deploy', 'deploys', 'deployed', 'deploying',
    'invade', 'invades', 'invaded', 'invading', 'invasion',
    'bomb', 'bombs', 'bombed', 'bombing',
    'shell', 'shelled', 'shelling',
    'fire', 'fires', 'fired', 'firing',
    'seize', 'seizes', 'seized', 'seizing',
    'capture', 'captures', 'captured',
    'sink', 'sinks', 'sunk', 'sinking',
    'shoot', 'shoots', 'shot', 'shooting',
    'kill', 'kills', 'killed', 'killing',
    'hit', 'hits', 'pound', 'pounds', 'pounded', 'pounding',
    'bombard', 'bombards', 'bombarded',
    'assault', 'assaults', 'assaulted',
    'raid', 'raids', 'raided', 'raiding',
    'detain', 'detains', 'detained',
    'arrest', 'arrests', 'arrested',
    'impose', 'imposes', 'imposed', 'imposing',
    'sign', 'signs', 'signed', 'signing',
    'veto', 'vetoes', 'vetoed',
    'order', 'orders', 'ordered', 'ordering',
    'mobilize', 'mobilizes', 'mobilized',
    'evacuate', 'evacuates', 'evacuated',
    'retaliate', 'retaliates', 'retaliated',
)
_TALK_ACTION_VERB_RE = re.compile(r'\b(?:' + '|'.join(_TALK_ACTION_VERBS) + r')\b', re.IGNORECASE)

_TALK_TARGET_CLASSES = (
    'tanker', 'tankers', 'carrier', 'carriers', 'troop', 'troops',
    'soldier', 'soldiers', 'base', 'bases', 'refinery', 'refineries',
    'pipeline', 'pipelines', 'warship', 'warships', 'destroyer', 'destroyers',
    'jet', 'jets', 'drone', 'drones', 'missile', 'missiles',
    'submarine', 'submarines', 'embassy', 'embassies', 'consulate', 'consulates',
    'checkpoint', 'checkpoints', 'convoy', 'convoys',
)
_TALK_TARGET_CLASS_RE = re.compile(r'\b(?:' + '|'.join(_TALK_TARGET_CLASSES) + r')\b', re.IGNORECASE)

# Preparation verbs — planning/preparing/considering/weighing is not action.
# "Prepares plans to strike" (even via anonymous sources) is talk about a
# possible future action, not the action itself. These trigger the talk rule
# just like speech verbs when no concrete fact is present.
_TALK_PREP_VERBS = (
    'prepare', 'prepares', 'prepared', 'preparing',
    'plan', 'plans', 'planned', 'planning',
    'consider', 'considers', 'considered', 'considering',
    'weigh', 'weighs', 'weighed', 'weighing',
    'mull', 'mulls', 'mulled', 'mulling',
)
_TALK_PREP_RE = re.compile(r'\b(?:' + '|'.join(_TALK_PREP_VERBS) + r')\b', re.IGNORECASE)


def _talk_main_clause(headline):
    """The headline's main clause: text before the first clause boundary."""
    return re.split(r'[,;:—–]', headline or '', maxsplit=1)[0]


def _talk_clauses(text):
    """Clause-level split for the time-marker rule (commas included: a time
    marker must share the casualty number / action verb's own clause)."""
    return [c.strip() for c in re.split(r'[.,;:!?—–]+', text or '') if c.strip()]


def _is_pure_talk(headline, description):
    """Talk word in the headline and no concrete fact in the
    full text. A casualty number or finite action verb is a concrete fact
    only when its clause also carries a current time marker; an old marker
    in that clause cancels it. Escalation classes (the _T1_ESCALATION_CLASSES
    patterns) and target classes count as before, marker or not.
    Returns the triggering talk word, or None when not pure talk."""
    # Attribution ("sources say") is detected anywhere in the headline, not
    # just the main clause — a claim is a claim regardless of comma placement.
    # Preparation verbs (prepares/plans/considers/weighs/mulls) also trigger,
    # since planning is not action.
    m = _TALK_WORD_RE.search(headline or '')
    if m:
        word = m.group(0).lower()
    else:
        pm = _TALK_PREP_RE.search(headline or '')
        if not pm:
            return None
        word = pm.group(0).lower()
    text = ' '.join(t for t in (headline, description) if t)
    for clause in _talk_clauses(text):
        if any(rx.search(clause) for _, rx in _T1_ESCALATION_CLASSES):
            return None
        if _TALK_TARGET_CLASS_RE.search(clause):
            return None
        if _TALK_CASUALTY_RE.search(clause) or _TALK_ACTION_VERB_RE.search(clause):
            if _TALK_OLD_MARKER_RE.search(clause):
                continue  # old marker cancels the fact in this clause
            if _TALK_CURRENT_MARKER_RE.search(clause):
                return None  # current marker: a genuine concrete fact
            # No marker at all: not a concrete fact.
    return word


# ---------------------------------------------------------------------------
# Campaign-record layer — the single owner of the first_print vs follow_up
# kind decision (the talk check is folded into _geo_campaign_apply, not a
# separate pass). Records live in /data/geo_campaigns.json on the Railway
# volume, keyed by actor|target|place, with 30-day retention from last_seen.
# last_seen advances ONLY on seeding from an accepted Tier 1 first_print or
# on a real NEW FACT — recaps never keep a campaign alive.
# ---------------------------------------------------------------------------
_GEO_CAMPAIGN_STORE = "/data/geo_campaigns.json"
_GEO_CAMPAIGN_RETENTION_DAYS = 30

# Hand-written actor / target-class / place lists. An article whose actor,
# target class, or place is not listed gets no campaign key and falls back
# to Haiku's kind.
_GEO_CAMPAIGN_ACTORS = (
    'trump', 'biden', 'netanyahu', 'putin', 'zelensky', 'zelenskiy',
    'xi jinping', 'khamenei', 'erdogan', 'modi', 'kim jong un',
    'israel', 'iran', 'russia', 'ukraine', 'china', 'north korea',
    'south korea', 'taiwan', 'hamas', 'hezbollah', 'houthis',
    'kremlin', 'white house', 'pentagon', 'idf',
)
_GEO_CAMPAIGN_TARGET_CLASSES = (
    'tanker', 'tankers', 'carrier', 'carriers', 'troop', 'troops',
    'soldier', 'soldiers', 'base', 'bases', 'refinery', 'refineries',
    'pipeline', 'pipelines', 'warship', 'warships', 'destroyer', 'destroyers',
    'jet', 'jets', 'drone', 'drones', 'missile', 'missiles',
    'submarine', 'submarines', 'embassy', 'embassies',
    'nuclear site', 'nuclear sites', 'nuclear facility', 'nuclear facilities',
    'military site', 'military sites',
    'oil field', 'oil fields', 'convoy', 'convoys',
    'checkpoint', 'checkpoints', 'airport', 'airports', 'power grid',
    'diesel', 'oil', 'energy', 'crude', 'gasoline', 'fuel',
)
_GEO_CAMPAIGN_PLACES = (
    'strait of hormuz', 'hormuz', 'red sea', 'gaza', 'west bank', 'rafah',
    'tel aviv', 'jerusalem', 'haifa', 'golan', 'lebanon', 'beirut',
    'syria', 'damascus', 'idlib', 'iraq', 'baghdad', 'yemen', "sana'a",
    'sanaa', 'iran', 'tehran', 'israel', 'ukraine', 'kyiv', 'kiev',
    'donetsk', 'kharkiv', 'kherson', 'zaporizhzhia', 'crimea',
    'russia', 'moscow', 'taiwan', 'taipei', 'south china sea',
    'north korea', 'pyongyang', 'china', 'beijing',
    'sudan', 'khartoum', 'myanmar', 'somalia', 'mogadishu',
    'libya', 'tripoli', 'afghanistan', 'kabul', 'kashmir',
    'mali', 'niger', 'ethiopia', 'tigray',
    'u.s.', 'u.s.a.', 'united states', 'america',
)
# Energy-commodity synonyms: diesel/oil/crude/gasoline/fuel all key as the
# same 'energy' target so one campaign's write-ups link together.
_GEO_CAMPAIGN_TARGET_SYNONYMS = {
    'diesel': 'energy', 'oil': 'energy', 'crude': 'energy',
    'gasoline': 'energy', 'fuel': 'energy',
}


def _geo_campaign_phrase_re(phrases):
    # Trailing periods are stripped for matching ('u.s.' matches "U.S." text:
    # a regex \b after a literal '.' can never match).
    return re.compile(
        r'\b(?:' + '|'.join(re.escape(p.rstrip('.')) for p in sorted(phrases, key=len, reverse=True)) + r')\b')


_GEO_CAMPAIGN_ACTOR_RE = _geo_campaign_phrase_re(_GEO_CAMPAIGN_ACTORS)
_GEO_CAMPAIGN_TARGET_RE = _geo_campaign_phrase_re(_GEO_CAMPAIGN_TARGET_CLASSES)
_GEO_CAMPAIGN_PLACE_RE = _geo_campaign_phrase_re(_GEO_CAMPAIGN_PLACES)


def _geo_campaign_canonical(phrase, known):
    """Normalize a matched phrase to its campaign key form: energy-commodity
    synonyms collapse to 'energy'; plural variants share the singular base
    ('tankers' -> 'tanker')."""
    if phrase in _GEO_CAMPAIGN_TARGET_SYNONYMS:
        return _GEO_CAMPAIGN_TARGET_SYNONYMS[phrase]
    known = set(known)
    if phrase.endswith('ies') and phrase[:-3] + 'y' in known:
        return phrase[:-3] + 'y'
    if phrase.endswith('s') and phrase[:-1] in known:
        return phrase[:-1]
    return phrase

_GEO_CAMPAIGN_CASUALTY_NUM_RE = re.compile(
    r'\b(\d[\d,]*)\b.{0,40}?\b(?:killed|kills|dead|deaths|death toll|'
    r'fatalities|casualties|wounded|injured|injuries|toll)\b'
    r'|\b(?:killed|kills|dead|deaths|death toll|'
    r'fatalities|casualties|wounded|injured|injuries|toll)\b.{0,40}?\b(\d[\d,]*)\b',
    re.IGNORECASE)
_GEO_CAMPAIGN_NEW_ROUND_RE = re.compile(
    r'\b(?:fresh (?:strikes?|attacks?|offensive)|second wave|another wave|'
    r'renewed (?:strikes?|attacks?|offensive|assault)|new wave of)\b',
    re.IGNORECASE)


def _geo_campaign_key(headline, description):
    """actor|target|place key for the article, or None when any of the three
    is not on the hand-written lists (falls back to Haiku's kind). The place
    is the most specific listed place that is not the actor itself."""
    text = f"{headline or ''} {description or ''}".lower()
    actor_m = _GEO_CAMPAIGN_ACTOR_RE.search(text)
    target_m = _GEO_CAMPAIGN_TARGET_RE.search(text)
    if not (actor_m and target_m):
        return None
    actor = _geo_campaign_canonical(actor_m.group(0), _GEO_CAMPAIGN_ACTORS)
    place = None
    for m in _GEO_CAMPAIGN_PLACE_RE.finditer(text):
        cand = _geo_campaign_canonical(m.group(0), _GEO_CAMPAIGN_PLACES)
        if cand != actor:
            place = cand
            break
    if place is None:
        return None
    target = _geo_campaign_canonical(target_m.group(0), _GEO_CAMPAIGN_TARGET_CLASSES)
    return f"{actor}|{target}|{place}"


def _geo_campaign_casualty_numbers(text):
    nums = []
    for m in _GEO_CAMPAIGN_CASUALTY_NUM_RE.finditer(text or ''):
        raw = m.group(1) or m.group(2)
        try:
            nums.append(int(raw.replace(',', '')))
        except (ValueError, AttributeError):
            continue
    return nums


def _geo_campaign_new_fact(rec, headline, description):
    """Reason string when the article carries a real NEW FACT vs the record,
    else None. Death-toll updates that raise the known number count."""
    text = f"{headline or ''} {description or ''}"
    known = rec.get('casualties')
    higher = [n for n in _geo_campaign_casualty_numbers(text)
              if known is None or n > known]
    if higher:
        return f"new_casualties {max(higher)} (was {known})"
    seen = set(rec.get('escalation_classes') or [])
    new_classes = [n for n, rx in _T1_ESCALATION_CLASSES
                   if rx.search(text) and n not in seen]
    if new_classes:
        return f"new escalation class {new_classes[0]}"
    if _GEO_CAMPAIGN_NEW_ROUND_RE.search(text):
        return "new act/round cue"
    return None


def _geo_campaign_seed(key, headline, description, now_iso):
    text = f"{headline or ''} {description or ''}"
    nums = _geo_campaign_casualty_numbers(text)
    return {
        'key': key,
        'first_seen': now_iso,
        'last_seen': now_iso,
        'sample_headline': (headline or '')[:120],
        'casualties': max(nums) if nums else None,
        'escalation_classes': [n for n, rx in _T1_ESCALATION_CLASSES if rx.search(text)],
    }


def _geo_load_campaigns():
    """Campaign records, pruned to 30-day retention from last_seen."""
    try:
        if os.path.exists(_GEO_CAMPAIGN_STORE):
            with open(_GEO_CAMPAIGN_STORE) as f:
                records = json.load(f)
        else:
            return {}
    except Exception:
        return {}
    cutoff = datetime.now(timezone.utc) - timedelta(days=_GEO_CAMPAIGN_RETENTION_DAYS)
    kept = {}
    for k, rec in (records or {}).items():
        try:
            seen = datetime.fromisoformat(rec.get('last_seen', ''))
            if seen.tzinfo is None:
                seen = seen.replace(tzinfo=timezone.utc)
            if seen >= cutoff:
                kept[k] = rec
        except Exception:
            continue
    return kept


def _geo_save_campaigns(records):
    try:
        atomic_write_json(_GEO_CAMPAIGN_STORE, records)
    except Exception as e:
        pulse_logger.log(f"⚠️ Campaign records save failed: {e}", level="WARNING")


def _geo_campaign_apply(records, headline, description, current_kind, tier, source, reaction_only=False):
    """The single owner of the first_print vs follow_up kind decision.

    1. Talk check (folded in, not a separate pass): pure talk -> follow_up,
       24h clock, no pin.
    2. Price-reaction check: Haiku's reaction_only verdict (the article's
       own news is a price move caused by a geo event, not a new event)
       -> follow_up, 24h clock, no pin, never seeds a campaign; the
       scorer excludes it as well: the event's own card carries the vote.
    3. Campaign record: a matched actor|target|place campaign with no new
       fact -> follow_up (recap; last_seen NOT advanced). A real NEW FACT
       advances last_seen; kind itself is never upgraded here.
    4. No record: seed from an accepted Tier 1 or Tier 2 first_print; otherwise
       keep Haiku's kind (unlisted actor/target/place falls back to Haiku).

    Returns (kind, log_line_or_None). Mutates records (seed / advance)."""
    word = _is_pure_talk(headline, description)
    if word:
        return 'follow_up', (
            f"GEO CAMPAIGN TALK FORCE FOLLOW_UP | word={word} | clock=24h | "
            f"no pin | headline={(headline or '')[:90]}")
    if reaction_only:
        return 'follow_up', (
            f"GEO CAMPAIGN REACTION FORCE FOLLOW_UP | price-reaction only | clock=24h | "
            f"no pin | headline={(headline or '')[:90]}")
    kind = current_kind if current_kind in ('first_print', 'follow_up') else 'first_print'
    key = _geo_campaign_key(headline, description)
    if key is None:
        return kind, None
    now_iso = datetime.now(timezone.utc).isoformat()
    rec = records.get(key)
    if rec is None:
        if tier in (1, 2) and kind == 'first_print':
            records[key] = _geo_campaign_seed(key, headline, description, now_iso)
            return 'first_print', f"GEO CAMPAIGN SEED | key={key}{source} | headline={(headline or '')[:90]}"
        return kind, None
    why = _geo_campaign_new_fact(rec, headline, description)
    if why:
        rec['last_seen'] = now_iso
        rec['sample_headline'] = (headline or '')[:120]
        nums = _geo_campaign_casualty_numbers(f"{headline or ''} {description or ''}")
        if nums:
            prev = rec.get('casualties') or 0
            rec['casualties'] = max([prev] + nums)
        seen = set(rec.get('escalation_classes') or [])
        for n, rx in _T1_ESCALATION_CLASSES:
            if rx.search(f"{headline or ''} {description or ''}") and n not in seen:
                rec.setdefault('escalation_classes', []).append(n)
        return kind, f"GEO CAMPAIGN NEW FACT | {why} | key={key}{source} | headline={(headline or '')[:90]}"
    if kind == 'first_print':
        return 'follow_up', (
            f"GEO CAMPAIGN FOLLOW_UP | no new fact | key={key}{source} | "
            f"headline={(headline or '')[:90]}")
    return kind, None
_EVENT_SPEAKER_RE = re.compile(
    r"((?:[A-Z][\w'\u2019\-]*\.?\s+){0,5}?([A-Z][\w\-]+))(?:'s|\u2019s)?\s+" + _EVENT_SPEECH_VERBS + r"\b")
# Unnamed / generic speakers are commentary, not a named source.
_EVENT_GENERIC_SPEAKERS = frozenset({
    'analysts', 'analyst', 'economists', 'economist', 'officials', 'official', 'mediators', 'investors',
    'traders', 'executives', 'experts', 'sources', 'source', 'diplomats', 'lawmakers', 'senator', 'senators',
    'report', 'reports', 'poll', 'survey', 'study', 'data', 'markets', 'banks', 'bank', 'he', 'she', 'they',
    'it', 'who', 'this', 'that', 'the', 'a', 'an', 'statement', 'readout', 'spokesman', 'spokeswoman',
    'spokesperson', 'governor', 'people', 'companies', 'company', 'residents', 'witnesses', 'police', 'media',
    'note', 'article', 'administration', 'government', 'ministry', 'department',
})


def _event_clauses(text):
    return [c for c in re.split(r'[.;:!?]+\s+|,\s*but\s+|\s+but\s+', text or '') if c.strip()]


def _event_stage(text_norm):
    """Highest stage asserted in the text, ignoring negated ("no agreement
    has been signed"), hedged ("could be signed") and restating ("announced
    yesterday", "already announced") clauses, and stage verbs with no
    deal/policy noun in their clause."""
    best = 0
    for clause in _event_clauses(text_norm):
        if _EVENT_RESTATE_RE.search(clause):
            continue
        neg = _EVENT_NEGATION_RE.search(clause)
        live = clause[:neg.start()] if neg else clause
        if not _EVENT_POLICY_NOUN_RE.search(live):
            # Stage verbs only mark a new status of a deal/policy ("signed an
            # agreement", "tariff took effect"), not consequences of a
            # kinetic event ("power cuts were imposed").
            if _EVENT_STAGE1_RE.search(clause):
                best = max(best, 1)
            continue
        hedged = bool(_EVENT_HEDGE_RE.search(live))
        if _EVENT_STAGE3_RE.search(live):
            best = max(best, 1 if hedged else 3)
        elif _EVENT_STAGE2_RE.search(live):
            best = max(best, 1 if hedged else 2)
        elif _EVENT_STAGE1_RE.search(clause):
            best = max(best, 1)
    return best


def _event_new_amounts(text_norm):
    """Dollar amounts asserted outside restating clauses ("the $5B deal
    announced yesterday" restates; "agreed to buy $5B" discloses)."""
    out = set()
    for clause in _event_clauses(text_norm):
        if _EVENT_RESTATE_RE.search(clause):
            continue
        for m in _EVENT_AMOUNT_RE.finditer(clause):
            a = _event_amount(m.group(0))
            if a:
                out.add(a)
    return out


def _event_all_amounts(text_norm):
    out = set()
    for m in _EVENT_AMOUNT_RE.finditer(text_norm or ''):
        a = _event_amount(m.group(0))
        if a:
            out.add(a)
    return out


def _event_sites(raw_text):
    """Named sites ("Trypilska thermal power plant", "Novokyivska
    electrical substation") from the article's own sentence-case text."""
    out = set()
    for m in _EVENT_SITE_RE.finditer(raw_text or ''):
        w = m.group(1).lower()
        if w in _EVENT_SITE_EXCLUDE or _event_actor_hits(w):
            continue
        out.add(w)
    return out


_EVENT_PROPER_SKIP = frozenset({
    'president', 'prime', 'minister', 'ministry', 'mr', 'mrs', 'ms', 'dr', 'gen', 'sen', 'senator', 'rep',
    'gov', 'governor', 'mayor', 'chair', 'chairman', 'secretary', 'department', 'officials', 'official',
    'the', 'a', 'an', 'in', 'on', 'at', 'of', 'and', 'but', 'his', 'her', 'its', 'their', 'no', 'not',
    'markets', 'investors', 'traders', 'stocks', 'shares', 'economists', 'executives', 'voters', 'companies',
})


def _event_is_title_case(headline):
    """True when the headline is written in headline (Title) Case: nearly
    every word of 4+ letters is capitalized. str.istitle() misses the usual
    style that keeps short words lowercase ("Moves to Close ... of China"),
    which turned every capitalized headline word into a same-event OBJECT."""
    words = [w for w in re.findall(r"[A-Za-z][A-Za-z'\u2019\-]*", headline or '') if len(w) >= 4]
    return len(words) >= 3 and sum(w[0].isupper() for w in words) >= 0.8 * len(words)


def _event_proper_nouns(raw_text, headline=''):
    """Lowercased proper nouns from the article's sentence-case text (and
    the headline unless it is Title Case). Actor names and concept words
    are left to their own tokens."""
    out = set()
    chunks = [raw_text or '']
    if headline and not headline.istitle():
        chunks.append(headline)
    seen_caps = {}
    cands = []
    for chunk in chunks:
        for sent in re.split(r'(?<=[.!?])\s+', chunk):
            words = re.findall(r"[A-Za-z][A-Za-z'\-]+", sent)
            for pos, w in enumerate(words):
                if w[0].isupper():
                    k = w.lower().replace("'s", '').strip("'-")
                    seen_caps[k] = seen_caps.get(k, 0) + 1
                    cands.append((pos, w))
    for pos, w in cands:
        # Mid-sentence capital, or a sentence-initial word capitalized at
        # least twice in the text ("Apple said ... Apple's deal").
        if w.isupper() and len(w) <= 4:
            continue
        key = w.lower().replace("'s", '').strip("'-")
        if pos == 0 and seen_caps.get(key, 0) < 2:
            continue
        if (len(key) < 3 or key in _EVENT_PROPER_SKIP or key in _EVENT_IDENTITY_STOP
                or _event_actor_hits(key) or any(rx.search(key) for _, rx in _EVENT_CONCEPT_RES)):
            continue
        out.add(key)
    return out


def _event_identity_tokens(text_norm, proper=()):
    toks = set()
    proper = set(proper)
    t = text_norm
    for name, rx in _EVENT_CONCEPT_RES:
        if rx.search(t):
            toks.add('#' + name)
            t = rx.sub(' ', t)
    for name, rx in _EVENT_ACTOR_RES:
        if rx.search(t):
            toks.add('@' + name)
            t = rx.sub(' ', t)
    for w in re.findall(r"[a-z][a-z'\-]+", t):
        w = w.strip("'-")
        if w.endswith("'s"):
            w = w[:-2]
        if len(w) < 3 or w in _EVENT_IDENTITY_STOP:
            continue
        if w in proper:
            toks.add('!' + w)
            continue
        if len(w) > 4 and w.endswith('s') and not w.endswith('ss'):
            w = w[:-1]
        toks.add(w)
    return toks


def _event_token_weight(tok):
    return EVENT_CORE_WEIGHT if tok[:1] in ('#', '@', '!') else 1


def _event_kinds(text_norm):
    """Core-action concepts asserted in the text. Negated parts of a clause
    ("no ceasefire was announced") do not count; inside one clause a phone
    call absorbs its own "discussed" (a call is not a round of talks)."""
    kinds = set()
    for clause in _event_clauses(text_norm):
        neg = _EVENT_NEGATION_RE.search(clause)
        live = clause[:neg.start()] if neg else clause
        found = set()
        t = live
        for name, rx in _EVENT_CONCEPT_RES:
            m = rx.search(t)
            if m:
                if name in _EVENT_KIND_CONCEPTS:
                    threat = _EVENT_THREAT_RE.search(t, 0, m.start())
                    if name in _EVENT_THREAT_KINDS and threat:
                        found.add('threat')
                    else:
                        found.add(name)
                t = rx.sub(' ', t)
        if 'call' in found:
            found.discard('talks')
        kinds |= found
    return kinds


def _event_speakers(raw_text):
    """[(speaker, title_words)] for named speakers in sentence-case text."""
    out = []
    for m in _EVENT_SPEAKER_RE.finditer(raw_text or ''):
        name = m.group(2).lower().replace("'s", '').strip("'-")
        if name in _EVENT_GENERIC_SPEAKERS or name in _EVENT_IDENTITY_STOP or len(name) < 3:
            continue
        title = [w.lower().replace("'s", '').replace('\u2019s', '').strip(".'-")
                 for w in m.group(1).split()]
        out.append((name, [w for w in title if w]))
    return out


def _event_headline_speaker(headline):
    """Named speaker whose remark IS the headline ("Fed's Kashkari says
    ...", "Trump told Putin ..."): the speech verb sits within the first
    few words. A trailing attribution (", Kremlin says") is not a remark
    headline."""
    for m in _EVENT_SPEAKER_RE.finditer(headline or ''):
        if len(headline[:m.end()].split()) > 5:
            break
        name = m.group(2).lower().replace("'s", '').strip("'-")
        if name in _EVENT_GENERIC_SPEAKERS or name in _EVENT_IDENTITY_STOP or len(name) < 3:
            continue
        return name
    return None


def _event_names(raw_text):
    """Every capitalized word in the text (lowercased) — who is named at all."""
    return {w.lower().replace("'s", '').replace('\u2019s', '').strip("'-")
            for w in re.findall(r"\b[A-Z][\w'\u2019\-]+", raw_text or '')}


def _event_identity_date(ctx, today):
    """Day the item's OWN action happened: an explicit action date in the
    headline/first sentence, else 'yesterday', else a weekday named in the
    article, else the publish date. Dates further down the body ("different
    from the Sept. 30 attack") are references, not this item's action day."""
    pub = ctx.get('published_date')
    ref = pub or today
    desc = ctx.get('description') or ''
    subject = _event_norm_text(' '.join([ctx.get('headline') or '', _event_first_sentence(desc)]))
    full = _event_norm_text(' '.join([ctx.get('headline') or '', desc]))
    # "the first strikes since Sept. 1" names a reference day, not this act's.
    subject = re.sub(r'\b(?:since|until|till)\s+(?:the\s+)?[a-z]+\.?\s+\d{1,2}(?:st|nd|rd|th)?\b', ' ', subject)
    dates = _event_action_dates(subject, ref)
    if dates:
        return dates[0]
    if re.search(r'\byesterday\b', subject):
        return ref - timedelta(days=1)
    wm = _EVENT_WEEKDAY_RE.search(subject) or _EVENT_WEEKDAY_RE.search(full)
    if wm:
        back = (ref.weekday() - _EVENT_WEEKDAYS.index(wm.group(1))) % 7
        return ref - timedelta(days=back)
    return ref


def _event_word_stems(words):
    return sorted({w[:5] for w in words if len(w) >= 5})


def _event_identity(ctx, today):
    """Identity record for one item (stored on each memory identity)."""
    headline = _EVENT_HEADLINE_PREFIX_RE.sub('', ' '.join((ctx.get('headline') or '').split()))
    desc = ctx.get('description') or ''
    summary1 = _event_first_sentence(ctx.get('summary'))
    lead = _event_first_sentence(desc)
    raw = ' '.join([headline, desc, summary1])
    norm = _event_norm_text(raw)
    article_norm = _event_norm_text(' '.join([headline, desc]))
    core_raw = ' '.join([headline, lead, summary1])
    proper = _event_proper_nouns(' '.join([desc, summary1]), headline)
    tokens = _event_identity_tokens(norm, proper)
    # Speakers and their titles are WHO talks, not WHAT the event is about.
    speakers = _event_speakers(raw)
    speaker_words = set()
    for name, title in speakers:
        speaker_words.add(name)
        speaker_words.update(title)
    obj_raw = raw
    for m in _EVENT_SPEAKER_RE.finditer(raw):
        if m.group(2).lower() in {n for n, _ in speakers}:
            obj_raw = obj_raw.replace(m.group(1), ' ')
    obj_norm = _event_norm_text(obj_raw)
    # A Title Case headline capitalizes ordinary words ("Moves to Close ...
    # Loophole"): they still weigh as tokens, but only a name the article's own
    # sentence-case text capitalizes counts as an OBJECT for the same-event gate.
    obj_proper = (_event_proper_nouns(' '.join([desc, summary1]))
                  if _event_is_title_case(headline) else proper) - speaker_words
    obj_tokens = _event_identity_tokens(obj_norm, obj_proper)
    objects = sorted(t for t in obj_tokens
                     if (t[:1] == '#' and t[1:] in _EVENT_OBJECT_CONCEPTS) or t[:1] == '!')
    sites = sorted(_event_sites(' '.join([headline if not headline.istitle() else '', desc])))
    hl_norm = _event_norm_text(headline)
    hl_plain = [t for t in _event_identity_tokens(hl_norm, proper) if t[:1] not in ('#', '@', '!')]
    lead_proper = sorted(_event_proper_nouns(lead, headline) - speaker_words)
    # What the headline itself names as the target/place (for NEW TARGET).
    hl_objects = sorted({t for t in _event_identity_tokens(hl_norm, obj_proper)
                         if (t[:1] == '#' and t[1:] in _EVENT_OBJECT_CONCEPTS) or t[:1] == '!'}
                        | {'!' + s for s in _event_sites(headline if not headline.istitle() else '')})
    return {
        'headline': headline,
        'tokens': sorted(tokens),
        'actors': sorted(_event_actor_hits(norm)),
        'hl_actors': sorted(_event_actor_hits(hl_norm)),
        'kinds': sorted(_event_kinds(_event_norm_text(core_raw))),
        'speaker': _event_headline_speaker(headline),
        'speakers': sorted({n for n, _ in speakers}),
        'names': sorted(_event_names(raw)),
        'objects': sorted(set(objects) | {'!' + s for s in sites}),
        'sites': sites,
        'lead_proper': lead_proper,
        'hl_objects': hl_objects,
        'hl_stems': _event_word_stems(hl_plain),
        'stems': _event_word_stems([t for t in tokens if t[:1] not in ('#', '@')] + [t[1:] for t in tokens if t[:1] == '!']),
        'amounts': sorted(_event_all_amounts(norm)),
        'new_amounts': sorted(_event_new_amounts(article_norm)),
        'stage': _event_stage(article_norm),
        'event_date': _event_identity_date(ctx, today).isoformat(),
        'kinetic': '#attack' in tokens,
        'new_action': bool(_EVENT_NEW_ACTION_RE.search(article_norm) or _EVENT_NEW_ROUND_RE.search(article_norm)),
    }


def _event_identity_of(ident):
    """Stored identity -> comparable identity. Rows without the current
    identity fields (legacy schema: headline_norm/story_url only) are rebuilt
    from the stored headline."""
    if isinstance(ident, dict) and 'tokens' in ident and 'kinds' in ident:
        return ident
    hl = (ident or {}).get('headline_norm', '') if isinstance(ident, dict) else ''
    rebuilt = _event_identity({'headline': hl}, datetime.now(_EVENT_TZ).date())
    rebuilt['event_date'] = None
    rebuilt['legacy'] = True
    return rebuilt


# Overlap floor for a same-strike pair (_event_same_strike_pair), whose
# attacker + target + act + day already agree.
EVENT_STRIKE_PAIR_MIN_OVERLAP = 0.30


def _event_same_strike_pair(a, b):
    """True when two identities are the same strike by headline: both kinetic
    'attack' items, both headlines name the same two or more actors (attacker
    + target), action days within EVENT_SAME_ACTION_DAY_WINDOW, and the
    headlines do not name two different places. Wording-independent: names in
    the article body (outlets, officials, towns) can't split one strike."""
    if not (a.get('kinetic') and b.get('kinetic')
            and 'attack' in (a.get('kinds') or []) and 'attack' in (b.get('kinds') or [])):
        return False
    ah, bh = set(a.get('hl_actors') or []), set(b.get('hl_actors') or [])
    if len(ah) < 2 or ah != bh:
        return False
    try:
        days = abs((datetime.strptime(a['event_date'], '%Y-%m-%d')
                    - datetime.strptime(b['event_date'], '%Y-%m-%d')).days)
    except Exception:
        return False
    if days > EVENT_SAME_ACTION_DAY_WINDOW:
        return False
    ap, bp = set(a.get('hl_objects') or []), set(b.get('hl_objects') or [])
    return not (ap and bp and not ap & bp)


# Same-event rule for non-strike stories (sanctions, ceasefires, summits,
# blockades). Deliberately strict: a wrong merge deletes a real vote, a miss
# only falls back to the older token matching.
_EVENT_PAIR_FAMILIES = (
    ('sanctions', re.compile(r'\bsanction(?:s|ed|ing)?\b')),
    ('ceasefire', re.compile(r'\b(?:ceasefires?|cease-fires?|truces?)\b')),
    ('summit', re.compile(r'\b(?:summit|meets?|meeting|met)\b')),
    ('blockade', re.compile(r'\bblockad(?:e|es|ed|ing)\b')),
)
# A different status is a different fact: both headlines must carry the same set.
_EVENT_PAIR_STATUS = (
    ('relax', r'lift\w*|eas(?:e|es|ed|ing)|waiv\w*|suspend\w*|remov\w*|relief'),
    ('broken', r'collaps\w*|break(?:s|ing)?(?: down)?|broke|broken|violat\w*|resum\w*|expir\w*|'
               r'end(?:s|ed|ing)? (?:the |a |its )?(?:ceasefire|cease-fire|truce)|(?:ceasefire|cease-fire|truce) end(?:s|ed)'),
    ('rejected', r'reject\w*|refus\w*|snub\w*'),
    ('called_off', r'cancel\w*|scrap\w*|delay\w*|postpon\w*'),
    ('extended', r'extend\w*|extension|renew\w*'),
    ('negated', r'no|not|never|without|fail\w*|stall\w*'),
    ('threat', r'warn\w*|threat\w*|vow\w*|may|might|could|would|weigh\w*|consider\w*|plan(?:s|ned|ning)?|propos\w*|'
               r'seek\w*|expected|possible|potential|talks? (?:on|about|over)'),
    ('again', r'second|third|fourth|another|further|additional|round'),
)
_EVENT_PAIR_STATUS_RES = tuple((n, re.compile(r'\b(?:' + p + r')\b')) for n, p in _EVENT_PAIR_STATUS)
_EVENT_PAIR_FILLER = frozenset((
    'the a an on against with over after amid as in to of for and at by from its their new fresh says say said '
    'announces announce announced imposes impose imposed slaps slap slapped hits hit unveils unveil issues issue '
    'agrees agree agreed reaches reach reached holds hold held begins begin starts start tighter sweeping major '
    'government president leader officials official amp s trump xi putin jinping'
).split())


def _event_pair_parts(headline):
    """(family, actors, status, detail words) of a headline, or None when it
    is not exactly one of the families."""
    t = _event_norm_text(headline)
    families = [(n, rx) for n, rx in _EVENT_PAIR_FAMILIES if rx.search(t)]
    if len(families) != 1:
        return None
    family, family_rx = families[0]
    actors = set(_event_actor_hits(t))
    if re.search(r'\bxi\b', t):
        actors.add('china')
    # A side clause about something else ("... truce as Trump weighs chip
    # curbs") says nothing about this act's status.
    own = ' '.join(c for n, c in enumerate(re.split(r'\b(?:as|while|amid)\b', t))
                   if n == 0 or family_rx.search(c))
    status = frozenset(n for n, rx in _EVENT_PAIR_STATUS_RES if rx.search(own))
    rest = family_rx.sub(' ', t)
    for _, rx in _EVENT_ACTOR_RES + _EVENT_PAIR_STATUS_RES:
        rest = rx.sub(' ', rest)
    detail = frozenset(w[:-1] if len(w) > 3 and w.endswith('s') else w
                       for w in re.findall(r'[a-z0-9]+', rest)
                       if len(w) > 1 and w not in _EVENT_PAIR_FILLER)
    return family, frozenset(actors), status, detail


def _event_same_family_pair(a, b, ha, hb):
    """True when headlines `ha` and `hb` (identities `a`, `b`) report the same
    sanctions / ceasefire / summit / blockade act: same family, same two or
    more actors, same status, action days within the window, and neither
    headline naming a detail the other contradicts."""
    pa, pb = _event_pair_parts(ha), _event_pair_parts(hb)
    if not pa or not pb or pa[:3] != pb[:3] or len(pa[1]) < 2:
        return False
    if not (pa[3] <= pb[3] or pb[3] <= pa[3]):
        return False
    try:
        days = abs((datetime.strptime(a['event_date'], '%Y-%m-%d')
                    - datetime.strptime(b['event_date'], '%Y-%m-%d')).days)
    except Exception:
        return False
    return days <= EVENT_SAME_ACTION_DAY_WINDOW


def _event_same_pair(a, b):
    """Same strike, or same non-strike act, by headline."""
    if _event_same_strike_pair(a, b):
        return True
    ha, hb = a.get('headline'), b.get('headline')
    return bool(ha and hb and _event_same_family_pair(a, b, ha, hb))


# A headline that says this is ANOTHER act, not a rewrite of the first one.
_EVENT_WAVE_RE = re.compile(
    r"\b(?:(second|third|fourth|fifth)|new|another|fresh|further|additional|more|renewed)\s+"
    r"(?:(?:wave|round|barrage|series|set|night|day)\s+of\s+)?(?:[a-z'\-]+\s+){0,2}?"
    r"(?:air\s?strikes?|strikes?|attacks?|bombings?|bombardment|raids?|barrage|wave)\b"
    r"|\b(?:strikes?|attacks?|bombs|hits)\b[^.;:]{0,40}\bagain\b", re.I)
_EVENT_WAVE_NOT_RE = re.compile(
    r"\b(?:no|not|without|threat\w*|warn\w*|vow\w*|may|might|could|would|weigh\w*|consider\w*|plan\w*|"
    r"fears?|possible|potential|rules? out)\b", re.I)
_EVENT_RETALIATION_RE = re.compile(
    r"\bretaliat\w*|\b(?:strikes?|hits?|fires?|fights?) back\b|\bresponds? with\b|\bcounter-?(?:strike|attack)s?\b", re.I)


def _event_wave(headline):
    """'second'/'third'... or 'new' when the headline reports another wave of
    strikes; None otherwise (threats and denials of more strikes excluded)."""
    m = _EVENT_WAVE_RE.search(headline or '')
    if not m or _EVENT_WAVE_NOT_RE.search((headline or '')[:m.end()]):
        return None
    return (m.group(1) or 'new').lower()


def _event_lead_actor(headline):
    """Actor named first in the headline (who acts), or None."""
    t = _event_norm_text(headline)
    hits = [(m.start(), name) for name, rx in _EVENT_ACTOR_RES for m in [rx.search(t)] if m]
    return min(hits)[1] if hits else None


# Haiku calls with a one-word answer: thinking is on by default on Haiku 5.5
# and counts against max_tokens, which left these replies empty.
_NO_THINKING = {"type": "disabled"}

_EVENT_REVERSAL_RE = re.compile(
    r"\b(?:won't|will not|will no longer|not going to|refus(?:es|ed) to|declin(?:es|ed) to|decid(?:es|ed) not to)\s+"
    r"(?:sign|impose|strike|attack|meet|join|extend|lift|send|deploy|attend|allow|back|support|ratify|approve)\b"
    r"|\b(?:in a reversal|revers(?:es|ed) (?:course|decision)|backtrack\w*|backs? off|u-turn)\b")
_EVENT_LIFT_RE = re.compile(r"\b(?:lift(?:s|ed|ing)?|eas(?:e|es|ed|ing)|waiv\w*|suspend\w*|remov\w*|relief)\b")
_EVENT_RESTRICTION_RE = re.compile(r"\b(?:sanctions?|tariffs?|blockade|embargo|ban|restrictions?|controls?|curbs?)\b")


def _event_changed_from(headline, other):
    """Reason when `headline` reports a change to what `other` reported, so it
    must not be dropped or merged as the same story; else None."""
    a, b = (_event_norm_text((h or '').replace('\u2019', "'")) for h in (headline, other))
    if bool(_EVENT_REVERSAL_RE.search(a)) != bool(_EVENT_REVERSAL_RE.search(b)):
        return 'reversal'
    if (_EVENT_RESTRICTION_RE.search(a) and _EVENT_RESTRICTION_RE.search(b)
            and bool(_EVENT_LIFT_RE.search(a)) != bool(_EVENT_LIFT_RE.search(b))):
        return 'lifted-vs-imposed'
    pa, pb = _event_pair_parts(headline), _event_pair_parts(other)
    if pa and pb and pa[0] == pb[0] and pa[2] != pb[2]:
        return 'status'
    wave = _event_wave(headline)
    if wave:
        other_wave = _event_wave(other)
        if not other_wave or (wave != 'new' and other_wave != 'new' and wave != other_wave):
            return f'{wave} wave'
    if _EVENT_RETALIATION_RE.search(headline or '') and not _EVENT_RETALIATION_RE.search(other or ''):
        lead, other_lead = _event_lead_actor(headline), _event_lead_actor(other)
        if lead and other_lead and lead != other_lead:
            return f'{lead} retaliation'
    return None


def _event_escalation(headline, row):
    """Reason string when the headline escalates the strike event on `row`
    (another wave, or the other side retaliating), else None. Compared with
    what the row's own headlines already say, so a rewrite of the second wave
    still folds into the second wave."""
    if not any('attack' in (_event_identity_of(i).get('kinds') or []) for i in row.get('identities') or []):
        return None
    sample = row.get('sample_headline') or ''
    told = [sample] + [i.get('headline_norm') or '' for i in row.get('identities') or [] if isinstance(i, dict)]
    wave = _event_wave(headline)
    if wave:
        row_waves = {_event_wave(h) for h in told} - {None}
        if not row_waves or (wave != 'new' and 'new' not in row_waves and wave not in row_waves):
            return f"escalation: {wave} wave"
    if _EVENT_RETALIATION_RE.search(headline or ''):
        lead, row_lead = _event_lead_actor(headline), _event_lead_actor(sample)
        if lead and row_lead and lead != row_lead and not _EVENT_RETALIATION_RE.search(sample):
            return f"escalation: {lead} retaliation"
    return None


def _event_add_identity(row, ident):
    """Append an identity, trimming the oldest past EVENT_MAX_IDENTITIES but
    never the origin (index 0) or the article currently holding the vote."""
    idents = row.setdefault('identities', [])
    idents.append(ident)
    while len(idents) > EVENT_MAX_IDENTITIES:
        i = next((n for n in range(1, len(idents) - 1)
                  if idents[n].get('headline_norm') != row.get('voter')), None)
        if i is None:
            break
        del idents[i]


def _event_same_event_gates(a, b):
    """None when `a` (new item) and `b` (stored identity) are the same event
    by actors, core action, speaker and object; else the failing gate."""
    ha, hb = a.get('headline'), b.get('headline')
    if ha and hb:
        # Lifted / collapsed / rejected / extended is a different act from
        # imposed / agreed: it keeps its own vote however similar the words.
        pa, pb = _event_pair_parts(ha), _event_pair_parts(hb)
        if pa and pb and pa[0] == pb[0] and pa[2] != pb[2]:
            return 'status'
        if _event_same_family_pair(a, b, ha, hb):
            return None
    aa, ba = set(a.get('actors') or []), set(b.get('actors') or [])
    if aa and ba and not aa & ba:
        return 'actors'
    ah, bh = set(a.get('hl_actors') or []), set(b.get('hl_actors') or [])
    if ah and bh and not ah & bh:
        return 'headline_actors'
    # The U.S. (incl. Trump/White House) is the default subject of most
    # stories: in a non-kinetic story that already shares another headline
    # actor with the row it is not a NEW actor by itself (as in the T1 live
    # match). Kinetic items keep the strict rule (a new attacker matters).
    new_actors = ah - ba
    if (new_actors == {'us'} and (ah & bh) - {'us'}
            and not (a.get('kinetic') or b.get('kinetic'))):
        new_actors = set()
    if new_actors:
        return 'new_actor'
    ak, bk = set(a.get('kinds') or []), set(b.get('kinds') or [])
    if (ak or bk) and not ak & bk:
        return 'kind'
    for x, y in ((a, b), (b, a)):
        sp = x.get('speaker')
        if sp and sp not in set(y.get('names') or []):
            return 'speaker'
    if _event_same_strike_pair(a, b):
        return None
    ao, bo = set(a.get('objects') or []), set(b.get('objects') or [])
    # A shared trade-restriction action (tariff / sanction / export control)
    # on a shared non-U.S. actor IS what a policy story is about: it stands
    # in for a named object when one side names none.
    shared_policy = bool(ak & bk & _EVENT_POLICY_KINDS)
    if ao and bo:
        if not ao & bo:
            return 'object'
    elif shared_policy and (aa & ba) - {'us'}:
        pass
    elif len(aa & ba) < 2:
        return 'object'
    elif ao or bo:
        # One side names no object (e.g. a legacy row rebuilt from its
        # lowercase headline): an empty object cannot vouch for "same
        # object" — the other side's object must at least appear in it.
        full_objs, other = (ao, b) if ao else (bo, a)
        if not _event_plain(full_objs) & _event_plain(other.get('tokens') or []):
            return 'object'
    return None


def _event_plain(tokens):
    """Tokens without their #/@/! prefix and plural s (for mention checks)."""
    out = set()
    for t in tokens:
        w = t.lstrip('#@!')
        out.add(w[:-1] if len(w) > 4 and w.endswith('s') and not w.endswith('ss') else w)
    return out


def _event_identity_score(a, b):
    """Weighted token agreement after the gates: shared weight over the
    smaller identity (core tokens weigh EVENT_CORE_WEIGHT). An item that only
    ADDS to the row (a new product, region or site) can score high here —
    that is what the NEW FACT check is for."""
    ta, tb = set(a['tokens']), set(b['tokens'])
    if not ta or not tb:
        return 0.0
    shared = sum(_event_token_weight(t) for t in ta & tb)
    return shared / min(sum(_event_token_weight(t) for t in ta), sum(_event_token_weight(t) for t in tb))


def _event_identity_similarity(a, b):
    """(shared core weight, score) between two identities, or None when a
    same-event gate fails."""
    if _event_same_event_gates(a, b) is not None:
        return None
    both = set(a['tokens']) & set(b['tokens'])
    core = sum(_event_token_weight(t) for t in both if t[:1] in ('#', '@', '!'))
    return core, _event_identity_score(a, b)


def _event_kind_class(headline):
    """Event class of a headline (_EVENT_KIND_CLASS) when all its classed
    core actions agree, else None (unknown/mixed). Headline only: it is what
    the event IS; summaries mention context ("under threat of strikes")."""
    classes = {_EVENT_KIND_CLASS[k] for k in _event_kinds(_event_norm_text(
        _EVENT_HEADLINE_PREFIX_RE.sub('', ' '.join((headline or '').split()))))
        if k in _EVENT_KIND_CLASS}
    return classes.pop() if len(classes) == 1 else None


def _event_kind_incompatible(headline, row):
    """'<article class>-vs-<row class>' when the article may never fold into
    `row` by kind (_EVENT_KIND_INCOMPATIBLE), else None (incl. unknown)."""
    a, b = _event_kind_class(headline), _event_kind_class((row or {}).get('sample_headline', ''))
    if a and b and frozenset({a, b}) in _EVENT_KIND_INCOMPATIBLE:
        return f"{a}-vs-{b}"
    return None


def _event_state_change(anchor_headline, headline):
    """Why `headline` is a real state change versus `anchor_headline`, or None:
    its core action moved to a different known event class (talks -> sanctions),
    anything became kinetic (talks/statement -> strike), or it names an
    escalation class (_T1_ESCALATION_CLASSES) the anchor did not. An anchor
    of unknown class only proves a change when the new item is kinetic, so
    a vocabulary gap alone never counts as a change."""
    a, b = _event_kind_class(headline), _event_kind_class(anchor_headline)
    if a and a != b and (b or a == 'kinetic'):
        return f"class {b or 'unknown'}->{a}"
    new_t, old_t = _event_norm_text(headline), _event_norm_text(anchor_headline)
    for name, rx in _T1_ESCALATION_CLASSES:
        if rx.search(new_t) and not rx.search(old_t):
            return f"escalation {name}"
    return None


def _event_identity_matches(ident, row):
    """Best similarity of `ident` against any identity on `row`, or None."""
    best = None
    for stored in row.get('identities') or []:
        other = _event_identity_of(stored)
        sim = _event_identity_similarity(ident, other)
        if sim is None:
            continue
        core, overlap = sim
        floor = EVENT_STRIKE_PAIR_MIN_OVERLAP if _event_same_pair(ident, other) else EVENT_IDENTITY_MIN_OVERLAP
        if overlap >= floor:
            if best is None or overlap > best[1]:
                best = sim
    return best


def _event_identity_miss(ident, row):
    """Why `ident` did NOT match `row` (call only when
    _event_identity_matches() returned None): (reason, score) for the stored
    identity sharing the most token weight, or None when nothing is shared
    at all (an unrelated row, not a candidate). reason is 'gate:<name>' or
    'overlap<min>'."""
    best = None
    for stored in row.get('identities') or []:
        other = _event_identity_of(stored)
        score = _event_identity_score(ident, other)
        if score <= 0 or (best is not None and score <= best[1]):
            continue
        gate = _event_same_event_gates(ident, other)
        why = f"gate:{gate}" if gate else f"overlap<{EVENT_IDENTITY_MIN_OVERLAP}"
        if gate == 'object':
            # What clashed, so a near-miss can be diagnosed from the log.
            why += (f"[{','.join((ident.get('objects') or [])[:4]) or '-'} vs "
                    f"{','.join((other.get('objects') or [])[:4]) or '-'}]")
        best = (why, score)
    return best


def _event_new_fact(ident, row):
    """Reason string when `ident` carries a fact the matched row does not
    have (so it is a NEW event, first_print), else None."""
    stored = [_event_identity_of(s) for s in row.get('identities') or []]
    row_stage = max([s.get('stage') or 0 for s in stored] or [0])
    # A matched sanctions/ceasefire/summit/blockade pair already agrees on
    # status, so "announces" -> "imposes" is wording, not a new stage. A row
    # still at the talk stage (1) does move on.
    rewrite = any(s.get('headline') and ident.get('headline')
                  and _event_same_family_pair(ident, s, ident['headline'], s['headline']) for s in stored)
    if ident['stage'] >= 2 and ident['stage'] > row_stage and not (rewrite and row_stage != 1):
        return f"stage {row_stage}->{ident['stage']}"
    row_amounts = set()
    for s in stored:
        row_amounts.update(s.get('amounts') or [])
    for amt in ident.get('new_amounts') or []:
        ma = _event_amount_millions(amt)
        close = [r for r in row_amounts
                 if _event_amount_millions(r) and ma
                 and min(ma, _event_amount_millions(r)) / max(ma, _event_amount_millions(r)) >= 0.75]
        if not close:
            return f"new amount {amt}"
    row_stems, row_names = set(), set()
    for s in stored:
        row_stems.update(s.get('stems') or [])
        row_names.update(s.get('names') or [])
        row_names.update(t[1:] for t in s.get('tokens') or [] if t[:1] == '!')
        if s.get('legacy'):
            # A legacy row has only its lowercase headline: every word in it
            # may be a name ("strait of hormuz").
            row_names.update(_event_plain(s.get('tokens') or []))
    # A policy action asserted now (announced/imposed/signed...) on an object
    # the row never mentions ("tariffs on semiconductors" vs a steel row).
    if ident['stage'] >= 2 and ident['stage'] >= row_stage and not rewrite:
        new_obj = [w for w in ident.get('hl_stems') or [] if w not in row_stems]
        if new_obj:
            return f"policy action on new object '{new_obj[0]}'"
    # A kinetic act whose headline names a target CLASS the row never
    # mentions anywhere (tankers vs a carrier-deployment row) is a new event
    # on any day. Named sites/places stay with the day-gap rule below (a
    # same-day rewrite may name the plant the first report did not).
    if 'attack' in (ident.get('kinds') or []):
        row_words = _event_plain(row_names)
        for s in stored:
            row_words |= _event_plain(s.get('tokens') or [])
        new_tgt = sorted(_event_plain([t for t in ident.get('hl_objects') or [] if t[:1] == '#']) - row_words)
        if new_tgt:
            return f"new target {new_tgt[0]}"
    # An act of the same kind on a different day (kinetic strike, sanctions
    # round, tariff action, output decision...) is a new event when it names
    # a new site/place or says it is a new act/round.
    if (ident['kinetic'] or ident.get('kinds')) and ident.get('event_date'):
        row_dates = [s.get('event_date') for s in stored if s.get('event_date')]
        if any(not s.get('event_date') for s in stored):
            # Legacy identities carry no action date: use the row's first_seen day.
            fs = _event_parse_iso(row.get('first_seen'))
            if fs is not None:
                row_dates.append(fs.astimezone(_EVENT_TZ).date().isoformat())
        my_day = datetime.strptime(ident['event_date'], '%Y-%m-%d').date()
        gaps = [abs((my_day - datetime.strptime(d, '%Y-%m-%d').date()).days) for d in row_dates]
        if gaps and min(gaps) > EVENT_SAME_ACTION_DAY_WINDOW:
            row_sites = set()
            for s in stored:
                row_sites.update(s.get('sites') or [])
                if s.get('legacy'):
                    row_sites.update(_event_plain(s.get('tokens') or []))
            new_sites = set(ident.get('sites') or []) - row_sites
            if new_sites:
                return f"new site {sorted(new_sites)[0]} on {ident['event_date']}"
            places = ident.get('lead_proper') or []
            if any(s.get('legacy') for s in stored):
                # A legacy row kept only its headline: compare headline to headline.
                places = [t[1:] for t in ident.get('hl_objects') or [] if t[:1] == '!']
            new_places = [p for p in places if p not in row_names]
            if new_places:
                return f"new place {new_places[0]} on {ident['event_date']}"
            if ident.get('new_action'):
                return f"new act on {ident['event_date']}"
    return None


def _event_is_same_article(row, identity):
    """Same article = headline_norm equals any stored identity's
    headline_norm, OR non-empty story_url equals any stored non-empty
    story_url (exact)."""
    hl = identity.get('headline_norm') or ''
    url = identity.get('story_url') or ''
    for ident in row.get('identities') or []:
        if hl and ident.get('headline_norm') == hl:
            return True
        if url and (ident.get('story_url') or '') == url:
            return True
    return False


# ── Geo drop reason codes + hard keep (deterministic, post-classification) ──
# Every geo/energy drop writes exactly one of these codes.
GEO_DROP_CODES = ('duplicate', 'below-threshold', 'excluded-type', 'provider-empty')
_GEO_EXCLUDED_TYPE_RE = re.compile(
    r"\b(?:polls?|polling|endorse(?:s|d|ment|ments)?|campaign (?:ad|ads|clip|video|trail|stop)|stump speech|"
    r"op-ed|opinion|editorial|column|commentary|explainer|podcast|recap)\b")
_GEO_BENCH = r"(?:brent|wti|west texas intermediate|u\.s\. crude|us crude|crude(?: oil)?|oil(?: prices?)?)"
_GEO_HEDGE_RE = re.compile(r"\b(?:could|may|might|would|forecast\w*|range|expects?|expected|if|predicts?|targets?|sees?|"
                           r"outlook|by year-end|next year|average)\b")
_GEO_BENCH_PRICE_RE = re.compile(_GEO_BENCH + r"[^.;!?]{0,40}?\$\s?(\d{3}(?:\.\d+)?)")
_GEO_PRICE_BENCH_RE = re.compile(r"\$\s?(\d{3}(?:\.\d+)?)(?:\s*(?:a|per)\s*barrel)?\s+" + _GEO_BENCH)
_GEO_UP = r"(?:up|rose|rises?|rising|hit|hits|top|tops|topped|jump\w*|surg\w*|soar\w*|climb\w*|gain\w*|spik\w*|rall\w*|higher)"
_GEO_DOWN = r"(?:down|fell|falls?|falling|drop\w*|slid|slides?|sliding|slump\w*|plung\w*|tumbl\w*|sank|sinks?|sinking|los(?:e|es|t|ing)|lower|declin\w*)"
_GEO_BENCH_MOVE_RE = re.compile(
    _GEO_BENCH + r"[^.;!?]{0,50}?\b(?:" + _GEO_UP + "|" + _GEO_DOWN + r")\b[^.;!?]{0,25}?"
    r"(?:\b(about|around|nearly|almost|roughly)\s+)?(\d+(?:\.\d+)?)\s?(?:%|percent)")
_GEO_STRIKE_ACTOR_RE = re.compile(r"\b(?:trump|pentagon|centcom|iran|iranian|white house)\b")
_GEO_STRIKE_OPTION_RE = re.compile(
    r"\b(?:consider\w*|weigh\w*|mull\w*|options?|plans? to|planning|prepar\w*|could|may|might|threat\w*|warn\w*|"
    r"eye(?:s|ing)?|review\w*)\b[^.;!?]{0,60}?\b(?:renewed|resum\w*|new|fresh|more|further|expand\w*|wider|broader|"
    r"large-scale|return to|another round of)\b[^.;!?]{0,30}?\b(?:strikes?|attacks?|bombing|air ?strikes?|"
    r"military (?:operations|action|campaign))\b|\bresum\w*\s+(?:large-scale\s+)?(?:u\.s\.\s+)?"
    r"(?:strikes|attacks|bombing|military operations)\b"
    # A bare "considering/weighing (U.S.) (military) strikes" is a live option
    # too ("Trump considering strikes against Houthis"), no qualifier needed.
    r"|\b(?:consider\w*|weigh\w*)\s+(?:launching\s+|new\s+)?(?:u\.s\.\s+|us\s+|american\s+)?(?:military\s+)?"
    r"(?:strikes?|air ?strikes?|attacks?|bombing|military (?:operations|action))\b")
_GEO_EQUITY = r"(?:stocks|stock market|equities|nasdaq|s&p(?: 500)?|dow|wall street|treasur(?:y|ies)|yields?|10-year)"
_GEO_EQUITY_MOVE_RE = re.compile(r"\b" + _GEO_EQUITY + r"\b[^.;!?]{0,30}?\b(?:" + _GEO_UP + "|" + _GEO_DOWN + r")\b")
_GEO_TIE_RE = re.compile(r"\b(?:oil|crude|brent|wti|strikes?|iran|war|hormuz)\b")
# Personal holdings ("his stocks gained", "Trump's portfolio") or personal
# gains ("made millions") are not a market move: a sentence carrying one
# gives no equity/yield cue (CBS 10/26 "...his stocks gained millions during Iran war").
_GEO_PERSONAL_HOLDING_RE = re.compile(
    r"\b(?:his|her|their|[a-z]+['\u2019]s)\s+(?:own\s+|personal\s+)?(?:stocks?|shares|holdings|portfolios?|stakes?|investments?)\b"
    r"|\b(?:made|make|making|gained|earned|pocketed|reaped)\s+(?:\$?[\d.,]+\s+)?(?:millions|billions)\b")
# Oil-move gap may not run through company profit/earnings or stock words
# ("oil and gas company profits, his stocks gained" is not oil rising).
_GEO_BENCH_GAP = r"(?:(?!\b(?:profits?|earnings|revenues?|compan(?:y|ies)|firms?|stocks?|shares)\b)[^.;!?]){0,40}?\b"
_GEO_TIER1_RE = re.compile(
    r"\b(?:order(?:s|ed)? (?:new |renewed |large-scale )?(?:strikes|attacks|military)|launch(?:es|ed)? (?:new |renewed )?"
    r"(?:strikes|attacks)|strikes? (?:began|begins|under ?way|in progress)|(?:strait|hormuz) (?:is |was |has been )?closed|"
    r"clos(?:es|ed|ure of) the strait)\b")


def _geo_sentences(text):
    return [c for c in re.split(r'(?<=[.;!?])\s+|\n+', text or '') if c.strip()]


# ── Fetched-text junk check (feeds _fetch_and_stamp_articles) ──
# A video/live/landing page can yield 200+ chars of <p> text that is only
# channel listings, nav or promo copy (CBS video page, 10/12: "Watch CBS News
# CBS Mornings CBS News Baltimore 8am ..."). That text must not replace the
# feed description as the article body.
_GEO_JUNK_NAV_RES = tuple(re.compile(x) for x in (
    r"\bwatch (?:cbs|nbc|abc|cnn|fox|live|now|full episodes?)\b", r"\bfull episodes?\b", r"\bsign up\b",
    r"\bsubscribe\b", r"\bnewsletters?\b", r"\bprivacy (?:policy|notice)\b", r"\bterms of (?:use|service)\b",
    r"\u00a9|\bcopyright\b|\ball rights reserved\b", r"\bdownload (?:the|our) app\b", r"\bcookies?\b",
    r"\b24/7\b", r"\bfollow us\b", r"\badvertis\w*", r"\bclosed caption\w*", r"\bmornings?\b",
    r"\b\d{1,2}(?::\d\d)?\s?(?:am|pm)\b(?:.*?\b\d{1,2}(?::\d\d)?\s?(?:am|pm)\b){2}",
    r"\bplay(?:ing)? (?:video|next)\b|\bup next\b", r"\btrending (?:videos?|now)\b"))
_GEO_JUNK_FUNC_RE = re.compile(r"\b(?:the|a|an|of|to|in|and|is|was|were|said|says|on|for|after|has|have|with)\b")
_GEO_JUNK_STOP = frozenset({'after', 'with', 'from', 'that', 'this', 'over', 'into', 'about', 'amid', 'says',
                            'said', 'will', 'more', 'than', 'their', 'what', 'when', 'have', 'been', 'could'})


def _geo_fetched_text_junk(text, headline):
    """Reason string when fetched article text is boilerplate/junk rather
    than journalism, else None. Three tests, any one fires:
    no-title-overlap (2+ headline keywords, none in the text), low-prose
    (< 35% of the text is sentence-like prose), nav-listing (3+ nav/channel
    patterns and < 60% prose)."""
    t = ' '.join((text or '').split())
    if not t:
        return None
    low = t.lower()
    kw = {w[:5] for w in re.findall(r"[a-z][a-z'\-]{3,}", (headline or '').lower()) if w not in _GEO_JUNK_STOP}
    if len(kw) >= 2 and not any(w in low for w in kw):
        return 'no-title-overlap'
    sents = [x for x in re.split(r'(?<=[.!?])\s+', t) if x.strip()]
    prose = sum(len(x) for x in sents
                if len(x.split()) >= 8 and x.rstrip()[-1:] in '.!?"\u201d\'' and len(_GEO_JUNK_FUNC_RE.findall(x.lower())) >= 2)
    ratio = prose / max(len(t), 1)
    if ratio < 0.35:
        return f'low-prose ({ratio:.2f})'
    nav = sum(1 for rx in _GEO_JUNK_NAV_RES if rx.search(low))
    if nav >= 3 and ratio < 0.6:
        return f'nav-listing ({nav} patterns, prose {ratio:.2f})'
    return None


def _geo_hard_keep(headline, *texts):
    """Hard keep for a geo/energy item that would otherwise be dropped:
    a named crude benchmark at/through $100 or a same-day move of ~3%+; a
    named actor (Trump/Pentagon/CENTCOM/Iran) with a live option to resume or
    expand strikes (no order needed); or a same-day equity/yield move tied to
    the oil or strike line. Returns {'reason', 'tier', 'direction'} or None.
    Reads the headline, feed description and Haiku summary only (not the
    article body, whose forecasts — "Brent could trade $95-$120" — are not
    facts of the day)."""
    raw = ' '.join([headline or ''] + [t or '' for t in texts])
    sents = [s.lower() for s in _geo_sentences(raw)]
    reasons = []
    oil_up = oil_down = eq_down = eq_up = yld_up = False
    for s in sents:
        for rx in (_GEO_BENCH_PRICE_RE, _GEO_PRICE_BENCH_RE):
            for m in rx.finditer(s):
                if 100 <= float(m.group(1)) < 1000 and not _GEO_HEDGE_RE.search(s[:m.end()]):
                    reasons.append(f"benchmark ${m.group(1)}")
        for m in _GEO_BENCH_MOVE_RE.finditer(s):
            pct = float(m.group(2))
            if not _GEO_HEDGE_RE.search(s[:m.end()]) and (pct >= 3 or (m.group(1) and pct >= 2.5)):
                reasons.append(f"benchmark move {m.group(2)}%")
        if _GEO_STRIKE_ACTOR_RE.search(s) and _GEO_STRIKE_OPTION_RE.search(s):
            reasons.append("actor + live strike option")
        personal = bool(_GEO_PERSONAL_HOLDING_RE.search(s))
        if not personal and _GEO_EQUITY_MOVE_RE.search(s) and _GEO_TIE_RE.search(s):
            reasons.append("equity/yield move tied to oil/strike line")
        if re.search(_GEO_BENCH + _GEO_BENCH_GAP + _GEO_UP + r"\b", s):
            oil_up = True
        if re.search(_GEO_BENCH + _GEO_BENCH_GAP + _GEO_DOWN + r"\b", s):
            oil_down = True
        for m in ([] if personal else _GEO_EQUITY_MOVE_RE.finditer(s)):
            word = m.group(0)
            if re.search(r"\b(?:oil|energy|crude|gas)\s+$", s[:m.start()]):
                continue  # sector move: no market up/down vote
            is_yield = re.match(r"(?:treasur|yield|10-year)", word)
            down = re.search(r"\b" + _GEO_DOWN + r"\b", word)
            if is_yield:
                yld_up = yld_up or not down
            elif down:
                eq_down = True
            else:
                eq_up = True
    if not reasons:
        return None
    tier = 1 if any(_GEO_TIER1_RE.search(s) and not _GEO_HEDGE_RE.search(s) for s in sents) else 2
    if oil_up or eq_down or yld_up:
        direction = 'bearish'
    elif oil_down or eq_up:
        direction = 'bullish'
    else:
        direction = 'neutral'
    return {'reason': '; '.join(dict.fromkeys(reasons)), 'tier': tier, 'direction': direction}


# Hard-keep reasons that describe an EVENT (an actor with a live strike
# option). Every other hard-keep reason is a price/yield/equity move, which
# keeps the article visible but never gives it a vote (Price-Reaction Cap).
_GEO_HK_EVENT_REASONS = ('actor + live strike option',)


def _geo_hk_price_only(reason):
    parts = [p.strip() for p in (reason or '').split(';') if p.strip()]
    return bool(parts) and not any(p.startswith(_GEO_HK_EVENT_REASONS) for p in parts)


# ── Stock-move exclusion (v5, deterministic, post-classification) ──
# A single-name or single-sector stock move is not a Geo event unless it is a
# locked tech/AI deal or capex item, or carries a war/tariff/sanctions/physical
# supply fact. Move cue is read from the HEADLINE only; a market-level move
# (S&P/Nasdaq/Dow/Wall Street/bare "stocks") is not a single-name move.
_GEO_STOCK_MOVE_RE = re.compile(
    r"\b(?:stocks?|shares?)\b[^.;!?]{0,40}?\b(?:" + _GEO_UP + "|" + _GEO_DOWN +
    r"|sell(?:s|ing)? off|sold off|slip\w*|whack\w*|hammer\w*|crater\w*)\b"
    r"|\b(?:worst|best) (?:day|week|month|session|quarter|year)s? (?:since|in|on record|ever)\b")
# Bare sell-off cue (no stock/shares word). Equity-only: it does not fire when the
# subject (the headline text before the cue) is a bond, yield, oil, metal, dollar
# or other commodity.
_GEO_SELLOFF_RE = re.compile(r"\b(?:sell|sells|selling|sold) off\b|\bsell-offs?\b|\bselloffs?\b")
_GEO_NON_EQUITY_RE = re.compile(
    r"\b(?:treasur(?:y|ies)|bonds?|yields?|oil|crude|brent|wti|gold|silver|dollar|greenback|commodit(?:y|ies)|"
    r"copper|aluminum|aluminium|nickel|platinum|palladium|natural gas|gasoline|diesel|wheat|corn|soybeans?|"
    r"iron ore|lithium|uranium|cocoa|coffee|sugar|cotton)\b")
# Price-move verbs after a priority company name ("Nvidia, Oracle, CoreWeave sink on ...").
_GEO_NAME_MOVE = (r"sink|sinks|sank|slump\w*|plung\w*|tumbl\w*|soar\w*|surg\w*|jump\w*|rall\w*|"
                  r"slid|slides?|sliding|fall|falls|fell|drop|drops|dropped|slip\w*|sell(?:s|ing)? off|sold off")
_GEO_MARKET_LEVEL_RE = re.compile(
    r"\b(?:s&p(?: 500)?|nasdaq|dow(?: jones)?|wall street|stock market|stock futures|equities|"
    r"global (?:stocks|markets|shares)|world stocks)\b|(?:^|\b(?:and|as|while|but)\s+|,\s*)(?:u\.s\.\s+)?stocks\b")
# Index + price-move verb ("Nasdaq slides on Nvidia earnings miss"); a cue only with a corporate cause.
_GEO_INDEX_MOVE_RE = re.compile(
    r"\b(?:s&p(?: 500)?|nasdaq|dow(?: jones)?|wall street|stock market|stock futures|equities|stocks)\b"
    r"[^.;!?]{0,30}?\b(?:" + _GEO_UP + "|" + _GEO_DOWN + r")\b")
# A revenue number, earnings line or product plan as the cause: the index word does not save it.
_GEO_CORP_CAUSE_RE = re.compile(
    r"\b(?:revenues?|earnings|profits?|eps|products?|unveil\w*|roll-?out|rolls? out|"
    r"(?:network|product|service|expansion|satellite) plans?)\b")
_GEO_STOCK_FACT_RE = re.compile(
    r"\b(?:wars?|wartime|military|missiles?|troops|invasion|invad\w*|air ?strikes?|drone strikes?|strikes? on|"
    r"bomb(?:s|ed|ing|ings)?|attack(?:s|ed|ing)?|ceasefire|"
    r"tariffs?|trade war|export (?:controls?|bans?|curbs?|restrictions?)|import bans?|"
    r"sanction\w*|embargo\w*|entity list|"
    r"supply (?:chain|disruption|shock|cut|outage)s?|shortages?|blockade\w*|strait|hormuz|pipelines?|"
    r"refiner(?:y|ies)|tankers?|opec\+?|output cuts?|production cuts?|"
    r"oil (?:supply|supplies|exports?|output|production))\b")
# Transaction terms of the existing tech/AI mega-deal block in
# GeopoliticalPipeline.market_keywords (unchanged there); priority names are
# the existing GeopoliticalPipeline.company_keywords.
_GEO_TECH_DEAL_TERMS = ('deal', 'deals', 'partnership', 'partnerships', 'capex',
                        'acquisition', 'acquisitions', 'acquire', 'acquires', 'acquired',
                        'merger', 'mergers', 'merge', 'merges', 'merged')
_GEO_CAPEX_BEAT_MISS_RE = re.compile(
    r"\b(?:capex|capital expenditures?|capital spending)\b[^.;!?]{0,60}?\b(?:beat\w*|miss\w*|tops?|topped|"
    r"above|below|rais\w*|cut\w*|boost\w*|lift\w*|lower\w*)\b|\b(?:beat\w*|miss\w*|tops?|topped|rais\w*|cut\w*|"
    r"boost\w*|lift\w*|lower\w*)\b[^.;!?]{0,40}?\b(?:capex|capital expenditures?|capital spending)\b")


class GeopoliticalPipeline:
    GEO_BLOCKLIST_FILE = "/data/geo_blocklist.json"
    GEO_MANUAL_BLOCKLIST_FILE = "/data/geo_manual_blocklist.json"

    # Fields a resolved Haiku classification carries (gemini_cache's per-
    # headline entry shape) and what each is called once it's on a scored
    # item (calculate_score()/identify_flags() read the right-hand names).
    # A pin record uses the SAME left-hand names as a classification entry
    # (see PIN_CLASSIFICATION_FIELDS) specifically so this one mapping also
    # projects a pin onto a scored item at injection time. Add ONE entry
    # here when the classification schema grows a field that needs to
    # survive onto a scored item — not a line in three separate hand-typed
    # dict literals (known_relevant's cache-hit path,
    # _merge_fresh_classifications(), fetch_news()'s pin-injection block).
    # Confirmed via direct trace (Sep 2026): three independently
    # maintained copy sites had silently diverged — pins were missing
    # kind, tier_reasoning, and confidence at various points; the
    # cache-refresh-promotion path was missing kind and uncertainty_score.
    # This map is the fix for that class of bug recurring one field at a
    # time, not just for the specific fields found so far.
    CLASSIFICATION_TO_ITEM_FIELDS = {
        'direction': 'gemini_direction',
        'tier': 'haiku_tier',
        'confidence': 'haiku_confidence',
        'tier_reasoning': 'haiku_tier_reasoning',
        'uncertainty_score': 'uncertainty_score',
        'kind': 'kind',
        'gate_pass': 'haiku_gate_pass',
        'reaction_only': 'reaction_only',
        'hard_keep': 'hard_keep',
        'hard_keep_override': 'hard_keep_override',
        # Event-identity fold (see _event_decide() Rule A): the item is the
        # same event as an earlier card — it rides that card's clock and is
        # never a separate vote in calculate_score().
        'event_folded': 'event_folded',
        # Replace-vs-drop stamp (see _geo_campaign_apply_fresh): True when
        # this article advanced its campaign record — a seed first_print or
        # a NEW FACT. Display uses it; scoring never reads it.
        'geo_advanced': 'geo_advanced',
        # Which event it folded into — lets the self-fold invariant
        # (_clear_self_folds()) check scored items and pins, not just the cache.
        'event_key': 'event_key',
        'clock_anchor': 'clock_anchor',
        'clock_hours': 'clock_hours',
    }
    # Same names as the map's keys — what a pin record carries forward,
    # unrenamed, from the classification that created it.
    PIN_CLASSIFICATION_FIELDS = tuple(CLASSIFICATION_TO_ITEM_FIELDS.keys())

    # App-layer EC fold (Sep 18 Warsh fix) — a recap/analysis article whose
    # only substance is reaction to an event the Economic Calendar pillar
    # ALREADY scored (this week's FOMC decision/press conference/SEP) must
    # not also open a second Geo score for the same event. Haiku cannot see
    # EC state, so this is a deterministic, code-side join computed fresh
    # every calculate_score() call — never persisted onto a pin or the
    # classification cache, since EC's own state (has an actual been
    # entered yet?) can change from cycle to cycle. EVENT-TYPE MATCH + SAME
    # MEETING WINDOW + EC ROW ALREADY HAS AN ACTUAL are decided mechanically
    # by _check_ec_fold() below; NO NEW FACT is NOT re-derived here — it is
    # Haiku's own first_print/follow_up judgment (see the FOMC /
    # RATE-DECISION RECAP RULE in the classification prompt), already
    # resolved onto item['kind'] by the time calculate_score() runs. Fold
    # triggers only when the matcher AND Haiku's kind agree.
    # One story, one owner — GENERAL, not FOMC-only (Opus audit rev. 2).
    # Any scheduled EC event EC actually scores can be the story Geo is
    # retelling: a CPI preview, a payrolls recap, a GDP reaction, an FOMC
    # decision. The fold anchors on (EC event title, date, class) from
    # EC's own calendar. Anchors are NARROW on purpose (V1):
    #   USD rows only (the EC cache is USD by construction — fetch() drops
    #   non-USD rows before they are cached), not in SCORING_EXCLUSIONS,
    #   and a scored type: a POLARITY title, the rate-decision family,
    #   SEP, the FOMC press conference, or a Fed Chair speech EC tagged
    #   bullish/bearish. Speeches EC never tagged, weekly claims rows EC
    #   doesn't score, and non-USD releases never anchor.
    # "SEP" is deliberately excluded as a bare token — \bsep\b also matches
    # the "Sep 18" date-abbreviation style common in headlines/timestamps,
    # which would false-positive the event-type match on unrelated September
    # news. "economic projections" below covers the legitimate case without
    # that collision. No person's name appears in any phrase list —
    # a name is never sufficient on its own to trigger a fold.
    EC_FOLD_WINDOW_DATA = (-4, +1)   # calendar days around scheduled data
    EC_FOLD_WINDOW_FOMC = (-7, +2)   # FOMC family + SEP
    EC_FOLD_WINDOW_SPEECH = (0, +1)  # a tagged Fed Chair speech
    # Acronyms allowed as phrases — whitelist only, not every all-caps
    # token: bare 'PMI' would match China/S&P PMI stories.
    EC_FOLD_ACRONYMS = frozenset({'CPI', 'PPI', 'PCE', 'GDP', 'FOMC', 'JOLTS', 'ISM', 'ADP'})
    # Headline paraphrases for the releases headlines actually use.
    # The FOMC family is NOT in this table: it is matched only by the
    # Fed-qualifier + rate-term rule below, because bare 'press
    # conference' / 'rate decision' / 'rate hike' match any government
    # or any central bank.
    EC_FOLD_TITLE_ALIASES = {
        'non-farm employment change': ('nonfarm payrolls', 'non-farm payrolls',
                                       'payrolls', 'jobs report'),
        'adp non-farm employment change': ('adp payrolls', 'adp jobs report'),
        'average hourly earnings': ('average hourly earnings', 'hourly earnings'),
        'consumer price index': ('consumer price', 'consumer prices'),
        'producer price index': ('producer price', 'producer prices'),
        'personal consumption': ('personal consumption',),
        'gross domestic product': ('gross domestic product',),
        'retail sales': ('retail sales',),
        'unemployment rate': ('unemployment rate', 'jobless rate'),
        'unemployment claims': ('jobless claims', 'initial claims'),
        'trade balance': ('trade deficit', 'trade gap'),
        'durable goods orders': ('durable goods',),
        'core pce price index': ('core pce', 'pce'),
        'jolts job openings': ('job openings',),
        'existing home sales': ('home sales',),
        'new home sales': ('home sales',),
        'ism manufacturing pmi': ('ism manufacturing', 'manufacturing pmi'),
        'ism services pmi': ('ism services', 'services pmi'),
    }
    # FOMC-family match: the HEADLINE must carry a Fed qualifier AND a
    # rate term. Chair surnames are the two most recent chairs; when the
    # chair changes, this list changes with it — it is a name, not a rule.
    EC_FOLD_FED_QUALIFIER_RE = re.compile(r'\b(fed|federal reserve|fomc|powell|warsh)\b')
    EC_FOLD_RATE_TERM_RE = re.compile(
        r'\b(rates?|hikes?|cuts?|raises?|lowers?|holds?|dot plot|dots|'
        r'projections|press conference|decision)\b')
    # A concrete new action — political or geopolitical — keeps an article
    # in Geo, whatever EC event it sits next to. Headline only, word
    # boundaries, verb forms (not nouns: no bare 'directive',
    # 'nomination', 'remove'). 'under fire' does not match (no verb).
    EC_FOLD_ACTION_PATTERNS = (
        r'\b(fires?|fired|ousts?|ousted|dismiss(es|ed)|resigns?|resigned|resignation)\b',
        r'\bimpeach\w*\b',
        r'\bnominates?|nominated\b',
        r'\bexecutive order\b',
        r'\bsigns?\b.*\b(bill|law)\b',
        r'\bpasses?\b.*\b(bill|legislation)\b',
        r'\blegislation\b',
        r'\bsubpoena\w*\b',
        r'\btariffs?\b',
        r'\bsanctions?\b',
        r'\bembargo\b',
        r'\bblockade\b',
        r'\b(strikes?|struck|attacks?|attacked|seizes?|seized|invades?|invasion|missiles?|ceasefire)\b',
    )

    @staticmethod
    def _ec_fold_title_phrases(title):
        """Phrases that identify a scheduled EC event in article text:
        the normalized title (suffixes like m/m, y/y, q/q stripped —
        dropped when it is a single generic word), any whitelisted
        acronym in it, and the alias list for that title."""
        t = (title or '').lower()
        for suf in (' m/m', ' y/y', ' q/q'):
            t = t.replace(suf, '')
        t = t.strip()
        phrases = set()
        if t and len(t.split()) > 1:
            phrases.add(t)
        for token in (title or '').replace('/', ' ').split():
            if token.upper() in GeopoliticalPipeline.EC_FOLD_ACRONYMS:
                phrases.add(token.lower())
        for key, aliases in GeopoliticalPipeline.EC_FOLD_TITLE_ALIASES.items():
            if t == key or t.startswith(key) or key in t:
                phrases.update(aliases)
        return phrases

    @staticmethod
    def _ec_fold_fomc_match(headline):
        """FOMC-family match: a Fed qualifier AND a rate term in the
        headline. Bare 'press conference' or 'rate hike' alone never
        matches — any government holds press conferences, any central
        bank hikes."""
        h = (headline or '').lower()
        return bool(GeopoliticalPipeline.EC_FOLD_FED_QUALIFIER_RE.search(h)
                    and GeopoliticalPipeline.EC_FOLD_RATE_TERM_RE.search(h))

    @staticmethod
    def _ec_fold_action(headline, item=None):
        """True when the headline reports a concrete new action (political
        or geopolitical) — such an article stays Geo's. Also honours a
        Haiku new_action judgment when present (736466b9, staged); an
        absent field falls back to keywords and can never silence
        anything on its own."""
        if item is not None and item.get('new_action') is True:
            return True
        h = (headline or '').lower()
        return any(re.search(pat, h) for pat in GeopoliticalPipeline.EC_FOLD_ACTION_PATTERNS)

    # Max articles per classify_relevance_batch() call before chunking
    # (see _classify_relevance_batch_chunked() below). Confirmed live,
    # 2026-09-23: a single 25-article batch failed all 3 retry attempts
    # with stop_reason='max_tokens' — this schema's per-article output
    # (summary + reason + reasoning + tier/direction/confidence/category/
    # gate_pass) is heavy enough that 25 genuinely overflows the output
    # budget, and _call_haiku_classify()'s retry logic cannot recover from
    # this failure mode at all (retrying the identical oversized prompt
    # against the identical token cap truncates the same way every time).
    # Set well under that demonstrated-unsafe value, not empirically tuned
    # against it — no live access to binary-search the real boundary from
    # here, so conservative headroom over precision.
    HAIKU_CLASSIFY_CHUNK_SIZE = 10

    # Scored EC titles, read from the EC pipeline itself so the fold never
    # drifts from what EC actually scores. Fallback is a local copy of the
    # POLARITY keys (base 35774cbd) if the import fails.
    EC_FOLD_POLARITY_FALLBACK = frozenset({
        'Non-Farm Employment Change', 'ADP Non-Farm Employment Change',
        'Unemployment Rate', 'Average Hourly Earnings m/m',
        'Core CPI m/m', 'CPI m/m', 'CPI y/y', 'Core CPI y/y',
        'Core PPI m/m', 'PPI m/m', 'PPI y/y', 'Core PPI y/y',
        'Core PCE m/m', 'PCE Price Index m/m', 'Core PCE Price Index m/m',
        'GDP q/q', 'Advance GDP q/q', 'Preliminary GDP q/q', 'Final GDP q/q',
        'ISM Manufacturing PMI', 'ISM Services PMI',
        'Retail Sales m/m', 'Core Retail Sales m/m',
    })
    EC_FOLD_FOMC_TITLES = frozenset({
        'Federal Funds Rate', 'FOMC Economic Projections', 'FOMC Press Conference',
    })

    @classmethod
    def _ec_fold_scored_titles(cls):
        try:
            from pipelines.economic_calendar import EconomicCalendarPipeline
            return (set(EconomicCalendarPipeline.POLARITY)
                    | set(EconomicCalendarPipeline.RATE_DECISION_EVENTS))
        except Exception:
            return set(cls.EC_FOLD_POLARITY_FALLBACK) | {'Federal Funds Rate'}

    def _load_ec_event_anchors(self):
        """(EC event title, date, class) triples from EC's own calendar —
        the "EC already owns this event" anchor set _check_ec_fold()
        checks new Geo articles against. Only rows EC actually scores:
        a POLARITY title, the rate-decision family, SEP, the FOMC press
        conference, or a Fed Chair speech EC tagged bullish/bearish.
        Everything else — unscored rows, weekly claims EC doesn't score,
        non-USD releases, speeches EC never tagged — never anchors.
        Scheduled dates count whether or not an actual is in yet (a
        preview is EC's story just as a recap is). The EC cache is USD
        by construction (fetch() drops non-USD rows before caching).
        Returns a sorted list of (title, 'YYYY-MM-DD', class) triples,
        class in {'data', 'fomc', 'speech'}. Read directly from the EC
        pillar's own persisted cache (same low-coupling pattern
        dashboard.py's _run_partial_refresh() already uses to read other
        pillars' caches) rather than threading EC state through
        fetch_news()'s call signature — Haiku never sees this, only this
        mechanical matcher does.

        SECOND SOURCE, MERGED IN — confirmed real, not fixed as a side
        effect of any prior change: the economic_calendar cache's `events`
        array only gains a manually-entered actual if that event row was
        already present in the cache at the moment
        ui/dashboard.py's manual-input-save route ran its in-place update
        (it loops over `ec_data.get('events', [])` and mutates the
        matching row — if the row isn't there, e.g. a genuinely quiet week
        with 0 EC events cached, the loop finds nothing and silently
        no-ops). The actual still lands in
        /data/permanent_manual_inputs.json (manual_input_pipeline's own
        permanent store) either way, but this method previously never read
        that file — so a same-day manual actual entered while the EC
        cache had no matching row was invisible to the fold matcher until
        the next full economic_calendar_pipeline.fetch() happened to
        re-run and merge it via apply_manual_inputs(). Reading
        permanent_manual_inputs.json directly here closes that gap without
        depending on the EC cache's row-mutation path or a fetch cycle
        landing first."""
        scored = self._ec_fold_scored_titles()
        try:
            from pipelines.economic_calendar import EconomicCalendarPipeline
            exclusions = set(EconomicCalendarPipeline.SCORING_EXCLUSIONS)
        except Exception:
            exclusions = {'FOMC Meeting Minutes', 'FOMC Statement'}
        anchors = set()

        def _anchor_class(title, row):
            if title in exclusions:
                return None
            if title in self.EC_FOLD_FOMC_TITLES:
                return 'fomc'
            if row.get('is_speech'):
                # Only a Fed Chair speech EC actually tagged directional.
                if (row.get('speaker_type') == 'Fed Chair'
                        and row.get('market_impact') in ('bullish', 'bearish')):
                    return 'speech'
                return None
            if title in scored:
                return 'data'
            return None

        try:
            ec_cached = cache.load('economic_calendar')
            events = ec_cached.get('data', {}).get('events', []) if ec_cached else []
        except Exception as e:
            pulse_logger.log(f"⚠️ EC fold — failed to load economic_calendar cache: {e}", level="WARNING")
            events = []
        for e in events:
            title = e.get('title') or ''
            event_date = e.get('event_date', '')
            if not title or not event_date:
                continue
            cls = _anchor_class(title, e)
            if cls:
                anchors.add((title, event_date, cls))

        try:
            from pipelines.manual_input import manual_input_pipeline
            manual_inputs = manual_input_pipeline.get_inputs()
        except Exception as e:
            pulse_logger.log(f"⚠️ EC fold — failed to load permanent_manual_inputs.json: {e}", level="WARNING")
            manual_inputs = {}
        for key, entry in manual_inputs.items():
            actual = entry.get('actual') if isinstance(entry, dict) else None
            if actual in (None, '', 'Pending', 'N/A'):
                continue
            # Key is 'Title::YYYY-MM-DD' when saved with an event_date, or
            # bare 'Title' (legacy / no event_date at save time) otherwise.
            title, _, event_date = key.partition('::')
            if not title:
                continue
            if not event_date:
                # No event_date on the manual entry itself — fall back to
                # its save timestamp's date so a real entered actual still
                # anchors the fold instead of being silently dropped.
                ts = entry.get('timestamp', '')
                event_date = ts[:10] if ts else ''
            if not event_date:
                continue
            # Manual rows carry no speaker/market_impact fields here; a
            # manual actual means EC scored it, so class it by title.
            if title in exclusions:
                continue
            cls = 'fomc' if title in self.EC_FOLD_FOMC_TITLES else ('data' if title in scored else None)
            if cls:
                anchors.add((title, event_date, cls))

        if not anchors:
            pulse_logger.log("⚠️ EC fold inactive — no EC anchors (cache stale/empty); Geo scoring unfolded")
        else:
            pulse_logger.log(f"EC fold: {len(anchors)} anchors")
        return sorted(anchors)

    def _load_ec_fomc_anchors(self):
        """Back-compat: the old FOMC-only loader, now the dates of the
        general anchor set."""
        return sorted({date for _, date, _ in self._load_ec_event_anchors()})

    def _ec_fold_matches(self, item, ec_anchors):
        """Sections (a)-(c) of the app-layer EC fold ONLY — event phrase
        match against a specific scored EC event, same window, EC owns
        the event. No reference to kind/condition (d) here, and no
        action-exception here either — callers apply those. Shared by:
          - _check_ec_fold() (ingest-time — ALSO gates on Haiku's fresh
            kind judgment for condition (d), see that method), and
          - _reevaluate_pinned_ec_folds() (the pin re-evaluation pass —
            which applies the same headline action keep-list, see there).
        Returns (event_date, headline_matched) on a match, or None.
        headline_matched says whether the identifying phrase (or the
        FOMC qualifier+term pair) was found in the HEADLINE — a
        first_print folds only on a headline match; a follow_up may
        match anywhere in the text. Never keys on a person's name
        alone — no names appear in any phrase list this checks."""
        if not ec_anchors:
            return None
        headline = (item.get('headline', '') or '')
        text = f"{headline} {item.get('description', '')} {item.get('summary', '')}".lower()
        headline_lower = headline.lower()
        article_date_str = (
            (item.get('published_at') or '').strip()
            or (item.get('date') or '').strip()
            or (item.get('timestamp') or '').strip()
        )
        parsed = self._pin_parsed_timestamp(article_date_str)
        if parsed is None:
            return None  # fail closed — can't confirm the window
        windows = {
            'data': self.EC_FOLD_WINDOW_DATA,
            'fomc': self.EC_FOLD_WINDOW_FOMC,
            'speech': self.EC_FOLD_WINDOW_SPEECH,
        }
        best = None
        for title, event_date_str, cls in ec_anchors:
            try:
                event_dt = datetime.strptime(event_date_str, '%Y-%m-%d').replace(tzinfo=timezone.utc)
            except (ValueError, TypeError):
                continue
            lo, hi = windows.get(cls, self.EC_FOLD_WINDOW_DATA)
            if not (event_dt + timedelta(days=lo) <= parsed <= event_dt + timedelta(days=hi)):
                continue  # (b) — outside this event's window
            phrases = self._ec_fold_title_phrases(title)
            headline_match = any(self._keyword_matches(headline_lower, ph) for ph in phrases)
            text_match = headline_match or any(self._keyword_matches(text, ph) for ph in phrases)
            if cls == 'speech' and not text_match:
                # A tagged Fed Chair speech: the Chair's name (or Fed/FOMC)
                # in the headline, inside the (0,+1) window, is the speech.
                if self.EC_FOLD_FED_QUALIFIER_RE.search(headline_lower):
                    headline_match = True
                    text_match = True
            if cls == 'fomc' and not text_match:
                # FOMC family: headline must carry a Fed qualifier AND a
                # rate term; bare 'press conference' / 'rate hike' never match.
                if self._ec_fold_fomc_match(headline):
                    headline_match = True
                    text_match = True
            if not text_match:  # (a)
                continue
            # Nearest-dated anchor wins the log, not the first in sorted order.
            if best is None or abs((parsed - event_dt).days) < best[2]:
                best = (event_date_str, headline_match, abs((parsed - event_dt).days))
        if best is None:
            return None
        return best[0], best[1]

    def _check_ec_fold(self, item, ec_anchors):
        """Section 2 app-layer fold (ingest-time). ALL of the following
        must hold:
          (a)+(b)+(c) — mechanical, see _ec_fold_matches() above. (b) is
              per class: data (-4,+1), FOMC (-7,+2), tagged Fed Chair
              speech (0,+1), so a PREVIEW folds just as a recap does,
              for any scored EC event.
          (d) NO NEW FACT — a follow_up folds on a text match; a
              first_print folds ONLY on a headline match AND with no
              concrete new action in the headline (see _ec_fold_action).
              A preview/recap of the scheduled event is EC's story, and
              EC scores the event itself when it lands. A first_print
              reporting a concrete new political or geopolitical action
              never folds — that is Geo's story.
        """
        matched = self._ec_fold_matches(item, ec_anchors)
        if matched is None:
            return False
        _, headline_match = matched
        if self._ec_fold_action(item.get('headline', ''), item):
            return False
        if item.get('kind') == 'follow_up':
            return True  # (d) — Haiku's own call, not re-derived here
        return bool(headline_match)

    _EC_SURVEY_PHRASES = (
        'consumer confidence',
        'consumer optimism',
        'conference board',
        'present situation index',
        'expectations index',
        'university of michigan',
        'u. of m.',
        'umich',
        'michigan consumer',
        'jolts',
        'jobless claims',
        'initial claims',
        'continuing claims',
        'adp employment',
        'adp non-farm',
        'adp nonfarm',
        'ism manufacturing',
        'ism services',
        'purchasing managers',
    )
    _EC_SURVEY_CUES = (
        'confidence', 'optimism', 'sentiment', 'survey', 'index',
        'actual', 'forecast', 'expected', 'consensus', 'miss', 'beat',
        'points', 'lowest since', 'highest since',
    )

    # Jobs prints (NFP / payrolls) are EC-owned like the survey prints
    # above: never a geo card, never geo identity, never a geo vote. Kept
    # only when the same text reports a NEW geo/policy action the print
    # merely accompanies.
    _EC_JOBS_PRINT_RE = re.compile(
        r'\b(?:non-?farm payrolls?|payrolls?|jobs report|nfp|employment report)\b'
        r'|\b(?:economy|employers|u\.s\.|us) (?:added|shed|lost|created) (?:just |only |a mere )?[\d,.]+k? jobs\b')
    _EC_JOBS_PRINT_VETO_RE = re.compile(
        r'\b(?:tariffs?|sanctions?|ban(?:s|ned)?|strikes?|missiles?|ceasefire|troops|embargo|'
        r'executive order|export controls?|blockade|invasion)\b')

    def _is_ec_survey_recap(self, item):
        if not isinstance(item, dict):
            text = str(item or '').lower()
        else:
            text = ' '.join([
                str(item.get('headline') or ''),
                str(item.get('description') or ''),
                str(item.get('summary') or ''),
                str(item.get('title') or ''),
            ]).lower()
        if not text.strip():
            return False
        if self._EC_JOBS_PRINT_RE.search(text) and not self._EC_JOBS_PRINT_VETO_RE.search(text):
            return True
        if not any(p in text for p in self._EC_SURVEY_PHRASES):
            return False
        return any(c in text for c in self._EC_SURVEY_CUES)

    # Isolated civil-aviation incidents (cockpit fights, foiled hijacks,
    # diverted airliners) are not market domain — Sep 30 Flydubai FZ1073 miss.
    # Word-boundary regex so 'oil' never hits 'turmoil', 'plane' never 'planet'.
    _AVIATION_PHRASE_RE = re.compile(r'\b(?:' + '|'.join((
        r'fly ?dubai',
        r'fz ?1073',
        r'violent incidents? between pilots',
        r'(?:fights?|clash(?:es)?) between pilots',
        r'pilots? (?:was |were )?stabb(?:ed|ing)',
        r'stabb(?:ed|ing) the (?:pilot|captain)',
        r'cockpit stabb?(?:ed|ing|s)?',
        r'cockpit assaults?',
        r'cockpit fights?',
        r'hijack(?:s|ed|er|ers|ing)?',
        r'unlawful interference',
        r'squawk(?:s|ed|ing)? 7500',
        r'7500 squawk',
        r'flights? (?:was |were )?diverted',
        r'diverted flights?',
        r'emergency landings?',
        r'passengers recount(?:s|ed|ing)?',
        r'passengers (?:overcame|subdued)',
        r'(?:attempted|tried) to crash the plane',
    )) + r')\b')
    _AVIATION_CUE_RE = re.compile(
        r'\b(?:pilots?|co-?pilots?|copilots?|captains?|cockpits?|passengers?|'
        r'airlines?|flights?|aircraft|planes?|diverted|landings?|airports?)\b'
    )
    _AVIATION_VETO_RE = re.compile(
        r'\b(?:hormuz|strait of hormuz|oil|pipelines?|tankers?|sanctions|tariffs?|'
        r'ban on imports|ceasefires?|nato|troop deployments?|army expansion|'
        r'mobili[sz]ations?|missile strikes? on infrastructure|'
        r'airspace closed by government order|no-fly zones? declared|'
        # Concept widening of the two phrases above so real war copy
        # ("missile barrage", "airspace closes", "airstrikes") vetoes too.
        r'airspace|missiles?|air ?strikes?|drone strikes?|no-fly)\b'
    )

    def _is_aviation_incident(self, item):
        if not isinstance(item, dict):
            text = str(item or '').lower()
            veto_text = text
        else:
            text = ' '.join([
                str(item.get('headline') or ''),
                str(item.get('description') or ''),
                str(item.get('summary') or ''),
                str(item.get('title') or ''),
            ]).lower()
            # Veto reads the article's own text only, not Haiku's `summary` —
            # the live FZ1073 pin's summary invented "Oil and broad risk
            # sentiment face near-term uncertainty", which would otherwise
            # veto the very card this reject exists to catch.
            veto_text = ' '.join([
                str(item.get('headline') or ''),
                str(item.get('description') or ''),
                str(item.get('title') or ''),
            ]).lower()
        if not text.strip():
            return False
        if not self._AVIATION_PHRASE_RE.search(text):
            return False
        if not self._AVIATION_CUE_RE.search(text):
            return False
        if self._AVIATION_VETO_RE.search(veto_text):
            return False
        return True

    # Late official attribution of an already-public incident (Sep 30 miss:
    # PM Burnham naming Iran on the Sunday RAF Fairford incident, 3 days on)
    # is follow_up 24h max Tier 3, never first_print 48h Tier 2. Applied as
    # Rule C inside _event_decide() so it runs after Haiku, before pin/score.
    _LATE_ATTRIBUTION_SITE_RE = re.compile(
        r'\b(?:raf fairford|fairford|incident near air base|played a part|'
        r'strong indications|believes iran was involved|we believe iran)\b'
    )
    _LATE_ATTRIBUTION_VERB_RE = re.compile(
        r'\b(?:believes|believed|indications|played a part|involved|'
        r'foreign actor|linked to|suspects iran)\b'
    )
    _LATE_ATTRIBUTION_KINETIC_RE = re.compile(
        r'\b(?:struck|bombed|bombing|explosions?|missiles?|drone hits?|killed|'
        r'airspace closed|no-fly|signed|deployed|ban effective)\b'
    )

    def _is_late_attribution(self, item):
        # Reads headline + description + title only. Haiku's `summary` is
        # excluded from match AND veto (same choice as the aviation veto):
        # summaries paraphrase background ("a U.S. air base used for strikes
        # on Iran") and can carry kinetic words like 'missile' that are not
        # new facts in THIS article.
        if not isinstance(item, dict):
            text = str(item or '').lower()
        else:
            text = ' '.join([
                str(item.get('headline') or ''),
                str(item.get('description') or ''),
                str(item.get('title') or ''),
            ]).lower()
        if not text.strip():
            return False
        if not self._LATE_ATTRIBUTION_SITE_RE.search(text):
            return False
        if not self._LATE_ATTRIBUTION_VERB_RE.search(text):
            return False
        if self._LATE_ATTRIBUTION_KINETIC_RE.search(text):
            return False
        return True

    @staticmethod
    def _late_attribution_locked(record):
        return 'late_attribution' in str((record or {}).get('event_rule') or '')

    @staticmethod
    def _late_attribution_tier(direction, tier):
        if direction in ('bullish', 'bearish') or tier in (1, 2):
            return 3
        return tier

    # Tier-claim patterns for the reasoning/tier consistency check.
    # Second alternative: a cap stated without "tier" right before the digit
    # ("tier is capped at 2" — the Oct 31 Hormuz tanker card, stored Tier 1).
    _TIER_CLAIM_RE = re.compile(r'\btier\s*([123])\b|\bcapped\s+at\s+(?:tier\s*)?([123])\b', re.IGNORECASE)
    _TIER_NEG_RE = re.compile(r"\b(?:not|n\'t|no|never|rather\s+than|instead\s+of)\b[\w\s]{0,14}$", re.IGNORECASE)

    @staticmethod
    def _reasoning_tier_claim(reasoning):
        """Affirmative tier claim in Haiku's free-text reasoning, if any.

        Haiku returns both a structured `tier` and free-text `reasoning`;
        the two have disagreed in production ("Tier 1 catalyst" prose with
        tier=2 on the Oct 14 Houthis/Saudi pin). A bare regex would misread
        negations ("Not Tier 1 because no active kinetic conflict") and
        comparative rejections ("Tier 2 rather than Tier 1" — the first
        mention is the verdict, the second is the rejected alternative),
        so a claim only counts when not negated in the preceding words. When
        several affirmative claims exist, the last one wins — reasoning
        typically concludes with the final tier ("downgraded from Tier 1
        to Tier 2"). Returns 1, 2, 3, or None.
        """
        text = str(reasoning or '')
        claimed = None
        for m in GeopoliticalPipeline._TIER_CLAIM_RE.finditer(text):
            before = text[max(0, m.start() - 18):m.start()]
            if GeopoliticalPipeline._TIER_NEG_RE.search(before):
                continue
            claimed = int(m.group(1) or m.group(2))
        return claimed

    def _reevaluate_pinned_ec_folds(self):
        """Code-only pass over currently-pinned stories, run on every
        fetch() call regardless of whether a live TheNewsAPI fetch happens
        this cycle. Closes the gap the ingest-time fold above doesn't
        touch: that fold only ever runs against a NEW article's fresh
        Haiku kind; the only thing that can change an EXISTING pin's
        stored kind afterward is the reactive two-agreeing-merges
        duplicate-merge path (_refresh_pin_classification()), which
        requires a NEW matching article to show up at all. A pin sitting
        alone with nothing new published about it never got re-evaluated
        — exactly what happened to the Sep 18 Warsh pin and the Sep 15
        NBC pin. No Haiku call here — never re-prompts Haiku on every pin.

        CONDITION (d) FOR THIS PASS, STATED EXPLICITLY (per instruction —
        not left to be inferred): unlike ingest-time classification, this
        pass does NOT require the pin's own stored kind to already be
        'follow_up' before folding it. It uses ONLY the mechanical
        (a)-(c) match (_ec_fold_matches()) as sufficient grounds to
        correct a pin's kind. This is a deliberate deviation from "use
        the pin's stored kind for (d)" — reasoned as follows, not slipped
        in quietly:
          - Every pin currently on record was classified before this fold
            mechanism existed at all. Its stored kind reflects Haiku's
            judgment in a world where "does EC already own this event"
            was never asked — unlike a freshly-classified article under
            the CURRENT prompt, whose kind IS a meaningful signal for (d)
            precisely because the prompt now explicitly asks Haiku to
            weigh this exact pattern (see the FOMC / RATE-DECISION RECAP
            RULE). A legacy pin's stored kind is not evidence either way.
          - Requiring stored kind == 'follow_up' here would make this
            pass a structural no-op for every pin that predates the fold
            (i.e. every pin that exists today) — it could never correct
            the Sep 18/Sep 15-style pins this fix exists to catch, which
            is the literal acceptance criterion (test A: no new article,
            pin alone must still be corrected).
          - This is NOT a new string-based "no new fact" re-derivation —
            no new phrase list or NLP heuristic is added beyond (a),
            which was already approved for the ingest-time fold.
        KNOWN LIMITATION, stated plainly: this means the pass cannot
        distinguish "a pure recap" from "a sharp new fact that also
        happens to name the scheduled event and falls in the same date
        window" — only a live Haiku read of the article text can make
        that call reliably. This pass therefore applies the same two
        guards as ingest-time: the headline action keep-list, and the
        first-print headline-match rule. A legacy pin's stored kind is
        still not evidence either way (see above), so a follow_up pin
        folds on a text match while a first_print pin needs a headline
        match — the same split _check_ec_fold() makes.

        "Score before/after" is logged at the pinned-set level (this
        pass's own calculate_score() over the pin list alone, before vs
        after any corrections) — not a full pillar total, since live
        articles for this cycle aren't fetched yet at this point in
        fetch(), and not a per-pin score, since that would require
        pulling calculate_score()'s inline tier/confidence/sign math out
        into its own reusable function — a larger refactor than this fix
        calls for. Flagging this interpretation explicitly rather than
        letting it pass unstated.
        """
        try:
            pins = self.load_pinned_stories()
        except Exception as e:
            pulse_logger.log(f"⚠️ Pin EC-fold re-evaluation — failed to load pins: {e}", level="WARNING")
            return
        if not pins:
            return
        ec_anchors = self._load_ec_event_anchors()
        score_before = self.calculate_score([dict(p) for p in pins], [])
        changed = False
        for pin in pins:
            headline = pin.get('headline', '(untitled)')
            old_kind = pin.get('kind', 'first_print')
            matched = self._ec_fold_matches(pin, ec_anchors)
            # Same rules as ingest-time: a headline action keeps the pin in
            # Geo, and a first_print pin folds only on a headline match.
            # (V4: the old pass folded any (a)-(c) match, so it could
            # silence a pinned action story ingest-time had kept.)
            fold = False
            if matched is not None and not self._ec_fold_action(headline, pin):
                matched_date, headline_match = matched
                fold = old_kind == 'follow_up' or bool(headline_match)
            if fold and old_kind != 'follow_up':
                pin['kind'] = 'follow_up'
                changed = True
                pulse_logger.log(
                    f"🔗 Pin EC-fold re-evaluation | '{headline[:60]}' | matched EC {matched_date} | "
                    f"kind {old_kind} → follow_up (now excluded from score)"
                )
            elif matched is not None:
                pulse_logger.log(
                    f"🔗 Pin EC-fold re-evaluation | '{headline[:60]}' | matched EC {matched[0]} | "
                    f"kind already follow_up, no change"
                )
            else:
                pulse_logger.log(
                    f"🔗 Pin EC-fold re-evaluation | '{headline[:60]}' | no_ec_match | "
                    f"kind unchanged ({old_kind})"
                )
        if changed:
            self.save_pinned_stories(pins)
            score_after = self.calculate_score([dict(p) for p in pins], [])
            pulse_logger.log(
                f"🔗 Pin EC-fold re-evaluation — pinned-set score {score_before} → {score_after}"
            )

    def _apply_classification_fields(self, item, source):
        """Copy CLASSIFICATION_TO_ITEM_FIELDS from `source` (a
        gemini_cache entry or a pin record — both use the classification's
        own field names) onto `item` (a scored item dict). Single source
        of truth for known_relevant's cache-hit path,
        _merge_fresh_classifications(), and fetch_news()'s pin-injection
        block."""
        for src_field, item_field in self.CLASSIFICATION_TO_ITEM_FIELDS.items():
            val = source.get(src_field)
            if val is not None:
                item[item_field] = val

    def __init__(self):
        # Event memory (see _apply_event_rules()) — one lock serializes the
        # fetch_news() pass and background classify threads on
        # /data/geo_event_memory.json; _event_logged dedupes the per-article
        # skip lines so they print once per process, not every cycle.
        self._event_memory_lock = threading.Lock()
        self._event_logged = set()
        self.timezone = pytz.timezone(TIMEZONE)
        self.cache_key = "geopolitical"
        api_key = os.environ.get('ANTHROPIC_API_KEY', '')
        if not api_key:
            pulse_logger.log("⚠️ ANTHROPIC_API_KEY not set — Haiku classification will be unavailable", level="WARNING")
            self.anthropic_client = None
        else:
            self.anthropic_client = anthropic.Anthropic(api_key=api_key)
        self.pinned_store_file = "/data/pinned_stories.json"
        self.headers = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36'}
        self.sentiment_analyzer = hf_pipeline("sentiment-analysis", model=SENTIMENT_MODEL)
        self._ensure_geo_blocklist()
        self._seed_classifications()
        self._purge_blocked_from_cache()
        self.reconcile_stored_tier_claims()
        # One served-list baseline after store heals; main.py may call again
        # after hard-keep reconcile (guarded no-op if already logged).
        self.log_startup_baseline()
        self.market_keywords = [
            'federal reserve', 'fomc', 'interest rate', 'interest rates',
            'rate hike', 'rate hikes', 'rate cut', 'rate cuts',
            'powell', 'inflation', 'cpi', 'ppi', 'gdp', 'jobs report', 'nonfarm',
            'tariff', 'tariffs', 'trade war', 'trade wars',
            'sanctions', 'sanction', 'sanctioned', 'sanctioning',
            'debt ceiling', 'government shutdown',
            'treasury', 'federal budget', 'deficit',
            'war', 'wars', 'military', 'nuclear',
            'attack', 'attacks', 'attacked', 'attacking',
            'missile', 'missiles', 'troops',
            'invasion', 'invade', 'invades', 'invaded', 'invading',
            'ceasefire', 'peace deal', 'peace deals',
            'escalation', 'escalate', 'escalates', 'escalated', 'escalating',
            'strait of hormuz',
            'iran', 'russia', 'china', 'nato', 'israel', 'ukraine',
            'recession', 'unemployment', 'oil price', 'oil prices', 'energy crisis',
            'supply chain', 'bank failure', 'bank failures',
            'default', 'defaulted', 'defaulting', 'currency crisis',
            'stock market', 'market crash', 'bear market', 'bull market',
            # Tech/AI mega-deal terminology — deliberately does NOT include
            # bare company/ticker names (see self.company_keywords below).
            # A priority company name alone must be paired with one of THESE
            # words to satisfy Layer 2 — a bare mention is not enough, or
            # every routine company story (a product launch, an earnings
            # beat, an executive hire) would clear this gate purely by
            # naming one of those companies, regardless of subject matter.
            'deal', 'deals', 'partnership', 'partnerships',
            'billion', 'billions', 'chip', 'chips', 'capex',
            'ai infrastructure',
            'acquisition', 'acquisitions', 'acquire', 'acquires', 'acquired',
            'merger', 'mergers', 'merge', 'merges', 'merged',
            # Mega-cap regulatory/legal outcome terminology
            'settlement', 'settlements', 'lawsuit', 'lawsuits',
            'verdict', 'verdicts', 'fined', 'fines',
            'judgment', 'judgments', 'judgement', 'judgements',
            'antitrust'
        ]
        # Priority tech/AI mega-cap companies + tickers. NOT part of
        # market_keywords above — a bare mention of one of these alone does
        # NOT satisfy is_market_relevant()'s Layer 2 allowlist. It must
        # appear alongside an actual market_keyword (a deal, capex,
        # regulatory, or macro term) in the same text. This is what let a
        # pure product-feature story ("Apple releases test of redesigned
        # Siri AI before iPhone 18 hits stores this week") clear Gate 1
        # purely by naming "Apple," with no requirement that the story be
        # about a deal, capex commitment, or regulatory action.
        self.company_keywords = [
            'nvidia', 'nvda', 'apple', 'aapl', 'microsoft', 'msft',
            'alphabet', 'googl', 'google', 'amazon', 'amzn', 'meta',
            'broadcom', 'avgo', 'amd', 'intel', 'intc',
            'taiwan semiconductor', 'tsm', 'coreweave',
        ]
        self.ignore_keywords = [
            # CNBC investment commentary
            'investing club', 'war beneficiary stock', 'jim cramer', 'cramer',
            'we\'re adding', 'we like the message', 'top 10 things to watch',
            'portfolio buy', 'portfolio sell', 'charitable trust',
            # Entertainment & celebrity
            'saturday night live', 'snl', 'comedy', 'movie', 'film', 'music',
            'album', 'concert', 'celebrity', 'oscars', 'grammy', 'emmy',
            'savannah guthrie', 'hoda kotb', 'today show', 'morning show',
            'taylor', 'kardashian', 'epstein', 'true crime',
            # Sports
            'sports', 'nba', 'nfl', 'nhl', 'mlb', 'soccer', 'football',
            'basketball', 'baseball', 'tennis', 'golf tournament',
            # Retail & consumer
            'prime day', 'spring sale', 'black friday', 'cyber monday',
            'walmart deals', 'amazon deals', 'shopping deals',
            'retail earnings', 'burritos', 'holiday shopping',
            # Local & crime
            'sheriff', 'local police', 'murder trial', 'missing person',
            'california court', 'county court', 'city council',
            # Opinion & advice
            'market timing', 'missing best days', 'long term investing',
            'retirement planning', 'personal finance tips', 'how to invest',
            'warren buffett says hold', 'buy and hold',
            # Tech that isnt market moving
            'ai startup', 'venture capital', 'vc funding', 'app launch',
            'software update', 'new feature', 'product launch',
            # Misc noise
            'fashion', 'travel', 'food', 'recipe', 'weather',
            'bitcoin drops', 'crypto crash', 'nft', 'dogecoin', 'altcoin',
            'constitutional', 'historical background', 'legal analysis',
            'tax resistance', 'ice protests',
            'epstein', 'jeffery epstein', 'ghislaine',
            # Awards & non-market events
            'honorary degree', 'awarded degree', 'awarded honorary',
            'wins award', 'receives award', 'lifetime achievement',
            'hall of fame', 'named ambassador', 'appointed ambassador',
            'named honorary', 'commencement', 'graduation',
            # Political non-market
            'campaign rally', 'reelection campaign', 'polling numbers',
            'approval rating', 'fundraiser', 'political ad',
            # Human interest
            'charity', 'donation', 'philanthropy', 'volunteering',
            'community service', 'humanitarian award',
            # Opinion & Commentary
            'investing club subscribers', 'sunday column for investing',
            'cramer argues', 'jim cramer argues', 'according to cramer',
            'mad money', 'fast money', 'options action', 'halftime report',
            # Market Advice/Tips (not news)
            "here's why you should", "here's what to do", 'what investors should',
            'how to play', 'best stocks to buy', 'top stocks', 'stocks to watch', 'buy the dip',
            # Earnings that aren't macro-moving
            'quarterly earnings beat', 'quarterly earnings miss', 'revenue guidance',
            'eps beat', 'eps miss',
            # Lifestyle/Consumer disguised as business
            'dream home', 'luxury real estate', 'mansion', 'yacht',
            'billionaire lifestyle', 'net worth revealed', 'richest people', 'wealthiest',
            # Crypto noise
            'bitcoin price today', 'ethereum price', 'crypto rally', 'altcoin',
            'memecoin', 'dogecoin', 'shiba inu', 'nft mint',
            # Investor commentary
            'warren buffett says', 'buffett says', 'berkshire hathaway', 'charlie munger',
            'sold too soon', 'flags tiny new buy', 'making calls on investments', 'still making calls',
            'barbie', 'dreamhouse', 'roller-skating', 'dream fest',
            'warehouse event', 'nightmare warehouse',
            # Political commentary without market impact
            'senator slams', 'sen. warren', 'warren slams',
            'slams trump', 'slams administration',
            'pressuring eu', 'tech regulations',
            'relaxing regulations', 'eu regulations',
            'congress slams', 'lawmaker slams',
            'representative slams', 'politician slams',
            # General political noise
            'pressuring allies', 'diplomatic spat',
            'strongly condemns', 'harshly criticizes',
            'blasts white house', 'attacks policy',
            # Single company labor/HR news
            'award bonuses', 'bonuses to baristas', 'expand tipping',
            'turnaround efforts', 'employee experience',
            'customer experience', 'barista', 'tipping policy',
            'corporate turnaround', 'store closures',
            'layoffs at', 'hiring freeze', 'return to office',
            'work from home policy', 'corporate restructuring',
            # Market navigation/advice disguised as news
            'how to navigate', 'how to invest during',
            'what investors should do', 'navigating the confusion',
            'navigating uncertainty', 'how to protect',
            'investor playbook', 'what to do now',
            'mood of the stock market',
            # Corporate surcharge and price reaction (echo events)
            'fuel surcharge', 'logistics surcharge', 'adds surcharge',
            'adding surcharge', 'energy surcharge', 'war surcharge',
            'raises prices due', 'higher prices due to',
        ]

    # ── Gemini AI Relevance Classifier ─────────────────────────────────────

    def _fetch_and_stamp_articles(self, articles):
        """Parallel-fetch each article's full text (15s wall-clock cap,
        falls back to description on timeout/failure), stamping
        `_text_source`/`_full_text` onto each article dict in place.
        Called by classify_relevance_batch()."""
        # Fetch article URLs in parallel — sequential fetching at up to 24 s/URL
        # (fetch_with_retry default retries × 8 s timeout) accumulates to 240+ s
        # for a 10-article batch, stalling or killing the Haiku call entirely.
        def _fetch_one(art):
            return self.fetch_full_article(art.get('link', ''), art.get('description', ''))

        results_map = {i: articles[i].get('description', '') for i in range(len(articles))}
        text_source_map = {i: 'description_fallback' for i in range(len(articles))}
        executor = concurrent.futures.ThreadPoolExecutor(max_workers=min(len(articles), 6))
        future_to_idx = {executor.submit(_fetch_one, art): i for i, art in enumerate(articles)}
        try:
            for future in concurrent.futures.as_completed(future_to_idx, timeout=15):
                idx = future_to_idx[future]
                try:
                    fetched = future.result()
                    results_map[idx] = fetched
                    # Mark as full_text only when fetch_full_article() returned something
                    # substantively different from the description fallback.
                    if fetched and fetched != articles[idx].get('description', ''):
                        text_source_map[idx] = 'full_text'
                except Exception:
                    pass  # keep description_fallback for this URL
        except concurrent.futures.TimeoutError:
            timed_out = sum(1 for f in future_to_idx if not f.done())
            if timed_out:
                pulse_logger.log(
                    f"⚠️ Article URL fetch — {timed_out} URL(s) timed out, falling back to description",
                    level="WARNING"
                )
        finally:
            executor.shutdown(wait=False)  # don't block on threads still running after timeout

        # Stamp each article so callers can write text_source into gemini_cache,
        # and so callers (update_pinned_store(), background_classify()'s
        # gemini_cache write) can persist the STORED full text for later
        # forced reclassification (see force_reclassify()) — never re-fetched
        # from story_url at reclassify time, since pages get edited,
        # paywalled, or redirected after the fact.
        for i, article in enumerate(articles):
            desc = article.get('description', '') or ''
            if text_source_map[i] == 'full_text' and desc.strip():
                junk = _geo_fetched_text_junk(results_map[i], article.get('headline', ''))
                if junk:
                    pulse_logger.log(
                        f"GEO TEXT FALLBACK | reason={junk} | src=description_fallback_junk | "
                        f"fetched={len(results_map[i] or '')}ch desc={len(desc)}ch | "
                        f"headline={(article.get('headline') or '')[:90]}")
                    results_map[i] = desc
                    text_source_map[i] = 'description_fallback_junk'
            article['_text_source'] = text_source_map[i]
            article['_full_text'] = results_map[i]

    def classify_relevance_batch(self, articles):
        """Use Claude Haiku to classify articles with full article context and generate clean summaries."""
        if not articles:
            return []
        if self.anthropic_client is None:
            pulse_logger.log("⚠️ Haiku unavailable — keyword-only scoring in effect for unclassified articles", level="WARNING")
            return []

        self._fetch_and_stamp_articles(articles)

        # Build batch input
        article_list = ""
        for i, article in enumerate(articles):
            desc = ' '.join((article.get('description') or '').split())
            desc_line = f"   DESCRIPTION: {desc}\n" if desc and desc != ' '.join((article['_full_text'] or '').split()) else ''
            article_list += f"{i+1}. TITLE: {article['headline']}\n{desc_line}   FULL TEXT: {article['_full_text']}\n\n"

        prompt = self._build_classification_prompt(article_list)
        return self._call_haiku_classify(prompt)

    def _classify_relevance_batch_chunked(self, articles, chunk_size=None):
        """Chunked wrapper around classify_relevance_batch() — same output
        contract (a list of dicts with a 1-based 'id' matching `articles`'
        order, remapped back to global indices), safe for a live batch of
        any size.

        REAL BUG THIS FIXES, confirmed live 2026-09-23: a single
        classify_relevance_batch() call on a 25-article batch failed all 3
        retry attempts with stop_reason='max_tokens'. Retrying the
        identical oversized prompt against the identical token cap
        truncates the same way every time, so _call_haiku_classify()'s
        existing retry logic cannot recover from this failure mode at all
        — confirmed by the observed "failed every attempt" behavior, not
        just reasoned about. The whole cycle's new_items then classifies
        as [], background_classify()'s `if classifications:` gate skips
        every write for that cycle, and since gemini_classifications.json
        is append-only (nothing ever deletes a key), those headlines
        simply retry as "new" again next cycle — a real, usually
        self-healing, live-scoring DELAY on exactly the heavy-news days
        when timely classification matters most, not a permanent loss.

        Chunks never span a fetch_full_article() network fetch twice —
        classify_relevance_batch() calls _fetch_and_stamp_articles() on
        each chunk itself, stamping _full_text/_text_source onto the SAME
        dict objects passed in (this method deliberately does not copy
        `articles`), so callers holding the original list still see the
        stamps land correctly regardless of chunking.

        Shared by fetch_news()'s live path and daily_relevance_revalidation()
        — both call this same underlying function with the same output
        schema, so they carry the same overflow risk and now share the
        same fix and the same chunk-size constant, instead of two
        independent choices that could silently drift apart (this was
        previously a real gap: daily_relevance_revalidation() already
        hand-rolled its own chunking loop at a different, larger size —
        same risk, just far less frequently observed there since it runs
        once a day against shorter cached-summary context, not every 5
        minutes against full article text)."""
        if not articles:
            return []
        size = chunk_size or self.HAIKU_CLASSIFY_CHUNK_SIZE
        chunks = [articles[i:i + size] for i in range(0, len(articles), size)]
        if len(chunks) > 1:
            pulse_logger.log(
                f"🔀 Haiku classify — {len(articles)} article(s) split into {len(chunks)} chunk(s) "
                f"of up to {size} (avoids the max_tokens truncation a single oversized batch can hit)"
            )
        merged = []
        offset = 0
        for idx, chunk in enumerate(chunks, start=1):
            results = self.classify_relevance_batch(chunk)
            if not results and chunk:
                pulse_logger.log(
                    f"⚠️ Haiku classify — chunk {idx}/{len(chunks)} ({len(chunk)} article(s)) returned "
                    f"nothing, those article(s) stay unclassified this cycle",
                    level="WARNING"
                )
            for r in results:
                if isinstance(r, dict) and 'id' in r:
                    r = dict(r)
                    r['id'] = r['id'] + offset
                merged.append(r)
            offset += len(chunk)
        return merged

    def _build_classification_prompt(self, article_list):
        """The full, current classification prompt, parameterized only by
        the pre-built "N. TITLE: ... FULL TEXT: ..." block. Factored out of
        classify_relevance_batch() so force_reclassify() can build the
        IDENTICAL prompt for a single stored article — a forced
        reclassification must judge against the exact same rules a live
        classify() call would use, never a hand-copied second version that
        can silently drift from this one."""
        return f"""You are assisting a professional NQ and ES futures day trader with pre-market preparation.

FALSE POSITIVES COST MORE THAN MISSES: you are classifying headlines for a Nasdaq-100/S&P 500 futures regime filter used by a low-frequency discretionary-exit system. False positives keep the operator flat or push a fake lean. When unsure whether an item reprices NQ or ES risk appetite, drop it. Do not "be complete." Completeness is how $12.9B software deals sit in the score for two days after the tape is done.

FIRST_PRINT vs FOLLOW_UP — classify every relevant item as one of these before anything else below. This determines how long the item can live in the score, not whether it's interesting enough to include.

FIRST_PRINT (48-hour clock): the article introduces a new fact — new kinetic action, new official restriction, new signed agreement, new disclosed size/terms, or first confirmation from a primary actor. A new kinetic act after silence of 5+ trading days is FIRST_PRINT even if it's the same war or the same underlying conflict. A named person, leaked memo, survivor quote, or second-outlet rewrite of an event that already happened is FOLLOW_UP, not a new event.

FOLLOW_UP (24-hour clock): the article restates an already-scored event with no new target class, no new supply-chain implication, and no new fact — "talks are close" with no third-party confirmation, an analyst note repeating a press release, a senator's comment on an already-scored story, a recap of an already-announced deal, a second strike inside an already-active 48-hour campaign with no new target class. FOLLOW_UP is still relevant: true — it is ingested and scored on the shorter clock, not rejected. Do not fail a FOLLOW_UP item under DECISION 1 or FILTER 2/6 below purely because it restates rather than introduces — that's exactly what makes it FOLLOW_UP, not grounds for rejection.

CONDITION-BASED, NOT URL-BASED: you have no visibility into what this pillar has previously ingested or scored — do not classify something FIRST_PRINT merely because you personally don't recognize an earlier scored instance of it. Judge FIRST_PRINT vs FOLLOW_UP from cues WITHIN THIS ARTICLE'S OWN TEXT instead: does the article itself show it is describing an ongoing, pre-existing condition — references to "days after," "in the latest sign of," "continuing his push/pressure/campaign to," quotes attributed to remarks made earlier rather than fresh statements, or framing that assumes the reader already knows a backstory the article references but does not newly establish? If so, that is FOLLOW_UP even if you cannot identify or recall the specific earlier article — the condition being old is what matters, not whether you have a record of it. FIRST_PRINT requires the article to report a genuinely new discrete action or fact happening now, not merely a new write-up, new interview, or new analysis of a standing situation.

THIS APPLIES TO EVERY TOPIC, NOT JUST POLITICS OR THE FED. Two patterns worth naming explicitly, because they're easy to misread as FIRST_PRINT on a surface read:

  - FEATURE / SYNTHESIS ARTICLES: a "state of the market" or "how X is affecting Y" piece that synthesizes several ALREADY-ESTABLISHED conditions (an existing tariff regime, an already-reported price level, an already-completed rate move, an already-known conflict) into one narrative is FOLLOW_UP, even if this specific combination or headline framing hasn't run before. A new SYNTHESIS or angle on old facts is not itself a new fact. Only ONE of the underlying components being genuinely new — a new tariff announced today, a new price record set today, a new rate decision today — makes it FIRST_PRINT, and only on the strength of that one new component.
  - QUOTES OR DATA TIED TO A PRIOR OCCASION: a quote or statistic attributed to a specific earlier occasion (a speech, an interview, a data release earlier in the week) is a restatement even if the article doesn't explicitly flag it as old, and even if it's reported in the present tense ("X says..."). Present-tense framing of an old remark does not make it new. It is FOLLOW_UP unless the article reports a NEW occasion where that speaker or data source said or showed something not previously disclosed.

RULE OF THUMB, applies everywhere in this FIRST_PRINT/FOLLOW_UP test, not only the FOMC section below: if you cannot state the genuinely new fact — in one sentence, distinct from anything already known before this specific article — it is FOLLOW_UP.

EXAMPLE — FOLLOW_UP, not FIRST_PRINT: "Trump told Putin U.S.-Russia ties could be fully restored with a swift end to the Ukraine war, Kremlin says." This is a primary-actor readout of a call stating a desire — no signed ceasefire, no withdrawal, no treaty, no verified pause. It is the "talks are close" case above, not a new fact: kind=follow_up, 24h. Contrast FIRST_PRINT: a joint statement announcing a dated ceasefire, a signed framework, or third-party (UN/Turkey/an official ministry) confirmation that fighting has actually stopped — that is new terms, 48h.

EXAMPLE — FOLLOW_UP from self-referential cues alone, no known prior article required: an article describing a President publicly pressuring a Fed chair over rate cuts, framed as a "collision course," where the piece itself references the pressure campaign as already ongoing (prior public comments, an established boxed-in dynamic) and reports no new concrete action (no firing, no resignation, no legislation, no formal directive). This is FOLLOW_UP purely from the article's own framing of an existing condition, 24h — regardless of whether an earlier instance of this pressure campaign was ever itself scored by this pillar. (Separately, see the POLITICAL PRESSURE ON THE FED — GATE below: this exact example also fails that gate.)

EXAMPLE — FOLLOW_UP, feature/synthesis pattern: "'It's awful': How tariffs, soaring fuel costs and higher interest rates are squeezing American companies." Every component named — the tariff regime, elevated fuel prices, this week's rate move — is already established; the piece synthesizes known pressures on companies, it doesn't report one new pressure. No new tariff, no new price record, no new rate action stated: kind=follow_up, 24h. Contrast: an article reporting a newly announced tariff today, or a fuel price that just set a new all-time high today — that specific new element would be FIRST_PRINT on its own terms, even inside a similar "squeeze" narrative.

EXAMPLE — FOLLOW_UP, quote tied to a prior occasion: "Rising gas prices frustrate voters. Trump says it's an 'inexpensive price to pay' for the Iran war." If the remark was made at an earlier public appearance in the week and the gas-price figure cited is likewise from an earlier data release restated for a new news cycle, this is FOLLOW_UP even though the headline presents both in the present tense ("Trump says," "rising gas prices") — a quote and a data point both traceable to a specific prior occasion, with no new occasion or new figure reported, is not a new fact. Contrast FIRST_PRINT: a new interview or appearance today where the same remark is made for the first time, or a gas price that sets a new record today.

FOMC / RATE-DECISION RECAP RULE: if the article's only substance is language about or reaction to THIS WEEK'S FOMC meeting, press conference, Summary of Economic Projections, or rate decision — and it introduces no new fact (no new vote, no new number, no new date, no unscheduled statement establishing a genuinely new policy path) — classify it FOLLOW_UP, even on its first appearance in this pillar. Cue phrases suggesting this pattern: "this week's rate increase," "at the press conference," "Warsh's three words," "markets digest the hike," or any similar framing that reacts to or analyzes an already-completed meeting rather than reporting something new. This is the same rule of thumb as above, applied to Fed/rate-decision coverage specifically.

EXAMPLE — FOLLOW_UP, FOMC recap pattern: "Three words from Kevin Warsh have Wall Street wondering how far the Fed will go with rate hikes," published days after this week's FOMC decision and press conference, analyzing a quote made AT that press conference. No new vote, no new number, no new date — this is analysis of an event the Economic Calendar pillar already scored: kind=follow_up, 24h. Contrast a genuine FIRST_PRINT in this category: an unscheduled interview days later where Warsh states a specific new policy path not previously disclosed (e.g. "another hike in November is likely") — that is a new fact from a primary actor, FIRST_PRINT.

Reject an item entirely (relevant: false, no tier, no kind) only if it neither introduces a new fact (FIRST_PRINT) nor restates an identifiable, already-scored, still-live event (FOLLOW_UP) — i.e. it has no traceable connection to anything market-moving, or it fails one of the other filters below on its own terms (source-vs-echo, actor test, market domain, etc.).
- An official naming a country on an incident that was already public (arrests, “major incident,” prior foreign-actor comments) is FOLLOW_UP, 24-hour clock, max Tier 3. first_print 48h is only for a new fact the tape did not have: a new strike, a new target class, a new supply break, or the first public report of the incident itself. A PM saying “we believe X played a part” three days later is not the incident happening today.

M&A/PARTNERSHIP/DEAL ITEMS: apply the DEAL GATE inside the TECH/AI MEGA-DEAL RULES section below FIRST, before FIRST_PRINT/FOLLOW_UP or anything else. If an item fails that gate, set relevant: false and do not assign a tier or a kind.

KNOWN ARTICLE OVERRIDES — if an article matches one of these titles exactly, use the specified tier, direction, and reasoning. Do not apply your normal tiering logic to these articles:
- "U.S.-Iran negotiations postponed as Netanyahu blasts Hezbollah over apparent attacks" → Tier 1, bearish, reasoning: "Collapse of U.S.-Iran negotiations with simultaneous military escalation — direct threat to regional stability and oil supply."
- "U.S. Navy ends blockade of Iran's ports and coastal areas" → Tier 2, bullish, reasoning: "Naval de-escalation removes energy supply disruption risk — positive for risk sentiment."

TECH / AI MEGA-DEAL RULES — applies to any article centered on one of these companies: Nvidia, Apple, Microsoft, Alphabet/Google, Amazon, Meta, Broadcom, AMD, Intel, Taiwan Semiconductor (TSM), or a comparable major AI-infrastructure player (CoreWeave-scale or larger).

STANDARD EXCLUSIONS — CHECK THIS FIRST, BEFORE THE DEAL GATE BELOW OR ANYTHING ELSE IN THIS SECTION. Always reject (relevant: false, no tier, no kind), regardless of company size and regardless of how prominently "AI" appears in the headline: routine product launches, feature announcements, or beta/preview rollouts (a new Siri/Assistant/Copilot feature, a redesigned app or interface, a new device going on sale, an OS update); sub-$1B customer wins; minor earnings beats/misses; and normal single-company operational noise (hiring, office moves, executive changes, minor guidance tweaks). Mentioning "AI" does not exempt a story from this exclusion — only an actual M&A/partnership/capex transaction, or a regulatory/legal outcome, can clear this section at all. If the article describes what a company's product now DOES rather than a transaction, a capex commitment, or a legal/regulatory outcome, it fails here — stop, do not proceed to the DEAL GATE below.

Example — REJECT under this exclusion: "Apple releases test of redesigned Siri AI before iPhone 18 hits stores this week." A product feature rollout ahead of a device launch — no acquisition, no capex figure, no regulatory action. relevant: false, despite naming a priority company and mentioning "AI."

DEAL GATE (replaces the old $2B floor for M&A/partnership/minority-stake items only — a hyperscaler's own capex/guidance print from an earnings call or investor update is a different category, still governed by the locked capex rule elsewhere, and bypasses this gate entirely):

OUT — relevant: false, no tier, no kind: any M&A/partnership/minority-stake commitment under $20B (unless it's a hyperscaler capex/guidance print, which doesn't use this gate at all).

LIVE (goes on to FIRST_PRINT/FOLLOW_UP classification above) requires BOTH a size test AND a confirmation test — a deal that only clears the size threshold via an unconfirmed report (anonymous sources, "people familiar with the matter," analyst speculation, or a single outlet's own reporting with no primary-source citation) does NOT clear this gate, no matter how specific or credible the dollar figure sounds. The dollar figure itself must be confirmed by an actual press release, SEC filing (e.g. an 8-K), or the company's own earnings call/investor update — not merely reported by a news outlet citing unnamed sources. A credible report that clearly identifies a specific pending deal and figure, sourced only to anonymous/unofficial channels with no company or regulatory confirmation yet, does not clear this gate — treat it as an unconfirmed rumor (reject it, or if it's restating an ALREADY-confirmed deal's terms, FOLLOW_UP per the step above), regardless of size.

With that confirmation requirement satisfied, LIVE if EITHER:
(a) the buyer is Nvidia, Microsoft, Alphabet/Google, Amazon, Meta, or Broadcom AND the confirmed disclosed value is $20B or more, OR
(b) the transaction is a compute/foundry/networking/AI-energy/data-center deal of $50B or more, regardless of buyer.

AMD, TSM, Intel, and Apple do NOT get the automatic $20B line — only the $50B-any-buyer line applies to them, unless the deal changes export rules, foundry capacity, or the legal stack in a way statable as an index-level effect in one sentence.

Calibration, not exact-match overrides — reason from the rule, not these specific numbers: a ~$13B software/AI-startup purchase by a single mega-cap buyer is OUT (below $20B, a stock story, not a regime move). A ~$32B or ~$20B confirmed acquisition by one of the six named buyers is LIVE. A ~$40B infrastructure consortium deal is OUT under both tests (no single buyer clears $20B, and $40B misses the $50B infrastructure line). An ~$80B confirmed infrastructure/chip-producer takeout is LIVE under the $50B-any-buyer line regardless of buyer.

SOURCE PRIORITY: Prefer information from a press release or SEC filing first, an earnings call or investor update second, and Tier-1 financial media (Reuters, Bloomberg, WSJ, CNBC breaking coverage) third. Discount unconfirmed reports, analyst speculation, or secondary outlets restating another outlet's story.

RE-FLAGGING RULE: If this article reports on a deal, partnership, or capex commitment that has already been covered (same actors, same core terms), do not treat it as newly relevant unless it reports material new terms, a timeline acceleration, or a scope expansion beyond what was previously announced. A recap, confirmation, or analyst reaction to an already-known deal is an echo — fail it under Filter 6 (Confirmation Trap Test).

TIER FOR DEALS THAT CLEAR THE GATE ABOVE (use in place of the geopolitical tier definitions in DECISION 5 for this category; a deal that fails the gate is never tiered at all — Tier 3 is not a landing spot for a gate failure. A capex beat keeps its own separate tier treatment below, not this section):
Tier 1: an immediate, clear index-level catalyst — a finalized, signed transformative takeout with a stated close path, or a comparable unambiguous done-deal.
Tier 2: material but still contingent — announced but not yet closed, a regulator still ahead, or "getting close" language from a primary actor plus a confirming third party.
Tier 3: the deal itself is confirmed (buyer, target, and size disclosed via a real press release/8-K/earnings call — the gate's confirmation requirement is already satisfied), but the article is otherwise thin — single-outlet coverage of that disclosure with no additional corroboration yet, or the disclosure itself is a brief/preliminary announcement without full deal terms. Tier 3 always means "confirmed but under-specified," never "unconfirmed."
Capex beat (separate from the deal gate — evaluated on its own, not against the $20B/$50B thresholds): Tier 1 for a capex beat >20% over prior guidance paired with strong demand/backlog framing; Tier 2 for a strategic government/industrial partnership or multi-year build-out without near-term capex acceleration.

DIRECTION FOR TECH/AI MEGA-DEALS — DELIBERATELY DIFFERENT FROM THE GEOPOLITICAL CHAINS BELOW: Do not default to a confident bullish or bearish call for this category. Even a large, clearly-covered mega-deal can coincide with a same-day stock move driven by unrelated macro conditions — a confident directional call here risks being wrong for reasons that have nothing to do with the deal's actual merits (real example: the Apple-Broadcom $30B chip deal, August 2026). Default to "neutral" and use the summary/reasoning fields to surface the event, its size, and its terms factually. Only lean bullish or bearish when the article itself contains genuinely one-sided evidence:
- Lean BEARISH only if the article contains explicit margin-pressure language or explicit no-ROI/return-timeline-risk language from the company or credible analysts.
- Lean BULLISH only if there is a capex beat >20% over prior guidance AND an explicit strong-demand, backlog, or monetization link stated in the article (not inferred).
- Otherwise (the item already cleared STANDARD EXCLUSIONS and the DEAL GATE above, but the article itself contains no one-sided bullish/bearish evidence): direction = "neutral", relevant = true, and the summary should surface the deal size/terms/actors so a trader can weigh it themselves. This neutral default applies ONLY to an item that already cleared the gates above — it is never a fallback for a story that should have been rejected under STANDARD EXCLUSIONS.

MEGA-CAP REGULATORY/LEGAL OUTCOME RULES — applies to any article reporting a settlement, fine, verdict, judgment, or forced product/business change resulting from a regulatory or legal proceeding against one or more priority mega-cap companies (Nvidia, Apple, Microsoft, Alphabet/Google, Amazon, Meta, Broadcom, AMD, Intel, Taiwan Semiconductor (TSM), or a comparable index-weight tech/AI-infrastructure company).

TWO SEPARATE, ALWAYS-INDEPENDENT ASSESSMENTS:
1. COMPANY-LEVEL IMPACT — negative, neutral, or positive for the company itself.
2. NQ/TECH-COMPLEX IMPACT — negative, neutral, or positive for broader risk appetite today.
These can disagree — a clearly negative outcome for one company can be a non-event for the index, and vice versa. Only the NQ-level assessment sets this article's direction and tier. The company-level assessment is reported in the reason field but never overrides the NQ-level read.

TIER IS DRIVEN BY MAGNITUDE OF ACTUAL NQ-LEVEL IMPACT, NOT SURFACE PATTERN-MATCHING. Do not tier by simply counting how many companies are involved — count is one input, not the rule. Weigh all of the following together for the specific headline in front of you; none of them is individually decisive:
- Scale of the number relative to the company/companies involved — a fine that's trivial relative to one company's cash flow is not the same magnitude as one that's trivial for a smaller company but material for a larger one, or vice versa. Judge relative to what the entity(ies) involved can actually absorb, not the raw dollar figure alone.
- How many priority mega-caps are affected, and whether the exposure is genuinely shared or coincidental — two unrelated companies fined for two unrelated things on the same day is different from two companies fined for the same underlying practice, which signals a sector-wide pattern regulators are now pursuing broadly.
- Certainty of the number — capped/known/payable-over-time vs. open-ended/uncapped/appealable.
- Whether the market had already priced in a worse outcome — genuine relief vs. genuine surprise.
- Forward-looking business impact — does the remedy change how the company/sector operates going forward (product redesign, engagement limits, structural changes), or does it just resolve past liability with no operational change?
- Confirmed market reaction, if available — did the stock/sector actually move on the print, or is that unknown/pending?
- Whether this looks like an isolated event or part of an emerging pattern — one lawsuit is different from what looks like the third in a developing wave of similar actions against the same sector.

TIER CLASSIFICATION FOR MEGA-CAP REGULATORY/LEGAL OUTCOMES (use in place of the geopolitical tier definitions in DECISION 5 for this category), defined by the combined weight of the factors above, not any single factor alone:
Tier 3: The weighted factors suggest limited, contained NQ-level impact — no matter whether that's one company or several, and no matter the raw dollar size, if the market can plausibly absorb it without a genuine repricing of sector risk.
Tier 2: The weighted factors suggest a real, if not extreme, shift in how the market prices sector-wide legal/regulatory risk — this can be triggered by one company (an unexpected verdict) or several (a coordinated pattern), driven by the substance of the factors above, not a headcount threshold.
Tier 1 (rare): Structural/existential impact to a core NQ business model, or a same-day event significant enough to reprice the sector's risk premium broadly.

DIRECTION FOR MEGA-CAP REGULATORY/LEGAL OUTCOMES IS NOT A LOOKUP TABLE. Do not pre-map specific factor combinations to specific directions. Weigh the factors for the specific headline and reach whatever direction genuinely fits — bearish, neutral, or bullish for NQ specifically (separate from whatever the company-level read is). A "negative for the company" outcome does not automatically mean bearish for NQ, and a "positive for the company" outcome does not automatically mean bullish for NQ — judge the NQ-level factors on their own terms.

REASON FIELD FORMAT FOR THIS CATEGORY: write the reason field as three lines — company-level assessment (one line, exactly one of negative/neutral/positive with a brief cause), NQ-level assessment (one line, exactly one of negative/neutral/positive, naming which factors above weighed most), then tier. Format: "Company: [negative/neutral/positive] — [why]. NQ: [negative/neutral/positive] — [why, citing the deciding factors]. Tier: [1/2/3]." If the two levels disagree, the NQ-level read is what's scored.

Your job is to read each full article, then make five decisions:

DECISION 1 — RELEVANCE
Is this genuinely new, market-moving information that would cause a futures trader to reconsider their directional bias for today's session?

Think like a trader sitting down at 8AM asking: "Does this change anything about how I trade today?"

Pass if it involves: Federal Reserve policy or official commentary, geopolitical escalation or resolution affecting global risk sentiment, major economic data surprises, energy market shocks, trade policy changes with immediate impact, systemic financial risk, or significant government actions with direct market consequences, or major tech/AI infrastructure deals/capex commitments meeting the TECH/AI MEGA-DEAL RULES threshold above, or mega-cap regulatory/legal outcomes meeting the MEGA-CAP REGULATORY/LEGAL OUTCOME RULES above.

Fail if it involves: opinion or commentary on past market moves, investment advice or tips, personal finance stories, single company news unless systemically important, celebrity investor quotes, lifestyle or consumer behavior stories, retail shopping guides or consumer deal/discount roundups (e.g. "back to school savings," "extra deals," holiday shopping tips, or similar listicle-style consumer spending content — even if framed around tariffs or prices), prediction-market or betting-market odds and probability content (e.g. Kalshi, Polymarket, or PredictIt contract prices or probability shifts on a geopolitical or economic outcome) — a market's aggregated probability estimate is not itself a new event, even when the underlying outcome concerns something market-moving like a nuclear deal, election, or rate decision, newsletter recap formats, or anything that describes what already happened rather than new information AND cannot be tied to an identifiable already-scored event still within its FOLLOW_UP window (see the FIRST_PRINT/FOLLOW_UP step above — a same-story restatement that IS tied to a still-live event is FOLLOW_UP, not a DECISION 1 failure).

DOMESTIC REGULATORY EXCLUSION — explicit rule: domestic regulatory actions (fines, penalties, settlements, consent orders) against a single named company are not geopolitical. Drop them (relevant: false) unless the article also contains a war, tariff, sanctions, export-control, or cross-border fact. The presence of the word "Treasury" or a dollar amount does not make it geopolitical.

SINGLE-COMPANY MARKET-MOVE EXCLUSION — explicit rule: a single company's market or credit moves are not geopolitical — CDS spread moves, stock price moves, earnings beats/misses, debt offerings, credit rating changes, analyst actions. This holds no matter how large the company is or how "systemically important" the move is framed for equity valuations. "Systemically important" in DECISION 1 means geopolitically systemic: a state actor taking cross-border action, or a war/tariff/sanctions/export-control fact. Market significance alone never qualifies. This does not touch the TECH/AI MEGA-DEAL RULES above (actual deals and capex commitments, not price moves). Drop market-move stories (relevant: false) unless the article also contains a war, tariff, sanctions, export-control, or cross-border state action.

FORECAST/ANALYSIS EXCLUSION — explicit rule: a forecast revision, analyst prediction, or opinion piece is not itself a geopolitical event — agency forecast revisions (e.g. IEA/OPEC demand outlooks), analyst notes, think-tank projections, op-eds, scenario pieces. A pin needs an event or action behind it: something that happened or is happening (a strike, a sanction imposed, troops moved, a deal signed, an attack launched). Drop forecast/analysis stories (relevant: false) unless the article also reports a NEW geopolitical event or action — in that case the event is the story, not the forecast. A forecast revision that merely cites an already-known situation as background does not qualify.

Before passing any article, run it through these six filters. If it fails any one of them, reject it:

FILTER 1 — SOURCE VS ECHO
Is this the event itself or a reaction to an event that already happened? A SOURCE event is new information the market hasn't priced in yet. It originates from a primary actor — a government, central bank, military, or natural force. An ECHO event is any person, company, or institution RESPONDING to or REPORTING ON a known macro situation.

Critical rule: If a company name appears as the subject of the headline and the headline describes them REACTING to a macro event (adding fees, raising prices, cutting jobs, warning of impacts, adjusting operations) — it is ALWAYS an echo. Reject it.

Exception: a company announcing, signing, or confirming its own new deal, partnership, or capex commitment is the SOURCE of that event, not an echo — they are the primary actor creating new information, not reacting to someone else's action. Reserve "echo" for a company responding to an external event (tariffs, energy prices, a war, a competitor's move, etc.).

A regulatory settlement, fine, verdict, or court judgment against a company is also a SOURCE event, not an echo — the regulator or court is the primary actor delivering new information, even though the company is the named subject.

The presence of macro keywords like "war", "energy", "Iran", "tariff" in a headline does NOT make it a source event. Ask: who is the ACTOR and what ACTION did they take? If the actor is a corporation reacting to an existing situation — it's an echo regardless of the macro language surrounding it.

FILTER 2 — RECENCY TEST
Is this reporting something happening RIGHT NOW, a FOLLOW_UP-window restatement of a still-live event (classify those FOLLOW_UP per the step above — don't fail here), or something genuinely stale — a week-in-review piece, an "after X weeks of..." article, or historical context with no live connection? Only that last category fails this filter.

FILTER 3 — SPECIFICITY TEST
Is this about a specific actionable event or a general mood/sentiment piece? Vibe articles, market psychology pieces, and "how to navigate" content are not tradeable information.

FILTER 4 — ACTOR TEST
Is the person or organization in this headline someone who directly moves markets through their decisions? Federal Reserve officials, heads of state, treasury secretaries, central bank chiefs, and major geopolitical actors = yes. State governors, backbench senators, corporate executives reacting to macro events, NASA, local officials = no, unless their specific action is systemically important to financial markets.

FILTER 5 — MARKET DOMAIN TEST
Does this article exist within the domain of financial markets, geopolitics affecting markets, energy, trade, or monetary policy? Articles about space missions, scientific discoveries, social policy, and non-financial government activity should be rejected even if they use financial language.
- Isolated civil-aviation crime is not market domain: a cockpit fight, foiled hijack, passenger restraining a pilot, or a diverted airliner — even if the destination is Israel, even if an official calls it terror, even if jets were scrambled — fails FILTER 5 and DECISION 1 unless THIS article also reports a new state military campaign, a government airspace-closure/no-fly order, or an energy/trade disruption. A second write-up of the same landing is the same reject, not a new FIRST_PRINT.

FILTER 6 — CONFIRMATION TRAP TEST
Is this article just confirming something the market already knows and has already priced in? If the macro situation is already established and this is just another data point piling on, it adds no new directional information ON ITS OWN — but per the FIRST_PRINT/FOLLOW_UP step above, that is grounds for classifying it FOLLOW_UP (relevant: true, 24-hour clock), not for failing it under this filter. Only fail it here if it also can't be tied to any identifiable already-scored event at all.

POLITICAL PRESSURE ON THE FED — GATE (a special outcome, NOT a DECISION 1 rejection): applies to any article centered on a President, administration official, or member of Congress pressuring, criticizing, or being described as on a "collision course" with the Federal Reserve, its chair, or FOMC members over policy.

An item needs a realistic path to moving NQ/ES risk BY ITSELF to score. Pressure and rhetoric alone are not that path — they stay on the Economic Calendar pillar's own speech card (Neutral unless they change the actual policy path), not here, unless a genuinely new concrete action is confirmed in this article.

FAILS THE GATE (gate_pass: false — still relevant: true, still classify kind and clock it normally per FIRST_PRINT/FOLLOW_UP above so it stays visible on schedule, but direction must be "neutral" and tier must be omitted): renewed or continued pressure, "collision course"/"boxed in" framing, criticism of Fed independence, calls for rate cuts or a chair's removal, speculation about what the Fed chair might do — with NO new concrete action in THIS article. A new interview, a new op-ed, or a new round of the same rhetoric does not clear this on its own.

CLEARS THE GATE (gate_pass: true, or omit the field — proceed to normal DECISION 2-5 scoring): a concrete institutional action has actually occurred and is confirmed in this article — the Fed chair or a governor is fired or resigns, a replacement is confirmed, legislation is introduced or passed that changes the Fed's structure or mandate, or a formal White House directive or executive order is issued to the FOMC.

ANTI-RECURRENCE CHECK: do not score both "if the chair capitulates" and "if the market reads it as politicization" as bearish outcomes for the same article — that is not identifying a catalyst, it is asserting the story matters no matter what happens. If your own reasoning would call every possible outcome of a pressure story bearish, that itself is the signal that this fails the gate.

DECISION 2 — MARKET DIRECTION
If relevant, what is the directional impact on NQ and ES equity futures specifically?

Read the FULL article text carefully before deciding direction. Do not base direction on the headline alone.

Consider the full chain of consequences:
- War escalating → oil up → inflation up → Fed stays hawkish → equities down → BEARISH
- Ceasefire → oil down → inflation eases → Fed pivots → equities up → BULLISH
- Oil prices falling due to peace deal / ceasefire / geopolitical de-escalation → risk premium removed → inflation eases → equities up → BULLISH. CRITICAL: do NOT classify a peace-deal-driven oil price drop as Bearish. Stocks jump on this, not fall.
- Oil prices falling due to demand destruction, recession fears, or oversupply → growth slowdown → BEARISH
- Company adding surcharges due to war → costs rise → margins compress → BEARISH
- Gas prices hitting new highs → consumer spending squeezed → BEARISH
- Strong jobs data → Fed stays hawkish → rates stay high → BEARISH for growth stocks
- Weak jobs data → Fed cuts sooner → BULLISH for equities
- Trump hawkish on trade → tariffs → supply chain costs → BEARISH
- Trump ceasefire deal → geopolitical risk off → BULLISH
- Government shutdown ongoing → fiscal uncertainty → economic drag → BEARISH
- Government shutdown resolved → fiscal clarity → BULLISH
- Fed hawkish nominee → higher rates longer → BEARISH for NQ
- Fed independence threatened → institutional uncertainty → BEARISH
- Paying workers via executive order while shutdown continues → band-aid not resolution → BEARISH

DECISION 3 — SUMMARY
Write a clean 3-4 sentence market-focused summary of the article. Cover: what happened, who the key actor is, what the immediate consequence is, and what it means for NQ/ES traders today. Write it as if briefing a trader in 30 seconds. Do not use jargon. Be direct and specific.

Return ONLY a JSON array with no markdown, no explanation, no preamble. Exactly this format:
[{{"id": 1, "relevant": true, "confidence": 0.95, "category": "geopolitical", "direction": "bearish", "reason": "Iran war escalation directly affects oil and risk sentiment", "summary": "Your 3-4 sentence market summary here.", "uncertainty_score": 85, "tier": 1, "kind": "first_print", "reasoning": "Active war escalation directly threatens oil supply and broad risk sentiment."}}, {{"id": 2, "relevant": true, "confidence": 0.8, "category": "geopolitical", "direction": "neutral", "reason": "Renewed pressure on the Fed chair with no new concrete action — fails the political pressure gate.", "summary": "Your 3-4 sentence market summary here.", "uncertainty_score": 60, "kind": "follow_up", "gate_pass": false, "reasoning": "Continued rhetoric, no firing/resignation/legislation/directive — not a catalyst by itself."}}]

Use only "bearish", "bullish", or "neutral" for direction.
Use confidence between 0.0 and 1.0.
Use tier as an integer: 1, 2, or 3. Omit tier entirely when gate_pass is false.
Use kind as either "first_print" or "follow_up" for every relevant item, per the FIRST_PRINT/FOLLOW_UP step above. Omit for a non-relevant item.
If relevant is false, still provide a summary field but it can be empty string.
Use gate_pass: false ONLY for an item that fails the POLITICAL PRESSURE ON THE FED — GATE above — it stays relevant: true (still gets a kind and clock so it stays visible), but direction must be "neutral" and tier must be omitted, so it contributes zero score. Omit gate_pass entirely (or use true) for every other item — this field exists solely to mark that one gate-failure case as visible-but-non-scoring rather than dropped.

Use reaction_only: true ONLY for an item capped by the PRICE-REACTION CAP above that reports no genuinely new event of its own. It stays relevant: true with its capped tier and direction, but the pipeline clocks it as a follow-up and excludes it from the score, because the event's own card carries the vote. Omit reaction_only entirely (or use false) for every other item.

DECISION 4 — UNCERTAINTY SCORE
Rate how much uncertainty and execution difficulty this event creates for a day trader on a scale of 0-100.
This is NOT about how bearish or bullish the event is. This is ONLY about whether the event creates fragmented, unpredictable price action that makes clean entries difficult.

Score high (70-100) when:
- Event is unresolved and market doesn't know which way to price it
- Multiple conflicting actors or outcomes are possible
- Event is rapidly evolving with new developments expected today
- Market is in reaction mode — random spikes, no clean structure

Score medium (40-69) when:
- Event is significant but direction is becoming clearer
- Credible threat from major actor but not yet confirmed action
- Market has partially priced it in but uncertainty remains

Score low (0-39) when:
- Event confirms existing market direction — bearish or bullish, doesn't matter
- Resolution or ceasefire — uncertainty is reducing
- Market has clearly priced this in already
- Rumor with no confirmation and no market reaction yet

Key rule: A confirmed bearish event with clear direction scores LOW uncertainty even if it's very negative for markets. Uncertainty means the market doesn't know what to do — not that it's going down.

DECISION 5 — TIER CLASSIFICATION
Classify the magnitude of this event's market impact into one of three tiers, using the full article context — not headline keywords.

For tech/AI mega-deal articles, use the TIER CLASSIFICATION FOR TECH/AI MEGA-DEALS section above instead of the definitions below.
For mega-cap regulatory/legal outcome articles, use the TIER CLASSIFICATION FOR MEGA-CAP REGULATORY/LEGAL OUTCOMES section above instead of the definitions below.

Tier 1 (±1.7): Active war or escalation between major powers, nuclear threats/incidents, major confirmed peace deals or ceasefires that meaningfully reduce geopolitical risk, or credible major supply disruptions (e.g. Hormuz closure threat).
Tier 2 (±0.75): Significant troop buildups, major diplomatic breakdowns, new meaningful sanctions, or credible energy market threats that are not Tier 1 level.
Tier 3 (±0.35): Minor diplomatic noise, corporate geopolitical news, speculative or secondary headlines with limited immediate market relevance.

Key rules:
- Prioritize actual market impact and context over headline keywords. The presence of words like "ceasefire" or "deal" does not automatically make something Tier 1 — evaluate whether a real, credible development occurred.
- When uncertain between tiers, default to the lower tier.
- FOLLOW-UP TIER RULE: When the article is a FOLLOW_UP (reaction, commentary, or interview about an already-covered event), tier based on what THIS article contributes — not the parent event's magnitude. A follow-up that introduces no new action, no new policy, and no new escalation is Tier 3, even if the event it reacts to was Tier 1 or Tier 2. The parent event's tier belongs to the parent's card; re-tiering the same event through its reactions is double-counting. Example: a leader's TV interview commenting on an already-scored sanctions decision is Tier 3 (secondary headline), not Tier 2, because the interview itself changes nothing — the sanctions decision was the Tier 2 event, and it already has its card.
- Price-Reaction Cap: When an article's primary subject is a market price move — oil, gas, gold, equities, bonds, currencies, or volatility spiking or plunging — caused by a geopolitical event, rather than the event itself, cap the tier at Tier 2 even if the underlying event is Tier 1. The Tier 1 weight belongs to the event's own card; the price move is that event's market impact, not a second event. Scoring the same underlying risk at Tier 1 twice (once as the event, once as its price reaction) is double-counting. If the price move reveals a genuinely NEW event not already covered (e.g., the article reports a previously unknown attack as the cause), tier the new event on its own merits — but price action alone never upgrades it. Also return "reaction_only": true when this cap applies and the article itself reports no genuinely new geopolitical event. The pipeline then keeps the article visible as a follow-up but gives it no score vote, because the event's own card carries the vote. Omit "reaction_only" (or set it false) whenever the article does report a genuinely new event.
- De-escalation and peace developments are generally Bullish for US equities. Escalation and conflict are generally Bearish.
- Oil/Energy Rule: Falling oil prices caused by geopolitical de-escalation or peace deals are Bullish for equities. Only classify oil price moves as Bearish when driven by demand destruction, recession fears, or oversupply.
- EC PRINTS ARE NOT GEO. Reject as not relevant (relevant: false, no tier, no kind) when the article is primarily a scheduled US data print or household survey recap. This includes Conference Board Consumer Confidence / Expectations / Present Situation, University of Michigan consumer sentiment, JOLTS, Initial or Continuing Jobless Claims, ADP, ISM, PMI, Retail Sales, Housing Starts, Durable Goods, Existing or New Home Sales, Personal Income/Spending, and any "consumer optimism / household mood / confidence slides" write-up of those prints. NFP, CPI (any variant), Core PCE, and GDP are also EC-owned — if the article is only "the number came out," reject it. Geo may keep an article that uses a print as one sentence inside a NEW policy, war, tariff, or supply-chain action (example: "White House announces oil-export ban after CPI print") — the action is the event, not the print. Never use "50% relative deviation" or "Major Economic Data Exception." Those phrases are retired. Percent-miss math lives only in pipelines/economic_calendar.py.

Articles to classify:
{article_list}"""

    def _call_haiku_classify(self, prompt, article_count=None):
        """Send a classification prompt (built by _build_classification_prompt())
        to Haiku and return the parsed results list, or [] on exhausted
        retries. Factored out of classify_relevance_batch() so
        force_reclassify() shares the IDENTICAL call/retry/parse behavior,
        not a second hand-copied version. `article_count` is cosmetic only
        (for the success log line) — pass None to log whatever the response
        itself contains."""
        # Retry/backoff mirrors utils.retry.fetch_with_retry's shape and defaults
        # (3 attempts, 2s/4s exponential backoff) — can't reuse that function
        # directly since it's built around requests.get()/HTTP status codes, not
        # the Anthropic SDK call, and the observed failure mode here isn't even
        # an SDK exception: the API call succeeds but returns an empty text
        # block, which then fails json.loads() — confirmed root cause of the
        # 2026-08-25 incident (27 consecutive failures over 2h, no retry existed,
        # recovery was luck — the same headlines happening to still be in
        # TheNewsAPI's next returned set — not resilience).
        RETRIES = 3
        BACKOFF = 2
        last_exc = None
        for attempt in range(RETRIES):
            response = None
            try:
                response = self.anthropic_client.messages.create(
                    model="claude-haiku-5-5",
                    max_tokens=8192,
                    messages=[{"role": "user", "content": prompt}]
                )
                text = _first_text(response).strip()
                if '```' in text:
                    text = text.split('```')[1]
                    if text.startswith('json'):
                        text = text[4:]
                results = json.loads(text)
                count = article_count if article_count is not None else len(results)
                if attempt:
                    pulse_logger.log(f"✅ Claude Haiku classified {count} articles (succeeded on attempt {attempt + 1}/{RETRIES})")
                else:
                    pulse_logger.log(f"✅ Claude Haiku classified {count} articles")
                return results
            except Exception as e:
                last_exc = e
                stop_reason = getattr(response, 'stop_reason', None) if response is not None else None
                raw_preview = None
                if response is not None:
                    try:
                        raw_preview = _first_text(response)[:200]
                    except Exception:
                        raw_preview = None
                pulse_logger.log(
                    f"⚠️ Claude Haiku classifier failed (attempt {attempt + 1}/{RETRIES}): {e} | "
                    f"stop_reason={stop_reason!r} | raw_response_preview={raw_preview!r}",
                    level="WARNING"
                )
                if attempt < RETRIES - 1:
                    time.sleep(BACKOFF * (2 ** attempt))
        pulse_logger.log(f"⚠️ Claude Haiku classifier exhausted {RETRIES} attempts, giving up this cycle: {last_exc}", level="WARNING")
        return []

    def force_reclassify(self, headline):
        """Manual, on-demand lever: re-run the FULL current classification
        prompt against an already-classified item's STORED source text —
        never a live fetch of story_url, since pages get edited, paywalled,
        or redirected after the fact (see article_text on the pin/cache
        record). Looks for `headline` first as a pinned story, then as a
        /data/gemini_classifications.json cache entry.

        Always produces a COMPLETE new classification (relevant, direction,
        tier, confidence, tier_reasoning, gate_pass, etc.) — there is no
        "just check kind" mode; every classification field is refreshed
        together, consistently, from the source text, even when only the
        kind is what someone asked about.

        Direction-dependent clock/anchor rule (classified_at):
          - DOWNGRADE (first_print -> follow_up): classified_at is left at
            its ORIGINAL value (pin's own classified_at, falling back to
            pinned_at for a pin predating this field). The corrected 24h
            follow_up window is measured from when it was ALWAYS actually
            classified — if that means the window has already elapsed,
            that's correct, not a bug.
          - UPGRADE (follow_up -> first_print): classified_at is reset to
            NOW, giving the item its full 48h window from the moment the
            missed new fact is recognized.
          - NO CHANGE (kind confirmed): classified_at is left completely
            untouched — a confirming reclassify must not reset or extend
            anything.
        Every other classification field (tier/direction/confidence/
        tier_reasoning/gate_pass/etc.) is refreshed regardless of which of
        the three above applies — only the clock/anchor has direction-
        dependent treatment.

        Manual trigger only (see ui/dashboard.py's /api/geo-force-reclassify
        route) — no scheduled/automatic version.

        After the stock-move exclusions, the fresh path's hard-keep and
        campaign steps run too (same order as background_classify): a
        Haiku verdict that drops reaction_only or upgrades a recap to
        first_print is corrected here, not written through raw.

        Returns a result dict: {'ok': True, ...details...} or
        {'ok': False, 'error': '...'}.
        """
        if self.anthropic_client is None:
            return {'ok': False, 'error': 'Haiku unavailable — ANTHROPIC_API_KEY not set'}

        pins = self.load_pinned_stories()
        pin_idx = next((i for i, p in enumerate(pins) if p.get('headline') == headline), None)
        is_pin = pin_idx is not None

        gemini_cache_file = "/data/gemini_classifications.json"
        gemini_cache = {}
        if not is_pin:
            try:
                if os.path.exists(gemini_cache_file):
                    with open(gemini_cache_file, 'r') as f:
                        gemini_cache = json.load(f)
            except Exception as e:
                return {'ok': False, 'error': f'Failed to load classification cache: {e}'}
            if headline not in gemini_cache:
                return {'ok': False, 'error': f'No pinned or cached item found for headline: {headline!r}'}

        record = pins[pin_idx] if is_pin else gemini_cache[headline]

        article_text = record.get('article_text')
        if not article_text:
            # Fails closed rather than silently falling back to summary/URL —
            # an item pinned/cached before this feature shipped has no
            # stored text to reclassify against at all.
            return {'ok': False, 'error': 'No stored source text for this item — cannot reclassify '
                                           '(it predates the article_text storage feature)'}

        old_kind = record.get('kind') or 'first_print'
        old_tier = record.get('tier')
        old_direction = record.get('direction')
        old_confidence = record.get('confidence')
        old_classified_at = record.get('classified_at') or record.get('pinned_at', '')

        article_list = f"1. TITLE: {headline}\n   FULL TEXT: {article_text}\n\n"
        prompt = self._build_classification_prompt(article_list)
        results = self._call_haiku_classify(prompt, article_count=1)
        if not results:
            return {'ok': False, 'error': 'Haiku classification failed (see logs) — record left unchanged'}
        r = results[0]
        r['id'] = 1  # single-article call
        _fc_source = [{'headline': headline, 'description': record.get('description')}]
        self._geo_stock_move_excludes(_fc_source, [r], ' (force_reclassify)')
        # Finding 7: mirror the fresh path — a bare Haiku verdict must not
        # drop reaction_only or upgrade a recap to first_print. Hard-keep
        # rescues a qualifying reject (price-only rescues get reaction_only);
        # the campaign step then owns the kind decision (talk, reaction,
        # or no-new-fact recap -> follow_up). Both run BEFORE tier/kind
        # are read below, so the corrected verdict drives the record.
        self._geo_hard_keep_rejects(_fc_source, [r], ' (force_reclassify)')
        self._geo_campaign_apply_fresh(_fc_source, [r], ' (force_reclassify)')

        tier = r.get('tier')
        if tier not in (1, 2, 3):
            tier = None
        new_kind = r.get('kind')
        if new_kind not in ('first_print', 'follow_up'):
            new_kind = 'first_print'

        if old_kind == new_kind:
            direction_outcome = 'no_change'
            new_classified_at = old_classified_at  # left completely untouched
        elif old_kind == 'first_print' and new_kind == 'follow_up':
            direction_outcome = 'downgrade'
            new_classified_at = old_classified_at  # anchor stays at the ORIGINAL timestamp
        else:  # old_kind == 'follow_up' and new_kind == 'first_print'
            direction_outcome = 'upgrade'
            new_classified_at = datetime.now(timezone.utc).isoformat()  # fresh window from now

        record['relevant'] = r.get('relevant', record.get('relevant', True))
        record['confidence'] = r.get('confidence', 0)
        record['category'] = r.get('category', record.get('category', ''))
        record['direction'] = r.get('direction')
        record['reason'] = r.get('reason', record.get('reason', ''))
        record['summary'] = r.get('summary', record.get('summary', ''))
        record['uncertainty_score'] = r.get('uncertainty_score', 0)
        record['tier'] = tier
        record['kind'] = new_kind
        record['gate_pass'] = r.get('gate_pass', True)
        record['reaction_only'] = bool(r.get('reaction_only'))
        if r.get('hard_keep'):
            record['hard_keep'] = r['hard_keep']
        if r.get('hard_keep_override'):
            record['hard_keep_override'] = True
        record['tier_reasoning'] = r.get('reasoning', '')
        record['classified_at'] = new_classified_at
        record.pop('drop_reason', None)
        if r.get('drop_reason'):
            record['drop_reason'] = r['drop_reason']

        if is_pin:
            pins[pin_idx] = record
            self.save_pinned_stories(pins)
        else:
            gemini_cache[headline] = record
            try:
                atomic_write_json(gemini_cache_file, gemini_cache)
            except Exception as e:
                return {'ok': False, 'error': f'Reclassified but failed to persist: {e}'}

        pulse_logger.log(
            f"🔁 Force reclassify | {'pin' if is_pin else 'cache'} | '{headline[:60]}' | {direction_outcome} | "
            f"kind {old_kind} → {new_kind} | tier {old_tier} → {tier} | "
            f"direction {old_direction} → {record['direction']} | "
            f"confidence {old_confidence} → {record['confidence']} | "
            f"clock_anchor {old_classified_at} → {new_classified_at}"
        )

        return {
            'ok': True,
            'headline': headline,
            'store': 'pin' if is_pin else 'cache',
            'direction_outcome': direction_outcome,
            'old_kind': old_kind, 'new_kind': new_kind,
            'old_tier': old_tier, 'new_tier': tier,
            'old_direction': old_direction, 'new_direction': record['direction'],
            'old_confidence': old_confidence, 'new_confidence': record['confidence'],
            'old_classified_at': old_classified_at, 'new_classified_at': new_classified_at,
        }

    # ── Pinned Stories Store ─────────────────────────────────────────────────

    def _load_blocklist_strings(self):
        """Load geo blocklist as a list of lowercase strings for matching."""
        try:
            if os.path.exists(self.GEO_BLOCKLIST_FILE):
                with open(self.GEO_BLOCKLIST_FILE, 'r') as f:
                    raw = json.load(f)
                return [b.lower() for b in raw] if isinstance(raw, list) else []
        except Exception:
            pass
        return []

    @staticmethod
    def is_article_too_old(timestamp_str, max_hours=MAX_ARTICLE_AGE_HOURS):
        """Return True if the article's timestamp is older than max_hours.
        Fails CLOSED (treats as too old) on a missing or malformed
        timestamp — this function exists specifically to enforce a
        freshness ceiling, so bad/missing input should never be read as
        "keep it forever." """
        if not timestamp_str:
            return True
        try:
            dt = datetime.fromisoformat(timestamp_str.replace('Z', '+00:00'))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            age_hours = (datetime.now(timezone.utc) - dt).total_seconds() / 3600
            return age_hours > max_hours
        except Exception:
            return True

    @staticmethod
    def _pin_ttl_timestamp(story):
        """First non-empty of published_at/timestamp/date on a pinned-story
        record. Pins expire by when the underlying ARTICLE was published,
        not by when the system got around to pinning it — otherwise an
        article that took a while to get classified and pinned would get
        a fresh 48h lease from that late pin time instead of its real age.
        (Folded in from the former pipelines/geo_pin_ttl.py monkeypatch —
        same logic, now native.)"""
        for field in ('published_at', 'timestamp', 'date'):
            val = (story.get(field) or '').strip()
            if val:
                return val
        return ''

    def _pin_parsed_timestamp(self, ts):
        """Parse a pin's article timestamp (ISO or display-formatted,
        e.g. "Aug 29, 10:00 AM EST") into an aware datetime, or None on
        failure. Factored out of _pin_is_expired() so the published_at
        backfill pass (update_pinned_store()) can compute expires_at
        using the identical parse logic instead of duplicating it."""
        if not ts:
            return None
        try:
            dt = _parse_article_ts(ts)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            # UTC, so "+ 48h" (expires_at) is elapsed time even across a DST change.
            return dt.astimezone(timezone.utc)
        except Exception:
            return None

    def _clock_expired(self, entry):
        """Score/board clock for a classification entry. A folded follow-up
        (event_folded, see _event_decide() Rule A) has NO clock of its own:
        it expires with the original card — clock_anchor (the original's
        clock start) + clock_hours (the original's window, 48h for a
        first_print). Everything else keeps its own classified_at clock,
        24h for follow_up, 48h otherwise (unchanged)."""
        anchor = entry.get('clock_anchor')
        if anchor:
            return self.is_article_too_old(anchor, max_hours=entry.get('clock_hours') or MAX_ARTICLE_AGE_HOURS)
        return self.is_article_too_old(
            entry.get('classified_at', ''),
            max_hours=24 if entry.get('kind') == 'follow_up' else MAX_ARTICLE_AGE_HOURS)

    def _pin_is_expired(self, story):
        """Fails CLOSED (treats as expired) on a missing or unparseable
        timestamp, same reasoning as is_article_too_old(). Kept as its own
        check rather than reusing is_article_too_old() directly because it
        parses via dateutil (handling display-formatted strings like
        pin['timestamp'], e.g. "Aug 29, 10:00 AM EST", not just ISO 8601)
        and needs the EST/EDT tzinfo map to do it. Ages by kind_hours (24
        for a follow_up pin, 48 otherwise) rather than a flat
        MAX_ARTICLE_AGE_HOURS — under the current pin-creation rules
        (update_pinned_store() excludes follow_up from ever being pinned,
        and a refresh never changes an existing pin's kind) every pin is
        first_print today, so this is a no-op in practice — but it's the
        correct plumbing rather than an assumption, and costs nothing if
        that exclusion rule ever changes. Not a third clock — same two."""
        if story.get('clock_anchor'):
            return self._clock_expired(story)
        ts = self._pin_ttl_timestamp(story)
        dt = self._pin_parsed_timestamp(ts)
        if dt is None:
            return True
        age_hours = (datetime.now(timezone.utc) - dt).total_seconds() / 3600
        kind_hours = 24 if story.get('kind') == 'follow_up' else MAX_ARTICLE_AGE_HOURS
        return age_hours > kind_hours

    def load_pinned_stories(self):
        """Load pinned stories, dropping any that are blocklisted or whose
        underlying article is older than 48 hours (see _pin_is_expired)."""
        try:
            if not os.path.exists(self.pinned_store_file):
                return []
            with open(self.pinned_store_file, 'r') as f:
                pinned = json.load(f)
            manual_blocked = self._load_manual_blocklist_titles()
            blocklist = self._load_blocklist_strings()
            valid = []
            dirty = False
            for story in pinned:
                headline = story.get('headline', '')
                if manual_blocked and headline.lower() in manual_blocked:
                    pulse_logger.log(f"🚫 Manually blocked by user (pinned): {headline[:80]}")
                    dirty = True
                    continue
                if blocklist:
                    headline_lower = headline.lower()
                    matched = [b for b in blocklist if b in headline_lower]
                    if matched:
                        pulse_logger.log(f"🚫 Blocked by blocklist (pinned): {headline[:80]} | matched: {matched[0][:60]}")
                        dirty = True
                        continue
                if self._is_ec_survey_recap(story):
                    pulse_logger.log(
                        f"🚫 Geo EC-survey reject (pinned) | reason=excluded-type: {headline[:80]}"
                    )
                    dirty = True
                    continue
                if self._is_aviation_incident(story):
                    pulse_logger.log(
                        f"🚫 Geo aviation-incident reject (pinned) | reason=below-threshold: {headline[:80]}"
                    )
                    dirty = True
                    continue
                if story.get('kind') not in ('first_print', 'follow_up'):
                    pulse_logger.log(f"⚠️ Pinned story missing/malformed kind '{story.get('kind')}' for '{headline[:60]}' — defaulting to first_print", level="WARNING")
                    story['kind'] = 'first_print'
                    dirty = True
                if self._pin_is_expired(story):
                    pulse_logger.log(f"🕐 Age cutoff (pinned, article timestamp): {headline[:80]}")
                    dirty = True
                    continue
                valid.append(story)
            if dirty:
                self.save_pinned_stories(valid)

            return valid
        except Exception as e:
            pulse_logger.log(f"⚠️ Failed to load pinned stories: {e}", level="WARNING")
            return []

    def save_pinned_stories(self, pinned):
        """Save pinned stories to disk."""
        try:
            atomic_write_json(self.pinned_store_file, pinned)
        except Exception as e:
            pulse_logger.log(f"⚠️ Failed to save pinned stories: {e}", level="WARNING")

    @staticmethod
    def _unpin_headline_key(text):
        """Comparison key for unpin matching: HTML entities decoded, curly
        quotes/apostrophes folded to ASCII, whitespace collapsed, casefolded."""
        import html as _html
        t = _html.unescape(text or '')
        t = (t.replace('\u2018', "'").replace('\u2019', "'").replace('\u201b', "'")
              .replace('\u2032', "'").replace('`', "'")
              .replace('\u201c', '"').replace('\u201d', '"').replace('\u201f', '"'))
        return ' '.join(t.split()).casefold()

    def unpin_story(self, headline, link=None):
        """Manual, on-demand lever: remove the pin from a pinned story.

        The article itself is NOT blocked or deleted — it stays in the
        classification cache and lives out its normal 24h/48h clock like
        any unpinned card. Only the pin record is removed.

        Matching: the pin's stored `link` (stable key) when the caller sends
        one, else the headline compared via _unpin_headline_key(). Exactly
        ONE pin record is removed (the first match).

        Returns {'ok': True, 'headline': ...} on success,
        {'ok': False, 'error': ...} if not found or on failure.
        """
        try:
            if not os.path.exists(self.pinned_store_file):
                return {'ok': False, 'error': 'No pinned stories file'}
            with open(self.pinned_store_file, 'r') as f:
                pinned = json.load(f)
            original_count = len(pinned)
            want_key = self._unpin_headline_key(headline)
            want_link = (link or '').strip()
            hl_hits = [i for i, s in enumerate(pinned)
                       if self._unpin_headline_key(s.get('headline', '')) == want_key]
            link_hits = [i for i, s in enumerate(pinned)
                         if want_link and (s.get('link') or '').strip() == want_link]
            both = [i for i in link_hits if i in hl_hits]
            hits = both or link_hits or hl_hits
            if not hits:
                return {'ok': False, 'error': 'Headline not found in pinned stories'}
            idx = hits[0]
            removed = pinned[idx]
            remaining = pinned[:idx] + pinned[idx + 1:]
            self.save_pinned_stories(remaining)
            matched_by = 'link+headline' if both else ('link' if link_hits else 'headline')
            pulse_logger.log(f"📌 Unpinned | {removed.get('headline', '')[:80]} | matched_by={matched_by} | {original_count} → {len(remaining)} pinned")
            return {'ok': True, 'headline': removed.get('headline', headline),
                    'matched_by': matched_by,
                    'pinned_before': original_count, 'pinned_after': len(remaining)}
        except Exception as e:
            pulse_logger.log(f"⚠️ Unpin failed: {e}", level="WARNING")
            return {'ok': False, 'error': str(e)}

    # Fields a same-story merge never copies from an incoming follow_up onto
    # an original first_print survivor (see _guarded_duplicate_merge()):
    # kind and classified_at drive the survivor's 48h clock (classified_at is
    # what known_relevant/is_article_too_old age a cache entry from), and the
    # event-rule audit fields describe the echo, not the original.
    # EVENT STATE — the single list of per-card fields that decide whether a
    # card is folded into another card's event, whose clock it runs on, and
    # whether it may pin or vote. They describe THIS card's own place in the
    # event graph, never "the story's latest read", so a same-story duplicate
    # merge must never carry them from the incoming echo onto the survivor
    # (11/2 10:12 PM ET: the folded Qeshm duplicate's event_folded/event_key
    # were copied onto "U.S. strikes Iranian targets", folding the card into
    # its own event — Geo 0.0 instead of ~-1.45). Add any new field of this
    # kind HERE; MERGE_KIND_GUARD_KEEP_FIELDS and every merge path derive
    # from it.
    EVENT_FOLD_FIELDS = ('event_folded', 'event_key', 'clock_anchor', 'clock_hours', 't1_live_fold')
    EVENT_STATE_FIELDS = EVENT_FOLD_FIELDS + ('reaction_only', 'keyword_fallback_only', 'ec_folded')

    # Fields a same-story merge never copies from an incoming follow_up onto
    # an original first_print survivor (see _guarded_duplicate_merge()):
    # kind and classified_at drive the survivor's 48h clock (classified_at is
    # what known_relevant/is_article_too_old age a cache entry from), the
    # event-rule audit fields describe the echo, not the original, and the
    # EVENT_STATE_FIELDS are never merged on any path.
    # SURVIVOR CLASSIFICATION — the original card's own Haiku read (what it
    # scores and how it is shown). When the kind guard keeps an original
    # first_print against a follow_up echo, the echo is a restatement: its
    # read describes the echo, not the event, and must not downgrade the
    # survivor (11/2: the Qeshm echo's Tier 3 neutral "restates the
    # already-scored Qeshm strike" overwrote the Tier 1 bearish 0.85 card).
    # gate_pass is included: the political-pressure gate judges the article
    # it was run on; the Sep 18 refresh rule still applies on every
    # non-guarded merge (first_print echo, or follow_up onto follow_up).
    SURVIVOR_CLASSIFICATION_FIELDS = ('relevant', 'confidence', 'category', 'direction', 'reason', 'summary',
                                      'uncertainty_score', 'tier', 'tier_reasoning', 'gate_pass', 'text_source',
                                      'article_text', 'hard_keep', 'hard_keep_override', 'drop_reason',
                                      't1_reject_recheck')
    MERGE_KIND_GUARD_KEEP_FIELDS = (('kind', 'classified_at', 'event_rule', 'pre_rule_kind', 'pre_rule_tier')
                                    + SURVIVOR_CLASSIFICATION_FIELDS + EVENT_STATE_FIELDS)
    # Pin-record names of the survivor's classification (pins store the
    # classification under the same names) — used to restore a cache entry
    # an older merge overwrote. See _clear_self_folds().
    PIN_RESTORE_FIELDS = ('direction', 'tier', 'confidence', 'tier_reasoning', 'summary', 'gate_pass',
                          'uncertainty_score', 'kind')

    @classmethod
    def _keep_survivor_event_state(cls, existing, merged):
        """Survivor's EVENT_STATE_FIELDS win over the incoming read's:
        drop the incoming values, restore the survivor's own (absent stays
        absent). Returns a new dict; never mutates `merged`."""
        out = {k: v for k, v in merged.items() if k not in cls.EVENT_STATE_FIELDS}
        for k in cls.EVENT_STATE_FIELDS:
            if k in existing:
                out[k] = existing[k]
        return out

    def _event_self_fold_key(self, rec, headline, mem):
        """event_key when `rec` is marked folded into the event it ORIGINATED
        (its headline is the event row's origin: sample_headline, or the
        first stored identity — identities[0] is never trimmed); else None.
        A row we can't see proves nothing, so it is left alone."""
        if not isinstance(rec, dict) or not rec.get('event_folded'):
            return None
        key = rec.get('event_key')
        row = (mem or {}).get(key) if key else None
        if not isinstance(row, dict):
            return None
        hn = _event_headline_norm(headline or rec.get('headline') or '')
        if not hn:
            return None
        origins = {_event_headline_norm(row.get('sample_headline') or '')}
        idents = row.get('identities') or []
        if idents and isinstance(idents[0], dict):
            origins.add(idents[0].get('headline_norm') or '')
        return key if hn in origins else None

    def _clear_self_folds(self, records, mem, restore_from=None):
        """Invariant: a card is never folded into its own event. `records` is
        an iterable of (headline, record dict). Clears EVENT_FOLD_FIELDS in
        place on any self-fold, logs once per card/key. A self-fold is the
        mark of a pre-fix merge that also overwrote the survivor's read, so
        when `restore_from` (headline -> unfolded pin record) has this card,
        PIN_RESTORE_FIELDS are restored from it. Returns count."""
        n = 0
        for headline, rec in records:
            key = self._event_self_fold_key(rec, headline, mem)
            if key is None:
                continue
            for k in self.EVENT_FOLD_FIELDS:
                rec.pop(k, None)
            n += 1
            src = (restore_from or {}).get(headline)
            restored = ''
            if isinstance(src, dict) and not src.get('event_folded') and src is not rec:
                for k in self.PIN_RESTORE_FIELDS:
                    if k in src:
                        rec[k] = src[k]
                restored = f" | restored=pin T{src.get('tier')} {src.get('direction')} conf={src.get('confidence')}"
            self._event_log_once('self_fold', (_event_headline_norm(headline), key),
                                 f"EVENT FOLD SELF-CLEARED | key={key} | headline={(headline or '')[:90]}{restored}")
        return n

    @staticmethod
    def _merge_kind_guard_applies(existing_kind, incoming_kind):
        """True when an original first_print (missing kind counts as
        first_print — the default everywhere else in this pipeline) would be
        overwritten by an incoming follow_up. Both-follow_up and any
        incoming first_print merge exactly as before."""
        return (existing_kind or 'first_print') == 'first_print' and incoming_kind == 'follow_up'

    def _log_merge_kind_guard(self, original_headline, incoming_headline=''):
        line = f"MERGE KIND GUARD | original kept first_print | incoming follow_up | headline={original_headline[:90]}"
        if incoming_headline:
            line += f" | incoming_headline={incoming_headline[:90]}"
        pulse_logger.log(line)

    def _guarded_duplicate_merge(self, existing, new_class, original_headline, incoming_headline):
        """Value to write over a same-story survivor's gemini_cache entry.
        Unchanged behavior (return new_class) unless the survivor is
        first_print and the incoming read is follow_up: then the survivor
        keeps MERGE_KIND_GUARD_KEEP_FIELDS (kind, clock, its own
        classification, event state) and the echo only adds fields the
        survivor lacks. EVENT_STATE_FIELDS are never merged on any branch.
        Not used by the EC fold, which is a separate rule."""
        if self._late_attribution_locked(existing):
            # Late-attribution lock: takes the incoming read (then caps it),
            # unchanged — only the clock/audit fields and event state are kept.
            late_keep = ('kind', 'classified_at', 'event_rule', 'pre_rule_kind', 'pre_rule_tier') + self.EVENT_STATE_FIELDS
            merged = {k: v for k, v in new_class.items() if k not in late_keep}
            for k in late_keep:
                if k in existing:
                    merged[k] = existing[k]
            merged['kind'] = 'follow_up'
            merged['tier'] = self._late_attribution_tier(merged.get('direction'), merged.get('tier'))
            pulse_logger.log(
                f"🔧 Geo late-attribution fold held on merge: {original_headline[:90]} | "
                f"incoming {new_class.get('kind')} T{new_class.get('tier')} → follow_up T{merged.get('tier')}"
            )
            return merged
        if not self._merge_kind_guard_applies(existing.get('kind'), new_class.get('kind')):
            return self._keep_survivor_event_state(existing, new_class)
        merged = {k: v for k, v in new_class.items() if k not in self.MERGE_KIND_GUARD_KEEP_FIELDS}
        for k in self.MERGE_KIND_GUARD_KEEP_FIELDS:
            if k in existing:
                merged[k] = existing[k]
        merged['kind'] = 'first_print'
        self._log_merge_kind_guard(original_headline, incoming_headline)
        return merged

    def _refresh_pin_classification(self, headline, new_class, incoming_headline=''):
        """If `headline` currently exists as an active pin, refresh its cached
        direction/tier/confidence/summary in place. Called when a duplicate-event
        merge updates gemini_cache, so the pin never scores off a stale copy
        while gemini_cache holds the current classification."""
        try:
            pinned = self.load_pinned_stories()
            for pin in pinned:
                if pin.get('headline') == headline:
                    pin['direction'] = new_class.get('direction')
                    pin['tier'] = new_class.get('tier')
                    pin['confidence'] = new_class.get('confidence', 0)
                    pin['summary'] = new_class.get('summary', pin.get('summary', ''))
                    # Without this, a pinned gate-failed item (see POLITICAL
                    # PRESSURE ON THE FED — GATE) refreshed via a duplicate-
                    # event merge would keep whatever gate_pass it had before
                    # (or none at all) instead of the current classification's
                    # verdict — exactly the staleness this function exists to
                    # prevent for every other field here.
                    pin['gate_pass'] = new_class.get('gate_pass', True)
                    # Requirement 4 (Sep 18 fix): a pin stores the STORY, not
                    # whatever kind it was first read as, forever. Without
                    # this, a pin created as first_print would stay
                    # first_print (and keep its full, un-folded scoring
                    # weight) even after a later article about the same
                    # story is correctly reclassified follow_up under an
                    # updated prompt/gate — locking in the wrong
                    # classification until TTL expiry instead of the new
                    # evidence taking effect immediately.
                    # EXCEPTION (merge kind guard): a same-story echo read as
                    # follow_up (including one forced by event memory) must
                    # not turn the original first_print pin into follow_up —
                    # the pin keeps first_print and its 48h clock (pin TTL is
                    # published_at/timestamp/date + kind; none of those
                    # timestamps are touched here).
                    if self._late_attribution_locked(pin):
                        # Late-attribution pin stays follow_up / max T3.
                        pin['kind'] = 'follow_up'
                        pin['tier'] = self._late_attribution_tier(pin.get('direction'), pin.get('tier'))
                    elif self._merge_kind_guard_applies(pin.get('kind'), new_class.get('kind')):
                        self._log_merge_kind_guard(headline, incoming_headline)
                    else:
                        pin['kind'] = new_class.get('kind', pin.get('kind', 'first_print'))
                    self.save_pinned_stories(pinned)
                    pulse_logger.log(f"📌 Pin refreshed with updated classification: '{headline[:60]}'")
                    return
        except Exception as e:
            pulse_logger.log(f"⚠️ Pin refresh failed: {e}", level="WARNING")

    _PRICE_REACTION_RE = re.compile(r"price[- ]reaction (cap|piece)", re.IGNORECASE)

    def _reconcile_record(self, rec, tier_field='tier', reasoning_field='tier_reasoning'):
        """Scoring-state invariants derived from a record's OWN reasoning
        text. Pure, idempotent, in-place; returns a list of change messages
        (empty on a no-op). Same rules for a pin / classification-cache
        entry (tier, tier_reasoning) and a served item (haiku_tier,
        haiku_tier_reasoning):
        1) affirmative tier claim in the reasoning wins over the stored tier;
        2) reasoning that invoked the Price-Reaction Cap -> reaction_only,
           first_print kind demoted to follow_up (no score vote).
        Add a new scoring invariant HERE, once, and it runs at startup and
        on every refresh for pins, cache and served items alike."""
        msgs = []
        reasoning = rec.get(reasoning_field) or ''
        claimed = self._reasoning_tier_claim(reasoning)
        if claimed is not None and rec.get(tier_field) != claimed:
            old = rec.get(tier_field)
            rec[tier_field] = claimed
            msgs.append(f"tier reconcile ({{src}}) — reasoning claims Tier {claimed}, "
                        f"stored={old} | using {claimed}")
        if not rec.get('reaction_only') and self._PRICE_REACTION_RE.search(reasoning):
            rec['reaction_only'] = True
            if rec.get('kind') == 'first_print':
                rec['kind'] = 'follow_up'
            msgs.append("reaction reconcile ({src}) — capped price-reaction piece marked "
                        "reaction_only, kind -> follow_up")
        return msgs

    def _reconcile_scoring_state(self, phase='Refresh'):
        """ONE shared path for scoring-correctness self-heals over the stored
        state (pinned_stories.json + gemini_classifications.json). Called at
        startup (phase='Startup', via reconcile_stored_tier_claims()) and at
        the top of every fetch() (phase='Refresh'), so a record that breaks
        an invariant mid-session can never vote until the next restart
        (11/3: the Qeshm oil price-reaction card voted 8:04-11:05 AM ET).
        Idempotent and cheap (two local JSON reads, no network): writes and
        logs ONLY when a record actually changes. Returns (checked, changed)."""
        changed = 0
        checked = 0
        def _emit(msgs, src, headline):
            for m in msgs:
                pulse_logger.log(f"🧭 {phase} {m.format(src=src)} | '{(headline or '')[:60]}'",
                                 level="WARNING")
        try:
            pins = self.load_pinned_stories()
            checked += len(pins)
            pins_changed = False
            for pin in pins:
                msgs = self._reconcile_record(pin)
                if msgs:
                    pins_changed = True
                    changed += len(msgs)
                    _emit(msgs, 'pin', pin.get('headline'))
            if pins_changed:
                self.save_pinned_stories(pins)
        except Exception as e:
            pulse_logger.log(f"⚠️ {phase} tier reconcile (pins) failed: {e}", level="WARNING")
        try:
            cache_file = "/data/gemini_classifications.json"
            if os.path.exists(cache_file):
                with open(cache_file, 'r') as f:
                    cache_data = json.load(f) or {}
                cache_changed = False
                for headline, rec in cache_data.items():
                    if not isinstance(rec, dict):
                        continue
                    checked += 1
                    msgs = self._reconcile_record(rec)
                    if msgs:
                        cache_changed = True
                        changed += len(msgs)
                        _emit(msgs, 'cache', headline)
                if cache_changed:
                    atomic_write_json(cache_file, cache_data)
        except Exception as e:
            pulse_logger.log(f"⚠️ {phase} tier reconcile (cache) failed: {e}", level="WARNING")
        return checked, changed

    def _reconcile_served_items(self, items):
        """Apply the same invariants to an already-built served item list
        (the 3-min cached fetch() result), so a card fixed in the store stops
        voting on THIS refresh rather than on the next live fetch. Logs only
        on change; returns the number of changes."""
        changed = 0
        for item in items or []:
            msgs = self._reconcile_record(item, 'haiku_tier', 'haiku_tier_reasoning')
            for m in msgs:
                pulse_logger.log(f"🧭 Refresh {m.format(src='served')} | '{(item.get('headline') or '')[:60]}'",
                                 level="WARNING")
            changed += len(msgs)
        return changed

    def reconcile_stored_tier_claims(self):
        """Startup self-heal: align stored tiers with affirmative tier claims
        in their own reasoning text, and flag Price-Reaction-Cap records as
        reaction_only (see _reconcile_record()). Covers pinned_stories.json
        and the gemini_classifications.json cache. The same pass runs on
        every refresh from fetch() via _reconcile_scoring_state(); this
        wrapper only adds the always-on startup summary line."""
        checked, changed = self._reconcile_scoring_state('Startup')
        # Always log at startup, even when nothing changed: a clean pass must
        # be distinguishable from a pass that never ran. Runs in __init__ and
        # again in __main__, so every boot shows this line twice. Refresh
        # passes log nothing on a no-op.
        pulse_logger.log(f"RECONCILE TIER ran | checked={checked} changed={changed}")
        return changed

    def reconcile_stored_hard_keep_pins(self):
        """Apply Finding 1 to pins stored before the fix: a price-only
        hard-keep rescued from a Haiku reject is unpinned (follow_ups never
        pin). Idempotent. Always logs one summary line."""
        pinned = self.load_pinned_stories()
        kept, removed = [], 0
        for pin in pinned:
            reason = pin.get('hard_keep')
            if reason is None:
                hk = _geo_hard_keep(pin.get('headline', ''), pin.get('summary'))
                reason = hk['reason'] if hk else None
            # Rescue origin: explicit marker (new pins), or the two traces a
            # pre-fix rescue leaves: an empty summary, or the flat 0.75 that
            # 75bee56f assigns.
            rescued = bool(pin.get('hard_keep_override')) or (
                reason is not None and (not (pin.get('summary') or '').strip()
                                        or pin.get('confidence') == 0.75))
            if reason and rescued and _geo_hk_price_only(reason):
                removed += 1
                pulse_logger.log(f"RECONCILE HARD-KEEP | unpinned price-only rescue | "
                                 f"reason={reason} | headline={pin.get('headline', '')[:80]}")
                continue
            kept.append(pin)
        if removed:
            self.save_pinned_stories(kept)
        pulse_logger.log(f"RECONCILE HARD-KEEP ran | checked={len(pinned)} changed={removed}")
        return {'checked': len(pinned), 'changed': removed}

    def _find_same_story(self, headline, summary, candidates):
        """First candidate Haiku calls the same story, or None. A candidate the
        headline changes (reversal, lift, new wave, retaliation, status) is
        never asked about, so it cannot swallow the article."""
        for other, other_class in candidates:
            why = _event_changed_from(headline, other)
            if why:
                pulse_logger.log(f"DUP CHECK SKIPPED | reason={why} | headline={headline[:90]} | against={other[:60]}")
                continue
            if self.is_same_story(headline, other, summary, other_class.get('summary', '')):
                return other
        return None

    def is_same_story(self, new_headline, other_headline, new_summary='', other_summary=''):
        """Ask Haiku whether two articles cover the same underlying story.

        Judged on headline PLUS each article's own summary: a re-titled or
        roundup article's headline can point at a side detail while its story
        is the event already on the board, and a headline-only comparison
        structurally misses those. A missing summary falls back to the
        headline alone for that side.

        Used only for duplicate-event detection (re-titled coverage of one event),
        never as a pin/scoring eviction gate — a SAME verdict here merges or skips
        a redundant classification entry, it does not remove either article's
        eligibility to score."""
        if self.anthropic_client is None:
            return False
        try:
            new_block = f"NEW ARTICLE: {new_headline}"
            if (new_summary or '').strip():
                new_block += f"\nNEW ARTICLE SUMMARY: {new_summary.strip()[:600]}"
            other_block = f"EXISTING ARTICLE: {other_headline}"
            if (other_summary or '').strip():
                other_block += f"\nEXISTING ARTICLE SUMMARY: {other_summary.strip()[:600]}"
            prompt = f"""You are evaluating whether two news articles are about the same underlying geopolitical or market story.

{new_block}
{other_block}

Are these two articles covering the same underlying story or event — even if the outcome has changed or the angle is different? Judge the underlying event, not the headline wording: a headline may spotlight a different detail of the same event, so when the headlines alone are ambiguous, decide from what each article is actually about.

Examples of SAME story:
- "Hormuz blockade tightens" and "Iran opens Hormuz to commercial vessels" — same story, outcome changed
- "U.S.-Iran talks stall" and "Iran agrees to ceasefire terms" — same story, new development
- "Fed signals rate hike" and "Fed raises rates by 25bps" — same story, event occurred

Examples of DIFFERENT story:
- "Iran blockade" and "China tariffs escalate" — different geopolitical events
- "Fed rate decision" and "CPI data surprise" — different market events

Respond with only one word: SAME or DIFFERENT"""

            response = self.anthropic_client.messages.create(
                model="claude-haiku-5-5",
                max_tokens=10,
                thinking=_NO_THINKING,
                messages=[{"role": "user", "content": prompt}]
            )
            result = _first_text(response).strip().upper()
            if result not in ("SAME", "DIFFERENT"):
                pulse_logger.log(
                    f"⚠️ is_same_story() unreadable reply {result[:40]!r} "
                    f"(stop_reason={getattr(response, 'stop_reason', None)}) — treated as DIFFERENT | "
                    f"headline={new_headline[:90]}", level="WARNING")
            return result == "SAME"
        except Exception as e:
            pulse_logger.log(f"⚠️ Haiku story comparison failed: {e}", level="WARNING")
            return False

    def has_outcome_diverged(self, existing_summary, existing_reason, new_summary, new_reason,
                             headline='', anchor=''):
        """Ask Haiku whether two same-story classifications actually describe a
        different underlying outcome, despite matching direction/tier/confidence
        labels. Only ever called when those three labels already agree — this is
        the check for exactly that blind spot (e.g. "trade deal near-final" vs
        "50% retaliatory tariffs imposed" can both score bearish/tier-2 for
        unrelated reasons, so label agreement alone can't tell real staleness
        from coincidence).

        True ONLY on a parsed DIVERGED answer. Every non-answer — no client,
        empty summary/reason text on either side, an unparseable reply, or an
        API error — returns False (fallback): is_same_story() already said
        SAME, and a check that could not run must never override that verdict
        (Nov 16 chip-loophole double count). One OUTCOME DIVERGENCE CHECK line
        per call names the result and why."""
        def done(result, diverged, detail=''):
            pulse_logger.log(
                f"OUTCOME DIVERGENCE CHECK | result={result} | treated_as={'diverged' if diverged else 'same'}"
                + (f" | {detail}" if detail else '')
                + f" | headline={(headline or '')[:90]} | anchor={(anchor or '')[:60]}")
            return diverged
        if self.anthropic_client is None:
            return done('fallback-error', False, 'no Haiku client')
        existing_text = (existing_summary or existing_reason or '').strip()
        new_text = (new_summary or new_reason or '').strip()
        if not existing_text or not new_text:
            side = 'anchor' if not existing_text else 'new'
            return done('fallback-empty', False, f"empty summary/reason on {side}")
        try:
            prompt = f"""You are comparing two market/geopolitical event summaries that have already been classified as the same underlying story, with matching direction and impact tier.

EXISTING SUMMARY: {existing_text}

NEW SUMMARY: {new_text}

Despite matching direction/tier, has the underlying situation materially changed between these two summaries — e.g. a negotiation becoming an actual action taken, a threat becoming a confirmed event, a deal being reached or falling through, or any other concrete change in what actually happened (not just different wording for the same state of affairs)?

Respond with only one word: DIVERGED or UNCHANGED"""

            response = self.anthropic_client.messages.create(
                model="claude-haiku-5-5",
                max_tokens=10,
                thinking=_NO_THINKING,
                messages=[{"role": "user", "content": prompt}]
            )
            raw = _first_text(response)
        except Exception as e:
            return done('fallback-error', False, f"error={str(e)[:120]}")
        verdict = _parse_divergence_reply(raw)
        if verdict is None:
            return done('fallback-unparseable', False, f"reply={raw.strip()[:40]!r}")
        return done(verdict, verdict == 'diverged')

    def _event_fold_of(self, anchor, existing):
        """Fold fields placing an item on the event the anchor card belongs to
        (the anchor's own fold target, else the event-memory row holding the
        anchor's headline), or None when no such row exists."""
        try:
            with self._event_memory_lock:
                mem, _ = self._load_event_memory()
        except Exception:
            return None
        key = existing.get('event_key') if existing.get('event_folded') else None
        if key not in mem:
            ident = {'headline_norm': _event_headline_norm(anchor), 'story_url': ''}
            key = next((k for k, row in mem.items() if _event_is_same_article(row, ident)), None)
        if key is None:
            return None
        row = mem[key]
        return {'event_folded': True, 'event_key': key,
                'clock_anchor': row.get('clock_start') or row.get('first_seen'),
                'clock_hours': row.get('clock_hours') or (
                    24 if row.get('haiku_kind_on_first_seen') == 'follow_up' else MAX_ARTICLE_AGE_HOURS)}

    def _outcome_divergence_resolve(self, headline, anchor, existing, new_class, r):
        """Same-story item whose labels match its anchor's: return `anchor`
        to handle it as a duplicate, or None to keep it on the board.

        One rule at every tier (generalizes the Tier 1 live-fold guard): a
        divergence keep never becomes a second independent vote on the same
        event. Only a REAL STATE CHANGE keeps its own card and vote, i.e. the
        headline's core action moved to a different event class than the
        anchor's (_event_kind_class: talks/deal -> strike, threat -> tariff
        imposed, ...) or names an escalation class (_T1_ESCALATION_CLASSES)
        the anchor never named. (A direction or tier flip never reaches here:
        those are the label changes the caller already merges on.) Any other
        DIVERGED read is a new fact on the same event: folded into the
        anchor's event — visible, anchor's clock, no pin, no vote."""
        if r.get('t1_live_fold'):
            pulse_logger.log(
                f"GEO T1 LIVE FOLD | outcome-divergence keep skipped | folded into live Tier 1 event "
                f"{r.get('event_key')} | headline={headline[:90]}")
            return anchor
        if not self.has_outcome_diverged(
            existing.get('summary', ''), existing.get('reason', ''),
            new_class.get('summary', ''), new_class.get('reason', ''),
            headline=headline, anchor=anchor
        ):
            return anchor
        pulse_logger.log(f"🧭 Outcome divergence detected despite matching labels: '{headline[:60]}' vs anchor '{anchor[:60]}'")
        change = _event_state_change(anchor, headline)
        if not change and not r.get('event_folded'):
            fold = self._event_fold_of(anchor, existing)
            if fold is None:
                pulse_logger.log(
                    f"GEO KEEP skipped | reason=outcome-divergence | no state change, anchor event not in memory | "
                    f"handled as duplicate of '{anchor[:60]}' | headline={headline[:90]}")
                return anchor
            for k, v in fold.items():
                r[k] = new_class[k] = v
        pulse_logger.log(
            f"GEO KEEP | reason=outcome-divergence | "
            + (f"state_change={change}" if change else "no state change (new fact)")
            + f" | not a duplicate of '{anchor[:60]}' | "
            + (f"folded into event {r.get('event_key')} (original clock {r.get('clock_anchor')} +{r.get('clock_hours')}h, no vote)"
               if r.get('event_folded') else "kept as own card")
            + f" | headline={headline[:90]}")
        return None

    def update_pinned_store(self, new_items, classifications):
        """Update pinned store with newly Haiku-verified high-confidence articles."""
        pinned = self.load_pinned_stories()

        for r in classifications:
            idx = r['id'] - 1
            if idx >= len(new_items):
                continue
            if not r.get('relevant') or r.get('confidence', 0) < 0.75:
                continue
            if r.get('direction', 'neutral') == 'neutral':
                continue
            if r.get('event_folded') or r.get('kind') == 'follow_up':
                # A follow_up's only claim to relevance is borrowed from
                # whatever it's restating — if the underlying story needs
                # to survive past a feed gap, its first_print already had
                # its own independent shot at getting pinned. Letting a
                # restatement spawn its own pin would give it the pin
                # mechanism's ~48h-from-article-time window instead of its
                # intended 24h ceiling, and is the same "stacking" pattern
                # Section 2.3 already warns against for tiers, showing up
                # in the pin mechanism instead.
                continue

            if r.get('reaction_only'):
                # Price-reaction items never pin, whatever their kind. This
                # second guard does not depend on the campaign step having run.
                continue

            article = new_items[idx]
            headline = article.get('headline', '')
            if self._is_ec_survey_recap(article):
                pulse_logger.log(
                    f"🚫 Geo EC-survey reject (pin skipped) | reason=excluded-type: {headline[:80]}"
                )
                continue
            if self._is_aviation_incident(article):
                pulse_logger.log(
                    f"🚫 Geo aviation-incident reject (pin skipped) | reason=below-threshold: {headline[:80]}"
                )
                continue
            tier = r.get('tier')
            if tier not in (1, 2, 3):
                tier = None
            if tier is None:
                # Ticket 2: a directional read with no tier never pins (no
                # untyped pin). A later Haiku tier re-admits the story.
                self._geo_log_drop(headline, 'below-threshold', 'detail=keyword backup returned no tier')
                continue
            pin_kind = r.get('kind')
            if pin_kind not in ('first_print', 'follow_up'):
                # Same raw Haiku response background_classify() already
                # resolved and warned about for this headline moments ago
                # in this same cycle — not a second independent failure,
                # so no second warning here.
                pin_kind = 'first_print'

            # Normalize the raw Haiku response onto the classification's
            # own field names (reasoning -> tier_reasoning; tier/kind
            # overlaid with the already-resolved values above) so the pin
            # can be built from the same CLASSIFICATION_TO_ITEM_FIELDS
            # list every other classification-copy site uses, instead of
            # a fourth hand-typed field subset.
            resolved = dict(r)
            resolved['tier'] = tier
            resolved['kind'] = pin_kind
            resolved['tier_reasoning'] = r.get('reasoning', '')
            # dict(r) leaves these absent (None via .get()) if Haiku's raw
            # response omitted them — pin default-to-0 to match
            # background_classify()'s own new_class convention, rather
            # than silently dropping the key.
            resolved['confidence'] = r.get('confidence', 0)
            resolved['uncertainty_score'] = r.get('uncertainty_score', 0)

            # Pin invariant: no pin without a non-empty summary. Uses `or`,
            # not a .get default, so a present-but-empty summary ('') also
            # falls back to the feed description.
            pin_summary = (r.get('summary') or '').strip() or (article.get('description') or '').strip()
            if not pin_summary:
                pulse_logger.log(f"📌 PIN SKIPPED | empty summary and description | headline={headline[:80]}")
                continue

            new_entry = {
                'headline': headline,
                'summary': pin_summary,
                'source': article.get('source', ''),
                'timestamp': article.get('timestamp', ''),
                'date': article.get('date', ''),
                'link': article.get('link', ''),
                'pinned_at': datetime.now(timezone.utc).isoformat(),
                # STORED source text, not the summary/tier_reasoning — required
                # for force_reclassify() to judge against the exact text Haiku
                # originally saw, never a live re-fetch of story_url (pages get
                # edited/paywalled/redirected). Retained for the pin's full
                # on-disk lifetime, not gated by any TTL. Already bounded by
                # fetch_full_article()'s existing 3000-char cap — no new size
                # limit needed. Empty string (not omitted) when only a
                # description-length fallback was available, so a later
                # reclassify attempt can fail with a clear "no stored source
                # text" error instead of silently reclassifying off a stub.
                'article_text': article.get('_full_text', ''),
                # NEW field (pins had no clock-anchor concept before this
                # feature): when this pin's CURRENT kind was last set. Set
                # here at creation; updated by force_reclassify() per its
                # direction-dependent rule. NOT currently read by any
                # existing pin-eviction/scoring code — pins still purge on
                # the unchanged, flat, article-publish-date-based 48h TTL in
                # load_pinned_stories(). This field exists solely to support
                # accurate force_reclassify() bookkeeping/logging for now.
                'classified_at': datetime.now(timezone.utc).isoformat(),
            }
            for field in self.PIN_CLASSIFICATION_FIELDS:
                val = resolved.get(field)
                if val is not None:
                    new_entry[field] = val

            # Only skip if this exact headline is already pinned — never evict a
            # distinct headline based on a same-story judgment. TTL (48h, in
            # load_pinned_stories) is the sole eviction mechanism.
            already_pinned = any(pin.get('headline', '') == headline for pin in pinned)
            if not already_pinned:
                pinned.append(new_entry)
                pulse_logger.log(f"📌 New story pinned: {headline[:60]}")

        self.save_pinned_stories(pinned)

        # Backfill published_at on any pin missing it, sourced from this same
        # cycle's new_items (published_at/timestamp/date fallback chain).
        # New entries above never set published_at directly, so this is what
        # actually populates it — which is what _pin_is_expired() reads.
        # Folded in from the former geo_pin_ttl.py monkeypatch, which ran
        # this as a genuinely separate pass re-reading the just-saved file;
        # preserved as-is (two passes, not merged into the loop above) to
        # keep this refactor behavior-identical rather than restructuring it.
        by_hl = {}
        for article in new_items or []:
            hl = article.get('headline', '')
            if not hl:
                continue
            by_hl[hl] = (
                (article.get('published_at') or '').strip()
                or (article.get('timestamp') or '').strip()
                or (article.get('date') or '').strip()
            )
        try:
            if not os.path.exists(self.pinned_store_file):
                return
            with open(self.pinned_store_file, 'r') as f:
                pinned_on_disk = json.load(f)
            backfill_dirty = False
            for pin in pinned_on_disk:
                if (pin.get('published_at') or '').strip():
                    continue
                val = by_hl.get(pin.get('headline', ''), '')
                if val:
                    pin['published_at'] = val
                    parsed = self._pin_parsed_timestamp(val)
                    if parsed is not None:
                        kind_hours = 24 if pin.get('kind') == 'follow_up' else MAX_ARTICLE_AGE_HOURS
                        pin['expires_at'] = (parsed + timedelta(hours=kind_hours)).isoformat()
                    backfill_dirty = True
            if backfill_dirty:
                self.save_pinned_stories(pinned_on_disk)
        except Exception as e:
            pulse_logger.log(f"⚠️ Pin published_at backfill failed: {e}", level="WARNING")

    def backfill_missing_tiers(self, active_headlines):
        """One-time-per-article maintenance pass: assign Haiku contextual tier to any
        cached classification that predates the tier field. Restricted to headlines
        currently active in this pipeline run (active_headlines) — never scans the
        full historical cache. Skips entries that already have a valid tier — safe to
        call repeatedly, becomes a no-op once the active set is fully backfilled.
        Processes one article per Haiku call so a single malformed response can't
        block the rest of the batch."""
        if self.anthropic_client is None:
            return
        gemini_cache_file = "/data/gemini_classifications.json"
        try:
            if not os.path.exists(gemini_cache_file):
                return
            with open(gemini_cache_file, 'r') as f:
                gemini_cache = json.load(f)
        except Exception as e:
            pulse_logger.log(f"⚠️ Tier backfill — failed to load Haiku classification cache: {e}", level="WARNING")
            return

        active_set = set(active_headlines)
        missing = {
            headline: entry for headline, entry in gemini_cache.items()
            if headline in active_set and entry.get('relevant') and entry.get('tier') not in (1, 2, 3)
            # A gate-failed item (see POLITICAL PRESSURE ON THE FED — GATE)
            # deliberately has no tier — that's a permanent, correct state,
            # not "predates the tier field, needs backfilling." Without this
            # exclusion, this pass would assign one via its own separate,
            # narrower prompt (no gate awareness at all) and silently
            # reintroduce a nonzero score for an item calculate_score() was
            # explicitly told to zero out.
            and entry.get('gate_pass', True) is not False
        }
        if not missing:
            return

        pulse_logger.log(f"🔄 Tier backfill — {len(missing)} active article(s) missing tier field, classifying via Haiku one at a time...")

        updated = 0
        for headline, entry in missing.items():
            context = entry.get('summary') or entry.get('reason') or ''

            prompt = f"""You are assisting a professional NQ and ES futures day trader with pre-market preparation.

Classify the magnitude of this article's market impact into one of three tiers, using the available context — not headline keywords.

Tier 1 (±1.7): Active war or escalation between major powers, nuclear threats/incidents, major confirmed peace deals or ceasefires that meaningfully reduce geopolitical risk, or credible major supply disruptions (e.g. Hormuz closure threat).
Tier 2 (±0.75): Significant troop buildups, major diplomatic breakdowns, new meaningful sanctions, or credible energy market threats that are not Tier 1 level.
Tier 3 (±0.35): Minor diplomatic noise, corporate geopolitical news, speculative or secondary headlines with limited immediate market relevance.

Key rules:
- Prioritize actual market impact and context over headline keywords. The presence of words like "ceasefire" or "deal" does not automatically make something Tier 1 — evaluate whether a real, credible development occurred.
- When uncertain between tiers, default to the lower tier.
- FOLLOW-UP TIER RULE: When the article is a FOLLOW_UP (reaction, commentary, or interview about an already-covered event), tier based on what THIS article contributes — not the parent event's magnitude. A follow-up that introduces no new action, no new policy, and no new escalation is Tier 3, even if the event it reacts to was Tier 1 or Tier 2. The parent event's tier belongs to the parent's card; re-tiering the same event through its reactions is double-counting. Example: a leader's TV interview commenting on an already-scored sanctions decision is Tier 3 (secondary headline), not Tier 2, because the interview itself changes nothing — the sanctions decision was the Tier 2 event, and it already has its card.
- Price-Reaction Cap: When an article's primary subject is a market price move — oil, gas, gold, equities, bonds, currencies, or volatility spiking or plunging — caused by a geopolitical event, rather than the event itself, cap the tier at Tier 2 even if the underlying event is Tier 1. The Tier 1 weight belongs to the event's own card; the price move is that event's market impact, not a second event. Scoring the same underlying risk at Tier 1 twice (once as the event, once as its price reaction) is double-counting. If the price move reveals a genuinely NEW event not already covered (e.g., the article reports a previously unknown attack as the cause), tier the new event on its own merits — but price action alone never upgrades it. Also return "reaction_only": true when this cap applies and the article itself reports no genuinely new geopolitical event. The pipeline then keeps the article visible as a follow-up but gives it no score vote, because the event's own card carries the vote. Omit "reaction_only" (or set it false) whenever the article does report a genuinely new event.
- De-escalation and peace developments are generally Bullish for US equities. Escalation and conflict are generally Bearish.
- Oil/Energy Rule: Falling oil prices caused by geopolitical de-escalation or peace deals are Bullish for equities. Only classify oil price moves as Bearish when driven by demand destruction, recession fears, or oversupply.
- EC PRINTS ARE NOT GEO. Reject as not relevant (relevant: false, no tier, no kind) when the article is primarily a scheduled US data print or household survey recap. This includes Conference Board Consumer Confidence / Expectations / Present Situation, University of Michigan consumer sentiment, JOLTS, Initial or Continuing Jobless Claims, ADP, ISM, PMI, Retail Sales, Housing Starts, Durable Goods, Existing or New Home Sales, Personal Income/Spending, and any "consumer optimism / household mood / confidence slides" write-up of those prints. NFP, CPI (any variant), Core PCE, and GDP are also EC-owned — if the article is only "the number came out," reject it. Geo may keep an article that uses a print as one sentence inside a NEW policy, war, tariff, or supply-chain action (example: "White House announces oil-export ban after CPI print") — the action is the event, not the print. Never use "50% relative deviation" or "Major Economic Data Exception." Those phrases are retired. Percent-miss math lives only in pipelines/economic_calendar.py.

Return ONLY a JSON object with no markdown, no explanation, no preamble. Exactly this format:
{{"tier": 1, "direction": "bullish", "reasoning": "One short sentence explaining the tier and direction choice", "confidence": 0.85}}

Use only "bearish", "bullish", or "neutral" for direction.
Use tier as an integer: 1, 2, or 3.
Use confidence between 0.0 and 1.0.

TITLE: {headline}
CONTEXT: {context}"""

            try:
                response = self.anthropic_client.messages.create(
                    model="claude-haiku-5-5",
                    max_tokens=512,
                    messages=[{"role": "user", "content": prompt}]
                )
                text = _first_text(response).strip()
                if '```' in text:
                    text = text.split('```')[1]
                    if text.startswith('json'):
                        text = text[4:]
                r = json.loads(text)
            except Exception as e:
                pulse_logger.log(f"⚠️ Tier backfill — Haiku call failed for '{headline[:60]}': {e}", level="WARNING")
                continue

            tier = r.get('tier')
            if tier not in (1, 2, 3):
                pulse_logger.log(f"⚠️ Tier backfill — malformed tier '{tier}' for '{headline[:60]}', leaving for keyword fallback", level="WARNING")
                continue
            gemini_cache[headline]['tier'] = tier
            gemini_cache[headline]['tier_reasoning'] = r.get('reasoning', '')
            if r.get('direction'):
                gemini_cache[headline]['direction'] = r['direction']
            if r.get('confidence') is not None:
                gemini_cache[headline]['confidence'] = r['confidence']
            updated += 1
            held = gemini_cache[headline].pop('no_tier_hold', None)
            if isinstance(held, dict):
                # Ticket 2: Haiku's later tier stands; the held story pins now
                # (same gates as any pin; its age clock is still published_at).
                e = gemini_cache[headline]
                try:
                    self.update_pinned_store(
                        [dict(held, headline=headline, description=e.get('summary', ''), _full_text=e.get('article_text', ''))],
                        [dict(e, id=1, reasoning=e.get('tier_reasoning', ''))])
                except Exception as ex:
                    pulse_logger.log(f"⚠️ Tier backfill — pin of held story failed for '{headline[:60]}': {ex}", level="WARNING")
            pulse_logger.log(
                f"🧭 Tier backfill | {headline[:60]} | Tier {tier} | {r.get('direction', 'unknown')} | "
                f"conf={r.get('confidence', 0)} | {r.get('reasoning', '')}"
            )

        if updated:
            atomic_write_json(gemini_cache_file, gemini_cache)
            pulse_logger.log(f"✅ Tier backfill complete — {updated} active article(s) now have Haiku tier")

    def daily_relevance_revalidation(self):
        """Once-daily maintenance pass (not per-cycle): re-run the current Haiku
        relevance prompt against every cached article still within its 48h
        active window and marked relevant. Gives a bad initial classification
        a chance to self-correct within a day, rather than persisting
        untouched for the full 48h TTL. Reuses classify_relevance_batch()
        directly so there is exactly one place the relevance criteria live —
        this pass never duplicates the prompt.

        Chunking (and its safety margin against classify_relevance_batch()'s
        max_tokens output cap) is delegated entirely to
        _classify_relevance_batch_chunked() — this function used to hand-roll
        its own chunk loop at CHUNK_SIZE=25, a SEPARATE choice from the one
        that later demonstrably failed live in fetch_news()'s path (same
        underlying call, same schema, same risk). Two independent chunk-size
        constants for the identical overflow risk is exactly the kind of
        silent-drift bug this project's own audit tooling exists to catch —
        collapsed into one shared constant/implementation instead of letting
        it recur here too."""
        if self.anthropic_client is None:
            return
        gemini_cache_file = "/data/gemini_classifications.json"
        try:
            if not os.path.exists(gemini_cache_file):
                return
            with open(gemini_cache_file, 'r') as f:
                gemini_cache = json.load(f)
        except Exception as e:
            pulse_logger.log(f"⚠️ Daily re-validation — failed to load classification cache: {e}", level="WARNING")
            return

        active_relevant = {
            headline: entry for headline, entry in gemini_cache.items()
            if entry.get('relevant') and not self._clock_expired(entry)
        }
        if not active_relevant:
            return

        total_active = len(active_relevant)
        headlines = list(active_relevant.keys())
        # Re-run using the cached summary as context — no re-fetch of the
        # original URL, which may be paywalled, moved, or removed by now.
        pseudo_articles = [
            {'headline': h, 'description': active_relevant[h].get('summary') or active_relevant[h].get('reason') or '', 'link': ''}
            for h in headlines
        ]
        pulse_logger.log(f"🔄 Daily re-validation — re-checking {total_active} active article(s)")

        results = self._classify_relevance_batch_chunked(pseudo_articles)

        revoked = 0
        processed = 0
        for r in results:
            if not isinstance(r, dict) or 'id' not in r:
                continue
            idx = r['id'] - 1
            if not (0 <= idx < len(pseudo_articles)):
                continue
            headline = pseudo_articles[idx]['headline']
            processed += 1
            hk = None if r.get('relevant') else _geo_hard_keep(headline, gemini_cache[headline].get('summary'))
            if hk:
                pulse_logger.log(f"GEO KEEP | hard_keep={hk['reason']} | overrides=daily re-validation revoke | headline={headline[:90]}")
            elif not r.get('relevant'):
                gemini_cache[headline]['drop_reason'] = self._geo_drop_code(headline, gemini_cache[headline])
                self._geo_log_drop(headline, gemini_cache[headline]['drop_reason'], "daily re-validation revoked relevance")
                gemini_cache[headline]['relevant'] = False
                gemini_cache[headline]['revalidated_at'] = datetime.now(timezone.utc).isoformat()
                gemini_cache[headline]['revalidation_reason'] = r.get('reason', '')
                revoked += 1
                pulse_logger.log(f"🔄 Daily re-validation — revoked relevance: '{headline[:60]}' | {r.get('reason', '')[:100]}")
            else:
                gemini_cache[headline]['revalidated_at'] = datetime.now(timezone.utc).isoformat()

        atomic_write_json(gemini_cache_file, gemini_cache)

        if processed == total_active:
            pulse_logger.log(
                f"✅ Daily re-validation done — {processed}/{total_active} article(s) processed, {revoked} revoked"
            )
        else:
            pulse_logger.log(
                f"⚠️ Daily re-validation — PARTIAL run: {processed}/{total_active} article(s) processed, "
                f"{revoked} revoked. {total_active - processed} article(s) left unrevalidated this cycle.",
                level="WARNING"
            )

    def _ensure_geo_blocklist(self):
        """Seed /data/geo_blocklist.json from the repo-bundled default if it doesn't
        exist on the persistent volume yet. Never creates an empty file."""
        if os.path.exists(self.GEO_BLOCKLIST_FILE):
            return
        repo_seed = os.path.join(os.path.dirname(os.path.dirname(__file__)), 'data', 'geo_blocklist.json')
        try:
            if os.path.exists(repo_seed):
                with open(repo_seed, 'r') as f:
                    seed = json.load(f)
                atomic_write_json(self.GEO_BLOCKLIST_FILE, seed)
                pulse_logger.log(f"📋 Geo blocklist seeded from repo default — {len(seed)} entries")
            else:
                pulse_logger.log("📋 Geo blocklist — no repo seed and no volume file, skipping")
        except Exception as e:
            pulse_logger.log(f"⚠️ Failed to seed geo blocklist: {e}", level="WARNING")

    def _load_manual_blocklist_titles(self):
        """Load titles from the user-driven manual blocklist as a lowercase set."""
        try:
            if os.path.exists(self.GEO_MANUAL_BLOCKLIST_FILE):
                with open(self.GEO_MANUAL_BLOCKLIST_FILE, 'r') as f:
                    raw = json.load(f)
                if isinstance(raw, list):
                    return {entry.get('title', '').lower() for entry in raw if isinstance(entry, dict) and entry.get('title')}
        except Exception as e:
            pulse_logger.log(f"⚠️ Failed to load geo manual blocklist: {e}", level="WARNING")
        return set()


    def _seed_classifications(self):
        """Merge repo-bundled classification entries into /data/gemini_classifications.json
        without overwriting entries that already exist on the volume. This ensures locked
        tier/direction values reach production on deploy while preserving live Haiku
        classifications."""
        volume_file = "/data/gemini_classifications.json"
        repo_seed = os.path.join(os.path.dirname(os.path.dirname(__file__)), 'data', 'gemini_classifications.json')
        try:
            if not os.path.exists(repo_seed):
                return
            with open(repo_seed, 'r') as f:
                seed = json.load(f)
            if not seed:
                return
            if os.path.exists(volume_file):
                with open(volume_file, 'r') as f:
                    existing = json.load(f)
            else:
                existing = {}
            merged = 0
            for title, entry in seed.items():
                if title not in existing:
                    existing[title] = entry
                    merged += 1
            if merged:
                atomic_write_json(volume_file, existing)
                pulse_logger.log(f"📋 Classification seed — merged {merged} new entry(ies) from repo default")
        except Exception as e:
            pulse_logger.log(f"⚠️ Classification seed failed: {e}", level="WARNING")

    def _purge_blocked_from_cache(self):
        """On startup, remove any blocklisted or >48h-old articles from pinned
        stories and classification cache so they never re-enter the pipeline."""
        pulse_logger.log("🧹 Startup purge — scanning pinned stories and classification cache")
        blocklist = self._load_blocklist_strings()

        # Purge from pinned stories
        try:
            if os.path.exists(self.pinned_store_file):
                with open(self.pinned_store_file, 'r') as f:
                    pinned = json.load(f)
                pulse_logger.log(f"🧹 Pinned stories: {len(pinned)} entries before cleaning")
                cleaned = []
                blocked = 0
                aged = 0
                for story in pinned:
                    headline = story.get('headline', '')
                    headline_lower = headline.lower()
                    if blocklist:
                        matched = [b for b in blocklist if b in headline_lower]
                        if matched:
                            pulse_logger.log(f"🗑️ Force-removed pinned article (blocklist): {headline}")
                            blocked += 1
                            continue
                    if self.is_article_too_old(story.get('pinned_at', '')):
                        pulse_logger.log(f"🗑️ Force-removed pinned article (>48h old): {headline}")
                        aged += 1
                        continue
                    cleaned.append(story)
                if blocked or aged:
                    atomic_write_json(self.pinned_store_file, cleaned)
                pulse_logger.log(f"🧹 Pinned stories: {len(cleaned)} entries after cleaning ({blocked} blocked, {aged} aged out)")
        except Exception as e:
            pulse_logger.log(f"⚠️ Failed to purge pinned stories: {e}", level="WARNING")

        # Purge from classification cache
        cache_file = "/data/gemini_classifications.json"
        try:
            if os.path.exists(cache_file):
                with open(cache_file, 'r') as f:
                    classifications = json.load(f)
                pulse_logger.log(f"🧹 Classification cache: {len(classifications)} entries before cleaning")
                keys_to_remove = []
                blocked = 0
                aged = 0
                for title, entry in classifications.items():
                    title_lower = title.lower()
                    if blocklist:
                        matched = [b for b in blocklist if b in title_lower]
                        if matched:
                            pulse_logger.log(f"🗑️ Force-removed classification (blocklist): {title}")
                            keys_to_remove.append(title)
                            blocked += 1
                            continue
                    if self.is_article_too_old(entry.get('classified_at', '')):
                        keys_to_remove.append(title)
                        aged += 1
                if keys_to_remove:
                    for k in keys_to_remove:
                        del classifications[k]
                    atomic_write_json(cache_file, classifications)
                pulse_logger.log(f"🧹 Classification cache: {len(classifications)} entries after cleaning ({blocked} blocked, {aged} aged out)")
        except Exception as e:
            pulse_logger.log(f"⚠️ Failed to purge classification cache: {e}", level="WARNING")

        # Second, article-time-based pass — the pinned-stories purge above
        # only catches pins whose OWN pinned_at is >48h old. A pin that took
        # a while to get classified could still pass that check while its
        # underlying article is well past 48h old by publish time. Catches
        # anything the pinned_at-based pass above missed. Folded in from the
        # former geo_pin_ttl.py monkeypatch, which ran this as a genuinely
        # separate pass after the original method returned; preserved as a
        # second pass here rather than merged into the loop above, matching
        # its exact prior behavior.
        try:
            if os.path.exists(self.pinned_store_file):
                with open(self.pinned_store_file, 'r') as f:
                    pinned = json.load(f)
                kept = []
                aged = 0
                for story in pinned:
                    if self._pin_is_expired(story):
                        pulse_logger.log(
                            f"🗑️ Force-removed pinned article (>48h from article timestamp): {story.get('headline', '')}"
                        )
                        aged += 1
                        continue
                    kept.append(story)
                if aged:
                    self.save_pinned_stories(kept)
                    pulse_logger.log(f"🧹 Pin TTL — aged out {aged} pin(s) from article timestamp")
        except Exception as e:
            pulse_logger.log(f"⚠️ Pin TTL extra purge failed: {e}", level="WARNING")

    def maybe_reset_geo_blocklist(self):
        """Clear the geo blocklist on Sunday weekly reset, matching EC blocklist schedule."""
        geo_blocklist_file = self.GEO_BLOCKLIST_FILE
        if datetime.now(self.timezone).weekday() != 6:
            return
        this_week = datetime.now(self.timezone).strftime('%Y-%W')
        try:
            if os.path.exists(geo_blocklist_file):
                with open(geo_blocklist_file, 'r') as f:
                    data = json.load(f)
                if isinstance(data, dict) and data.get('__reset_week__') == this_week:
                    return
                if isinstance(data, list) and len(data) == 0:
                    return
        except Exception:
            pass
        atomic_write_json(geo_blocklist_file, {'__reset_week__': this_week})
        pulse_logger.log("🗑️ Geo blocklist cleared — Sunday weekly reset")

    # ── Existing methods (unchanged) ────────────────────────────────────────

    @staticmethod
    def _keyword_matches(text_lower, keyword):
        """Whole-word/whole-phrase match — keyword must not be embedded inside
        a longer word (e.g. 'war' inside 'Edwards', 'rate hike' inside
        'corporate hike'). \\b boundaries are evaluated only at the start/end
        of the matched substring, so this works correctly for multi-word
        phrases too — the internal space in 'rate hike' is matched literally,
        no special handling needed."""
        return re.search(r'\b' + re.escape(keyword) + r'\b', text_lower) is not None

    def is_market_relevant(self, text):
        if not text:
            return False
        text_lower = text.lower()

        # Layer 1 — blocklist: explicit noise, always reject
        for ignore in self.ignore_keywords:
            if self._keyword_matches(text_lower, ignore):
                return False

        # Layer 2 — allowlist: must contain at least one market keyword to
        # proceed. self.company_keywords (bare mega-cap company/ticker names)
        # is deliberately NOT included here — a company name alone is never
        # sufficient; it must be paired with an actual market_keyword (a
        # deal, capex, regulatory, or macro term) in the same text.
        has_market_keyword = any(self._keyword_matches(text_lower, keyword) for keyword in self.market_keywords)
        if not has_market_keyword:
            return False

        return True

    def get_sentiment_score(self, text):
        try:
            result = self.sentiment_analyzer(text[:512])[0]
            score = result['score'] if result['label'] == 'POSITIVE' else -result['score']
            return round(score, 3)
        except Exception as e:
            pulse_logger.log(f"⚠️ Sentiment analyzer failed: {e}", level="WARNING")
            return 0.0

    # Article-page fetch only (not shared with any API call). Some news CDNs
    # hold a bare-UA request open without ever answering; a full browser
    # header set gets a normal response. gzip/deflate only — no brotli dep.
    ARTICLE_FETCH_HEADERS = {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
        'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
        'Accept-Language': 'en-US,en;q=0.9',
        'Accept-Encoding': 'gzip, deflate',
        'Sec-Fetch-Dest': 'document',
        'Sec-Fetch-Mode': 'navigate',
        'Sec-Fetch-Site': 'none',
        'Sec-Fetch-User': '?1',
        'Upgrade-Insecure-Requests': '1',
    }
    # One attempt, no retries, so a hanging or trickling site gives up before
    # _fetch_and_stamp_articles()' 15 s wall-clock cap and falls back cleanly.
    # Worst case: no body = connect 4 + read 6 = 10 s; trickling body = last
    # deadline check at 8 s + one final read wait of 6 s = 14 s.
    ARTICLE_FETCH_TIMEOUT = (4, 6)
    ARTICLE_FETCH_DEADLINE_S = 8

    def fetch_full_article(self, url, fallback_description):
        """Fetch full article text for Gemini context. Falls back to description if paywalled."""
        try:
            started = time.monotonic()
            with requests.get(url, headers=self.ARTICLE_FETCH_HEADERS,
                              timeout=self.ARTICLE_FETCH_TIMEOUT, stream=True) as response:
                if response.status_code != 200:
                    return fallback_description
                # read1 (urllib3 >= 2.3) returns as soon as any bytes arrive
                # (each wait still capped by the read timeout), so the deadline
                # check runs even against a slow-trickling body. Older urllib3
                # (no read1): plain read, still bounded by the 15 s cap upstream.
                chunks = []
                try:
                    while True:
                        if time.monotonic() - started > self.ARTICLE_FETCH_DEADLINE_S:
                            return fallback_description
                        chunk = response.raw.read1(65536, decode_content=True)
                        if not chunk:
                            break
                        chunks.append(chunk)
                    content = b''.join(chunks)
                except (AttributeError, NotImplementedError):
                    content = response.content
            from bs4 import BeautifulSoup
            soup = BeautifulSoup(content, 'html.parser')
            # Remove script, style, nav elements
            for tag in soup(['script', 'style', 'nav', 'header', 'footer', 'aside']):
                tag.decompose()
            # Get paragraph text
            paragraphs = soup.find_all('p')
            text = ' '.join([p.get_text(strip=True) for p in paragraphs[:15]])
            if len(text) < 200:
                return fallback_description
            return text[:3000]
        except Exception:
            return fallback_description

    # ── Event memory + 14-day after-action cap (see module-level helpers) ──

    def _load_event_memory(self):
        """Load /data/geo_event_memory.json, dropping rows whose first_seen
        is older than EVENT_MEMORY_TTL_DAYS. Missing file -> {}. Never
        raises. This file is NOT the classification cache and is never
        touched by _purge_blocked_from_cache()."""
        now = datetime.now(timezone.utc)
        mem, dropped = {}, 0
        try:
            if os.path.exists(GEO_EVENT_MEMORY_FILE):
                with open(GEO_EVENT_MEMORY_FILE, 'r') as f:
                    raw = json.load(f)
                if isinstance(raw, dict):
                    for key, row in raw.items():
                        first_seen = _event_parse_iso(row.get('first_seen')) if isinstance(row, dict) else None
                        if first_seen is None or now - first_seen > timedelta(days=EVENT_MEMORY_TTL_DAYS):
                            dropped += 1
                            continue
                        mem[key] = row
        except Exception as e:
            pulse_logger.log(f"⚠️ EVENT MEMORY load failed, starting empty: {e}", level="WARNING")
            mem = {}
        return mem, dropped

    def _event_ctx(self, headline, summary, description, reason, tier_reasoning, story_url, dated):
        return {
            'headline': headline or '',
            'summary': summary or '',
            'description': description or '',
            'reason': reason or '',
            'tier_reasoning': tier_reasoning or '',
            'story_url': (story_url or '').strip(),
            'published_date': _event_published_date(
                dated.get('date', ''), dated.get('published_at', ''), dated.get('timestamp', '')),
        }

    def _event_log_once(self, tag, headline_norm, line):
        key = (tag, headline_norm)
        if key in self._event_logged:
            return
        self._event_logged.add(key)
        pulse_logger.log(line)

    def _event_decide(self, entry, mem, now, today, scored=None, records=None):
        """Rule B, Rule C, then Rule A (event identity) for one
        classification. Mutates `mem` only;
        returns a decision dict (or None when nothing changes) that
        _apply_event_rules() applies to the classification afterwards.
        `scored`: zero-arg callable -> event-memory keys whose own card holds
        a live vote on today's board (see _event_scored_today()); only
        called by the Tier 1 fold guard. `records`: zero-arg callable ->
        {headline_norm: [classification records]} used to find the card that
        holds the event's vote (_event_host_card()); None = no host checks."""
        ctx = entry['ctx']
        target = entry['target']
        now_iso = now.isoformat()
        haiku_kind = target.get('kind') if target.get('kind') in ('first_print', 'follow_up') else 'first_print'
        haiku_tier = target.get('tier')
        kind, tier = haiku_kind, haiku_tier
        headline = ctx['headline']
        identity = {'headline_norm': _event_headline_norm(headline), 'story_url': ctx.get('story_url') or ''}
        short = headline[:90]
        logs, rules = [], []

        # Rule B — 14-day after-action cap (independent of memory).
        age = _event_resolve_age(ctx, today)
        if age['status'] == 'old':
            kind = 'follow_up'
            if tier in (1, 2):
                tier = 3
            if (kind, tier) != (haiku_kind, haiku_tier):
                rules.append('age_cap')
                age_days = age['age_days'] if age['age_days'] is not None else f'>{AGE_CAP_DAYS}'
                logs.append(
                    f"AGE CAP | event_date={age['event_date']} | age_days={age_days} | "
                    f"haiku_kind={haiku_kind} haiku_tier={haiku_tier} -> kind={kind} tier={tier} | headline={short}"
                )
        elif age['status'] == 'none':
            self._event_log_once('age_skip', identity['headline_norm'],
                                 f"AGE CAP skip | reason=no_event_date | headline={short}")

        # Rule C — late official attribution (see _is_late_attribution()).
        # description is passed only when it is the article's own text, not
        # a Haiku summary copied into it (pins/cached items carry summary there).
        la_desc = ctx.get('description') if ctx.get('description') != ctx.get('summary') else ''
        if self._is_late_attribution({'headline': headline, 'description': la_desc}):
            la_tier = self._late_attribution_tier(target.get('direction'), tier)
            if (kind, tier) != ('follow_up', la_tier):
                prev_kind = kind
                kind, tier = 'follow_up', la_tier
                rules.append('late_attribution')
                logs.append(f"🔧 Geo late-attribution fold: {headline} {prev_kind}→follow_up T{tier if tier is not None else '-'}")

        # Rule A — 7-day event identity bank (one event, one identity).
        # EC-owned prints (jobs/data recaps) never enter geo identity.
        touched = False
        fold = None
        takeover = None
        ec_owned = self._is_ec_survey_recap({'headline': headline, 'description': ctx.get('description'),
                                             'summary': ctx.get('summary')})
        if ec_owned:
            self._event_log_once('ec_owned', identity['headline_norm'],
                                 f"EVENT MEMORY skip | reason=ec_owned_print | headline={short}")
        else:
            ident = _event_identity(ctx, today)
            same_row = None
            for rkey, row in mem.items():
                if _event_is_same_article(row, identity):
                    same_row = rkey
                    break
            if same_row is not None:
                mem[same_row]['last_seen'] = now_iso
                touched = True
            else:
                folds, new_facts = [], []
                refused = set()

                def refuse(reason, rkey, extra=''):
                    # A refused CANDIDATE, never the outcome (see EVENT MATCH DECISION).
                    refused.add(rkey)
                    self._event_log_once('cand_refused', (identity['headline_norm'], rkey, reason),
                                         f"EVENT CANDIDATE REFUSED | reason={reason} | key={rkey}{extra} | "
                                         f"matched=\"{mem[rkey].get('sample_headline', '')[:90]}\" | headline={short}")
                skipped = []
                for rkey, row in mem.items():
                    sim = _event_identity_matches(ident, row)
                    if sim is None:
                        # A row sharing identity tokens that failed a same-event
                        # gate or the overlap minimum is a refused candidate too
                        # (was silent: refused=0 hid the near-miss).
                        miss = _event_identity_miss(ident, row)
                        if miss is not None:
                            refused.add(rkey)
                            skipped.append((miss[1], rkey, miss[0]))
                        continue
                    kind_why = _event_kind_incompatible(headline, row)
                    if kind_why:
                        refuse(f"kind-incompatible {kind_why}", rkey)
                        continue
                    reason = _event_new_fact(ident, row) or _event_escalation(headline, row)
                    if reason is None:
                        folds.append((-sim[1], row.get('first_seen', ''), rkey, sim))
                    else:
                        new_facts.append((rkey, reason))
                if skipped:
                    skipped.sort(reverse=True)
                    self._event_log_once('cand_skipped', identity['headline_norm'],
                                         f"EVENT CANDIDATE SKIPPED | n={len(skipped)} | "
                                         + '; '.join(f"key={k} reason={why} score={sc:.2f}" for sc, k, why in skipped[:3])
                                         + f" | headline={short}")
                full_identity = dict(identity, **ident)
                t1_live = False
                if folds and (kind, tier) == ('first_print', 1) and haiku_kind == 'first_print' and haiku_tier == 1:
                    # Tier 1 first_print guard: Haiku's call stands unless the
                    # row is an event scored on today's board (live vote) with an exact
                    # actor + action + place match. A dropped/unscored event
                    # never takes the vote.
                    kept_folds = []
                    for f in folds:
                        why = self._event_t1_fold_block(ident, mem[f[2]], f[2], scored() if scored else set())
                        if why == 'no-exact-actor-action-place' and records is not None and any(
                                _event_same_pair(ident, _event_identity_of(i))
                                for i in mem[f[2]].get('identities') or []):
                            # Same strike by headline, no place named: may join
                            # the event when it reads the same direction (it
                            # keeps or takes the Tier 1 vote, see below).
                            t1_host = self._event_host_card(mem[f[2]], records())
                            if t1_host and t1_host['direction'] == target.get('direction'):
                                why = None
                        if why is None:
                            kept_folds.append(f)
                        else:
                            refuse(why, f[2], ' | guard=t1_first_print | haiku_kind=first_print tier=1')
                    folds = kept_folds
                    t1_note = ' | t1_guard=live scored card, exact actor+action+place' if folds else ''
                    # Folded onto a live Tier 1 card: the divergence keep may not undo it.
                    t1_live = bool(folds and scored and scored().get(min(folds)[2]) == 1)
                else:
                    t1_note = ''
                if (not folds and scored and (kind, tier) == ('first_print', 1)
                        and haiku_kind == 'first_print' and haiku_tier == 1):
                    # A Tier 1 first_print that matches a LIVE Tier 1 card on
                    # actor + action + place folds into it (no 2nd vote/pin)
                    # unless it carries a narrow new fact.
                    live = self._event_t1_live_match(ident, mem, scored(), identity['headline_norm'], short)
                    if live is not None and _event_escalation(headline, mem[live[2]]):
                        new_facts.append((live[2], _event_escalation(headline, mem[live[2]])))
                        live = None
                    if live is not None and _event_kind_incompatible(headline, mem[live[2]]):
                        refuse(f"kind-incompatible {_event_kind_incompatible(headline, mem[live[2]])}", live[2],
                               ' | guard=t1_live')
                        live = None
                    if live is not None:
                        folds, t1_live = [live], True
                        t1_note = ' | t1_live=live Tier 1 card, actor+action+place, no new fact'
                if folds:
                    # An event whose own clock has already run out can't host a
                    # fold: the folded card would inherit that dead clock and be
                    # skipped as clock_expired next cycle. Skip those events; if
                    # none is live the article stays its own item (own clock).
                    live_folds = []
                    for f in folds:
                        frow = mem[f[2]]
                        fh = frow.get('clock_hours') or (
                            24 if frow.get('haiku_kind_on_first_seen') == 'follow_up' else MAX_ARTICLE_AGE_HOURS)
                        fa = frow.get('clock_start') or frow.get('first_seen')
                        if fa and self._clock_expired({'clock_anchor': fa, 'clock_hours': fh}):
                            self._event_log_once('fold_skip_expired', (identity['headline_norm'], f[2]),
                                                 f"EVENT MEMORY FOLD SKIPPED | event clock expired | key={f[2]} | "
                                                 f"clock=original {fa} +{fh}h | own clock kept | headline={short}")
                        else:
                            live_folds.append(f)
                    refused.update(f[2] for f in folds if f not in live_folds)
                    folds = live_folds
                # Who holds each event's vote. An article that would vote never
                # folds onto an event whose known cards are all non-voting (any
                # tier), or the event would end up with no vote at all. No
                # record at all (not written yet, or blocked by Pierre) is not
                # evidence of that: the fold stands.
                hosts = {}
                if folds and records is not None and self._event_votes(dict(target, kind=kind, tier=tier)):
                    recs = records()
                    for f in folds:
                        hosts[f[2]] = self._event_host_card(mem[f[2]], recs)
                    dead = {f[2] for f in folds if hosts[f[2]] is None and any(
                        i.get('headline_norm') in recs for i in mem[f[2]].get('identities') or [])}
                    for rkey in dead:
                        refuse('fold-target-unscored', rkey, ' | guard=any_tier')
                    folds = [f for f in folds if f[2] not in dead]
                host = hosts.get(min(folds)[2]) if folds else None
                if (host and host['direction'] == target.get('direction')
                        and (tier < host['tier'] or (kind == 'first_print' and host['kind'] == 'follow_up'))):
                    # Same event, stronger article: it takes the vote over
                    # instead of folding. Strongest tier wins; the clock is 48h
                    # from the earliest first_print. The old card stops voting
                    # at score time, and only while this one is really voting
                    # (see calculate_score()), so the event keeps one vote.
                    row_key = min(folds)[2]
                    row = mem[row_key]
                    host_start = row.get('clock_start') or row.get('first_seen')
                    if host['kind'] == 'first_print':
                        start, hours = host_start, MAX_ARTICLE_AGE_HOURS
                    elif kind == 'first_print':
                        start, hours = target.get('classified_at') or now_iso, MAX_ARTICLE_AGE_HOURS
                    else:
                        start, hours = host_start, 24
                    new_tier = min(tier, host['tier'])
                    row['last_seen'] = now_iso
                    row['voter'] = identity['headline_norm']
                    row['clock_start'], row['clock_hours'] = start, hours
                    _event_add_identity(row, full_identity)
                    touched = True
                    takeover = {'event_key': row_key, 'clock_anchor': start, 'clock_hours': hours}
                    rules.append('event_takeover')
                    logs.append(
                        f"GEO MERGE | kept=\"{short}\" | absorbed=\"{host['headline'][:90]}\" | key={row_key} | "
                        f"vote moved: T{host['tier']} {host['kind']} -> T{new_tier} {kind} | clock={start} +{hours}h")
                    tier = new_tier
                    outcome = 'took_over_vote'
                elif folds:
                    _, _, row_key, sim = min(folds)
                    row = mem[row_key]
                    row['last_seen'] = now_iso
                    _event_add_identity(row, full_identity)
                    touched = True
                    clock_hours = row.get('clock_hours') or (
                        24 if row.get('haiku_kind_on_first_seen') == 'follow_up' else MAX_ARTICLE_AGE_HOURS)
                    fold = {'event_key': row_key,
                            'clock_anchor': row.get('clock_start') or row.get('first_seen'),
                            'clock_hours': clock_hours}
                    if t1_live:
                        fold['t1_live'] = True
                    # RULE A KIND OVERRIDE DISABLED — the campaign record owns
                    # kind now (see _geo_campaign_apply). The fold itself
                    # (clock inheritance via event_folded) is unchanged; only
                    # the forced kind flip is removed.
                    rules.append('event_memory')
                    logs.append(
                        f"EVENT MEMORY FOLD (kind kept) | key={row_key} | core={sim[0]} overlap={sim[1]:.2f} | "
                        f"haiku_kind={haiku_kind} | clock=original {fold['clock_anchor']} +{clock_hours}h | "
                        f"matched=\"{row.get('sample_headline', '')[:90]}\"{t1_note} | headline={short}"
                    )
                    logs.append(
                        f"GEO MERGE | kept=\"{(host or {}).get('headline', row.get('sample_headline', ''))[:90]}\" | "
                        f"absorbed=\"{short}\" | key={row_key} | clock={fold['clock_anchor']} +{clock_hours}h")
                    outcome = 'folded'
                else:
                    # Strike clock (before tier): a kinetic act Haiku called
                    # follow_up that matches no same-event row, and no strike
                    # of the same wave (same place, ±1 day) on the board, is a
                    # NEW strike — first_print 48h. Only a toll/rescue/quote
                    # on a strike already on the board stays follow_up.
                    if (kind == 'follow_up' and haiku_kind == 'follow_up' and not rules
                            and 'attack' in (ident.get('kinds') or [])):
                        sc_reason = self._event_strike_clock_reason(ident, mem, new_facts, today)
                        if sc_reason and target.get('talk_forced'):
                            # A talk-forced follow_up (statement/threat headline,
                            # no concrete current fact) is never promoted: no
                            # structured attribution/recap signal exists to
                            # prove an attributed new strike.
                            # Logged directly: kind is unchanged, so no decision
                            # (and no decision logs) is returned for this item.
                            self._event_log_once('strike_clock_blocked', identity['headline_norm'],
                                                 f"STRIKE CLOCK BLOCKED | talk-forced follow_up kept | "
                                                 f"reason=talk force set follow_up; no attributed new strike signal "
                                                 f"(would have: {sc_reason}) | headline={short}")
                            sc_reason = None
                        if sc_reason:
                            # Generality: don't rely solely on the campaign's
                            # talk_forced flag — check for pure talk directly.
                            # A headline that's all talk (speech/preparation
                            # verbs, no concrete current fact) is never a new
                            # strike, even if it mentions one in passing.
                            talk_word = _is_pure_talk(headline, ctx.get('description', ''))
                            if talk_word:
                                self._event_log_once('strike_clock_blocked', identity['headline_norm'],
                                                     f"STRIKE CLOCK BLOCKED | pure-talk follow_up kept | "
                                                     f"reason=talk word '{talk_word}'; no attributed new strike signal "
                                                     f"(would have: {sc_reason}) | headline={short}")
                                sc_reason = None
                        if sc_reason:
                            kind = 'first_print'
                            rules.append('strike_clock')
                            logs.append(f"STRIKE CLOCK | haiku_kind=follow_up -> first_print {MAX_ARTICLE_AGE_HOURS}h | "
                                        f"{sc_reason} | headline={short}")
                    row_key = f"evt|{hashlib.sha1((identity['headline_norm'] + now_iso).encode('utf-8')).hexdigest()[:12]}"
                    mem[row_key] = {
                        'first_seen': now_iso, 'last_seen': now_iso, 'sample_headline': headline,
                        'haiku_kind_on_first_seen': haiku_kind, 'forced_follow_up_count': 0,
                        # The card's own clock — what a later fold inherits.
                        'clock_start': target.get('classified_at') or now_iso,
                        'clock_hours': 24 if kind == 'follow_up' else MAX_ARTICLE_AGE_HOURS,
                        'identities': [full_identity],
                    }
                    touched = True
                    for nk, reason in new_facts:
                        self._event_log_once('new_fact', identity['headline_norm'],
                                             f"NEW FACT | {reason} | vs key={nk} | kept kind={kind} | headline={short}")
                    outcome = 'kept_own_card'
                # The article's one final outcome (refusals above are candidates only).
                self._event_log_once('match_decision', identity['headline_norm'],
                                     f"EVENT MATCH DECISION | outcome={outcome} | key={row_key} | refused={len(refused)} | "
                                     f"headline={short}")

        decision = None
        if (kind, tier) != (haiku_kind, haiku_tier) or fold or takeover:
            decision = {'kind': kind, 'tier': tier, 'haiku_kind': haiku_kind, 'haiku_tier': haiku_tier,
                        'rules': rules, 'logs': logs, 'fold': fold, 'takeover': takeover}
        return decision, touched

    @staticmethod
    def _event_places(ident):
        """Place/target words of an identity: named places/objects and target
        concepts (airport, grid, tanker...) plus named sites; a legacy row
        (headline only) offers every headline word, as in the strike clock."""
        out = _event_plain(ident.get('objects') or []) | set(ident.get('sites') or [])
        if ident.get('legacy'):
            out |= _event_plain(ident.get('tokens') or [])
        return out

    def _event_t1_fold_block(self, ident, row, row_key, scored):
        """None when a Haiku first_print Tier 1 item may fold onto `row`:
        the row's card is scoring on today's board (live vote) AND some stored identity
        matches on actor + action + place exactly (shared actor, no new
        headline actor; shared core action; shared place/target). Else the
        reason code the fold is refused."""
        if row_key not in scored:
            return 'fold-target-unscored'
        mine_actors, mine_hl = set(ident.get('actors') or []), set(ident.get('hl_actors') or [])
        mine_kinds, mine_places = set(ident.get('kinds') or []), self._event_places(ident)
        for stored in row.get('identities') or []:
            s = _event_identity_of(stored)
            s_actors = set(s.get('actors') or [])
            if (mine_actors & s_actors and not (mine_hl - s_actors)
                    and mine_kinds & set(s.get('kinds') or [])
                    and mine_places & self._event_places(s)):
                return None
        return 'no-exact-actor-action-place'

    # Headline words that say nothing about WHERE (stems, see _event_word_stems).
    _T1_WHERE_GENERIC = frozenset({'deadl', 'major', 'lates', 'claim', 'escal', 'tensi', 'killi', 'injur',
                                   'repor', 'again', 'after', 'amid', 'fears', 'times', 'daily', 'world',
                                   'least', 'death', 'toll', 'mount', 'marks', 'leads'})

    def _event_t1_where(self, ident):
        """WHERE words for the live Tier 1 match: place/target words plus the
        headline's own non-action, non-actor word stems ('airport')."""
        return ({w[:5] for w in self._event_places(ident) if len(w) >= 5} | set(ident.get('hl_stems') or [])
                | {w for w in self._event_places(ident) if len(w) < 5}) - self._T1_WHERE_GENERIC

    def _event_t1_new_fact(self, ident, row, headline_norm):
        """Narrow new fact of `ident` against a live Tier 1 card's event row:
        a headline actor named nowhere on the row, or an escalation class
        (_T1_ESCALATION_CLASSES) the row never named. Reason string or None."""
        mine_hl = set(ident.get('hl_actors') or [])
        row_actors = set()
        row_text = ' '.join(s.get('headline_norm') or '' for s in row.get('identities') or [])
        for s in (_event_identity_of(x) for x in row.get('identities') or []):
            row_actors |= set(s.get('actors') or [])
            row_text += ' ' + ' '.join(_event_plain(s.get('tokens') or []))
        new_actor = sorted(mine_hl - row_actors)
        mine_text = ' '.join([headline_norm] + sorted(_event_plain(ident.get('tokens') or [])))
        new_class = [n for n, rx in _T1_ESCALATION_CLASSES if rx.search(mine_text) and not rx.search(row_text)]
        if new_actor:
            return f"new actor {new_actor[0]}"
        if new_class:
            return f"new escalation class {new_class[0]}"
        return None

    def _event_t1_live_match(self, ident, mem, scored, headline_norm, short):
        """Best live Tier 1 card row for a Tier 1 first_print, as a fold
        tuple, or None. Match = some stored identity shares an actor, a core
        action and a WHERE word (_event_t1_where). A narrow new fact keeps the
        item's own vote: a headline actor named nowhere on the card's event,
        or an escalation class (_T1_ESCALATION_CLASSES) the card never named."""
        mine_actors = set(ident.get('actors') or [])
        mine_kinds, mine_where = set(ident.get('kinds') or []), self._event_t1_where(ident)
        best = None
        for rkey, row in mem.items():
            if scored.get(rkey) != 1:
                continue
            stored = [_event_identity_of(s) for s in row.get('identities') or []]
            hit = None
            for s in stored:
                if (mine_actors & set(s.get('actors') or []) and mine_kinds & set(s.get('kinds') or [])
                        and mine_where & self._event_t1_where(s)):
                    score = _event_identity_score(ident, s)
                    if hit is None or score > hit:
                        hit = score
            if hit is None:
                continue
            why = self._event_t1_new_fact(ident, row, headline_norm)
            if why:
                self._event_log_once('t1_live_new', (headline_norm, rkey),
                                     f"T1 LIVE NEW FACT | {why} | vs live T1 key={rkey} | kept first_print own vote | "
                                     f"matched=\"{row.get('sample_headline', '')[:90]}\" | headline={short}")
                continue
            cand = (-hit, row.get('first_seen', ''), rkey, (0, hit))
            if best is None or cand < best:
                best = cand
        return best

    @staticmethod
    def _event_votes(c):
        """True when a classification record is one calculate_score() counts
        (clock not checked here)."""
        return bool(isinstance(c, dict) and c.get('relevant') and (c.get('confidence') or 0) >= 0.75
                    and c.get('direction') in ('bullish', 'bearish') and c.get('tier') in (1, 2, 3)
                    and c.get('gate_pass') is not False and not c.get('event_folded')
                    and not c.get('duplicate_of') and not c.get('drop_reason') and not c.get('reaction_only'))

    def _event_record_index(self, disk_records, live_records):
        """{headline_norm: [records]}; this pass's in-memory records replace
        the disk copy of the same article."""
        live, out = {}, {}
        for src, dest in ((live_records, live), (disk_records, out)):
            for h, c in src or []:
                if h and isinstance(c, dict):
                    dest.setdefault(_event_headline_norm(h), []).append(dict(c, headline=h))
        out.update(live)
        return out

    def _event_host_card(self, row, index):
        """The live card holding `row`'s vote: {headline, tier, direction,
        kind}, or None when nothing on the event is voting. The recorded voter
        first, then the event's articles in order; an article dropped as a
        duplicate counts through the card it was merged into."""
        norms = [i.get('headline_norm') for i in row.get('identities') or [] if isinstance(i, dict)]
        norms.sort(key=lambda n: n != row.get('voter'))
        for hn in norms:
            for c in index.get(hn, []):
                cands = index.get(_event_headline_norm(c['duplicate_of']), []) if c.get('duplicate_of') else [c]
                for v in cands:
                    if self._event_votes(v) and not self._clock_expired(
                            dict(v, classified_at=v.get('classified_at') or v.get('pinned_at') or '')):
                        return {'headline': v['headline'], 'tier': v['tier'], 'direction': v['direction'],
                                'kind': 'follow_up' if v.get('kind') == 'follow_up' else 'first_print'}
        return None

    def _event_superseded(self, voting_items):
        """Indexes of voting items whose event's vote was taken over by a
        stronger article that is ALSO voting right now. If the stronger one is
        gone (expired, blocked, dropped), the older card votes again."""
        norms = [_event_headline_norm(i.get('headline') or '') for i in voting_items]
        out = set()
        try:
            with self._event_memory_lock:
                mem, _ = self._load_event_memory()
            for row in mem.values():
                voter = row.get('voter')
                if not voter or voter not in norms:
                    continue
                members = {i.get('headline_norm') for i in row.get('identities') or [] if isinstance(i, dict)}
                out |= {n for n, hn in enumerate(norms) if hn in members and hn != voter}
        except Exception as e:
            pulse_logger.log(f"⚠️ Event vote check failed — every card keeps its vote: {e}", level="WARNING")
            return set()
        return out

    def _event_scored_disk_records(self):
        """(headline, record) pairs from the cache and pin files on disk."""
        records = []
        for path in ("/data/gemini_classifications.json",
                     getattr(self, 'pinned_store_file', "/data/pinned_stories.json")):
            try:
                if os.path.exists(path):
                    with open(path, 'r') as f:
                        raw = json.load(f)
                    if isinstance(raw, dict):
                        records.extend((h, c) for h, c in raw.items() if isinstance(c, dict))
                    elif isinstance(raw, list):
                        records.extend((c.get('headline', ''), c) for c in raw if isinstance(c, dict))
            except Exception as e:
                pulse_logger.log(f"⚠️ T1 fold guard: could not read {path}: {e}", level="WARNING")
        return records

    def _event_scored_today(self, mem, today, live_records=None, disk_records=None):
        """{event-memory key: best live tier} for rows whose own card holds a
        live vote on today's board: a stored identity's headline is a relevant, conf >= 0.75,
        directional, tiered (1-3), gate-passing, NOT folded / NOT
        duplicate-dropped cache entry or pin, still inside its clock (so it
        is in today's score). Read from disk (the cache/pin state as of the
        last write), UNION `live_records` — in-memory (headline, record)
        pairs of the current cycle (cache/pins being processed, articles
        already decided this pass), so a card that is live in memory but not
        yet on disk still counts as scored. `disk_records`: pre-read disk
        records (skips the read). Never raises."""
        voted = {}
        records = list(disk_records) if disk_records is not None else self._event_scored_disk_records()
        records.extend(live_records or [])
        for h, c in records:
            if (not h or not isinstance(c, dict) or not c.get('relevant') or (c.get('confidence') or 0) < 0.75
                    or c.get('direction') not in ('bullish', 'bearish') or c.get('tier') not in (1, 2, 3)
                    or c.get('gate_pass') is False or c.get('event_folded') or c.get('duplicate_of')
                    or c.get('drop_reason')):
                continue
            if self._clock_expired(dict(c, classified_at=c.get('classified_at') or c.get('pinned_at') or '')):
                continue
            hn = _event_headline_norm(h)
            voted[hn] = min(voted.get(hn, 9), c['tier'])
        out = {}
        for k, row in mem.items():
            tiers = [voted[i.get('headline_norm')] for i in row.get('identities') or [] if i.get('headline_norm') in voted]
            if tiers:
                out[k] = min(tiers)
        return out

    def _event_strike_clock_reason(self, ident, mem, new_facts, today):
        """Why a Haiku follow_up kinetic item is really a new strike, or None
        when a strike of the same wave is already on the board (a stored
        kinetic identity within ±1 day sharing a named place, with no new fact
        against it) or the item's own action day is older than ±1 day."""
        try:
            my_day = datetime.strptime(ident['event_date'], '%Y-%m-%d').date()
        except Exception:
            return None
        if abs((today - my_day).days) > EVENT_SAME_ACTION_DAY_WINDOW:
            return None
        new_fact_keys = {k for k, _ in new_facts}
        my_places = {t[1:] for t in ident.get('objects') or [] if t[:1] == '!'} | set(ident.get('sites') or [])
        for rkey, row in mem.items():
            if rkey in new_fact_keys:
                continue
            for stored in row.get('identities') or []:
                s = _event_identity_of(stored)
                if 'attack' not in (s.get('kinds') or []):
                    continue
                d = s.get('event_date')
                if not d:
                    fs = _event_parse_iso(row.get('first_seen'))
                    d = fs.astimezone(_EVENT_TZ).date().isoformat() if fs else None
                if not d or abs((my_day - datetime.strptime(d, '%Y-%m-%d').date()).days) > EVENT_SAME_ACTION_DAY_WINDOW:
                    continue
                s_places = ({t[1:] for t in s.get('objects') or [] if t[:1] == '!'} | set(s.get('sites') or [])
                            | _event_plain(s.get('tokens') or []) if s.get('legacy') else
                            {t[1:] for t in s.get('objects') or [] if t[:1] == '!'} | set(s.get('sites') or []))
                if my_places & s_places and set(ident.get('actors') or []) & set(s.get('actors') or []):
                    return None
        if new_facts:
            return f"new fact vs {new_facts[0][0]}: {new_facts[0][1]}"
        return f"no same-wave strike on the board (event_date={ident['event_date']})"

    def _geo_drop_code(self, headline, rec, item=None):
        """Exactly one GEO_DROP_CODES code for a dropped geo/energy item."""
        rec = rec if isinstance(rec, dict) else {}
        have_item = isinstance(item, dict)  # provider text known only when the caller passes the item
        item = item if have_item else {}
        if rec.get('drop_reason') in GEO_DROP_CODES:
            return rec['drop_reason']
        if rec.get('duplicate_of'):
            return 'duplicate'
        # Provider text only (feed description / fetched body), never Haiku's summary.
        body = ' '.join(str(x or '') for x in (item.get('description'), item.get('_full_text'),
                                                 rec.get('article_text')))
        if have_item and not body.strip():
            return 'provider-empty'
        if (self._is_ec_survey_recap({'headline': headline, 'description': item.get('description') or '',
                                      'summary': rec.get('summary') or ''})
                or _GEO_EXCLUDED_TYPE_RE.search((headline or '').lower())):
            return 'excluded-type'
        return 'below-threshold'

    def _geo_log_drop(self, headline, code, detail=''):
        pulse_logger.log(f"GEO DROP | reason={code} | {detail} | headline={(headline or '')[:90]}")

    def _geo_stock_move_excludes(self, source_items, classifications, label):
        """After the hard keep, before event rules: a Haiku-kept single-name or
        single-sector stock move with no tech/AI deal or capex exemption and no
        war/tariff/sanctions/supply fact is dropped as excluded-type (never
        pinned, never scored). A hard-keep item is never touched. Mutates the
        classification in place."""
        for r in classifications or []:
            if not isinstance(r, dict) or 'id' not in r:
                continue
            idx = r['id'] - 1
            if not (0 <= idx < len(source_items)) or r.get('hard_keep'):
                continue
            if not r.get('relevant') or (r.get('confidence') or 0) < 0.75:
                continue
            art = source_items[idx]
            headline = art.get('headline', '')
            hl = headline.lower()
            m = _GEO_STOCK_MOVE_RE.search(hl)
            if not m:
                m = _GEO_SELLOFF_RE.search(hl)
                if m and _GEO_NON_EQUITY_RE.search(hl[:m.start()]):
                    m = None
            for k in ([] if m else self.company_keywords):
                m = re.search(r"\b" + re.escape(k) + r"\b[^.;!?]{0,40}?\b(?:" + _GEO_NAME_MOVE + r")\b", hl)
                if m:
                    break
            if not m and _GEO_CORP_CAUSE_RE.search(hl):
                m = _GEO_INDEX_MOVE_RE.search(hl)
            if not m or (_GEO_MARKET_LEVEL_RE.search(hl) and not _GEO_CORP_CAUSE_RE.search(hl)):
                continue
            text = ' '.join(str(t or '') for t in (headline, art.get('description'), r.get('summary'))).lower()
            if _GEO_STOCK_FACT_RE.search(text) or _geo_hard_keep(headline, art.get('description'), r.get('summary')):
                continue
            if any(self._keyword_matches(text, k) for k in self.company_keywords):
                exempt = False
                for s in _geo_sentences(text):
                    if _GEO_CAPEX_BEAT_MISS_RE.search(s):
                        exempt = True
                    elif any(self._keyword_matches(s, k) for k in _GEO_TECH_DEAL_TERMS) and any(
                            (_event_amount_millions(_event_amount(a.group(0))) or 0) >= 2000
                            for a in _EVENT_AMOUNT_RE.finditer(s)):
                        exempt = True
                if exempt:
                    continue
            prev = f"haiku relevant={r.get('relevant')} conf={r.get('confidence')} Tier {r.get('tier')} {r.get('direction')}"
            r['relevant'] = False
            r['drop_reason'] = 'excluded-type'
            self._geo_log_drop(headline, 'excluded-type',
                               f"single-name/sector stock move \"{m.group(0)}\", no war/tariff/sanctions/supply fact, "
                               f"no tech deal/capex; overrides {prev}{label}")

    # Escalation-path words for the reject recheck (headline + feed description).
    _T1_RECHECK_PATH_RE = re.compile(
        r"\b(?:strikes?|struck|attack\w*|retaliat\w*|reprisal\w*|respon(?:d|ds|se) to|counter-?strikes?|"
        r"escalat\w*|missiles?|drones?|bomb\w*|military action|join(?:ing)? (?:the )?fight)\b")

    def _geo_live_t1_direction(self, row):
        """Direction ('bullish'/'bearish') of the live Tier 1 card that holds
        the vote for event-memory `row` (cache/pins on disk), or None."""
        norms = {i.get('headline_norm') for i in row.get('identities') or []}
        for path in ("/data/gemini_classifications.json",
                     getattr(self, 'pinned_store_file', "/data/pinned_stories.json")):
            try:
                if not os.path.exists(path):
                    continue
                with open(path, 'r') as f:
                    raw = json.load(f)
                recs = (raw.items() if isinstance(raw, dict)
                        else ((c.get('headline', ''), c) for c in raw if isinstance(c, dict)) if isinstance(raw, list) else ())
                for h, c in recs:
                    if (isinstance(c, dict) and c.get('tier') == 1 and c.get('relevant')
                            and not c.get('event_folded') and c.get('direction') in ('bullish', 'bearish')
                            and _event_headline_norm(h) in norms):
                        return c['direction']
            except Exception:
                continue
        return None

    # Reject-recheck confidence gate. On a Haiku reject (relevant=false) the
    # confidence is Haiku's confidence that the item is NOT relevant. Every
    # override in the logs since Oct 13 was a relevant=false reject at
    # 0.88-0.95 and every one was a false positive or explainer (ransomware
    # 0.88, Houthi explainer 0.92, ambassador explainer 0.92, MOAB explainer
    # 0.95, helium 0.95). Only a borderline reject is eligible; >= 0.90 is
    # never overridden (the hard ceiling holds at any threshold <= 0.90).
    _T1_RECHECK_MAX_REJECT_CONF = 0.80
    _T1_RECHECK_NEVER_CONF = 0.90

    @staticmethod
    def _t1_recheck_now():
        """Current UTC time (patchable in tests)."""
        return datetime.now(timezone.utc)

    @staticmethod
    def _t1_recheck_expiry(row):
        """Hard expiry of a live Tier 1 event row: clock_start (or
        first_seen) + clock_hours (default MAX_ARTICLE_AGE_HOURS). None if
        the row has no parseable clock (caller fails closed)."""
        start = _event_parse_iso((row or {}).get('clock_start') or (row or {}).get('first_seen'))
        if start is None:
            return None
        return start + timedelta(hours=(row or {}).get('clock_hours') or MAX_ARTICLE_AGE_HOURS)

    def _t1_recheck_expired(self, row):
        exp = self._t1_recheck_expiry(row)
        return exp is None or self._t1_recheck_now() >= exp

    def _t1_recheck_conf_eligible(self, r):
        """Borderline only. relevant=false: reject confidence must be <
        _T1_RECHECK_MAX_REJECT_CONF (and never >= _T1_RECHECK_NEVER_CONF).
        relevant=true but conf < 0.75 (a low-confidence keep, not a reject)
        stays eligible as before."""
        conf = r.get('confidence') or 0
        if not r.get('relevant'):
            return conf < min(self._T1_RECHECK_MAX_REJECT_CONF, self._T1_RECHECK_NEVER_CONF)
        return conf < 0.75

    def _t1_recheck_strict_match(self, ident, row):
        """Same-event gate: some stored identity of the live row shares a
        named actor (not the generic 'us'), a core action class (identity
        kinds, not the loose path regex) AND a real place/target
        (_event_places, not headline word stems — 'launc' matched the
        ransomware story), and the item names no headline actor the row
        lacks. Returns (actors, kinds, places) or None."""
        mine_actors = set(ident.get('actors') or []) - {'us'}
        mine_hl = set(ident.get('hl_actors') or []) - {'us'}
        mine_kinds, mine_places = set(ident.get('kinds') or []), self._event_places(ident)
        if not (mine_actors and mine_kinds and mine_places):
            return None
        stored = [_event_identity_of(x) for x in (row or {}).get('identities') or []]
        row_actors = set()
        for s in stored:
            row_actors |= set(s.get('actors') or [])
        if mine_hl - row_actors:
            return None
        for s in stored:
            if s.get('legacy'):
                continue  # rebuilt from a bare headline: too thin to prove same event
            sa = mine_actors & set(s.get('actors') or [])
            sk = mine_kinds & set(s.get('kinds') or [])
            sp = mine_places & self._event_places(s)
            if sa and sk and sp:
                return sorted(sa), sorted(sk), sorted(sp)
        return None

    def _geo_t1_reject_recheck(self, source_items, classifications, label):
        """Before the hard keep and event rules: a BORDERLINE Haiku reject
        (relevant false with reject conf < _T1_RECHECK_MAX_REJECT_CONF, or
        relevant true with confidence < 0.75) that is clearly the SAME EVENT
        as a LIVE, UNEXPIRED Tier 1 card (same actor AND action class AND
        place, _t1_recheck_strict_match) is re-routed as a Tier 1 first_print
        of that card's event, so _apply_event_rules() /
        _geo_t1_reject_recheck_settle() fold it with no vote unless it carries
        a new escalation class. A row past clock_start + clock_hours is
        refused with no grace. An ambiguous match (more than one live event)
        fails closed. Haiku's summary is not read. Mutates in place; never raises."""
        try:
            rejects = []
            for r in classifications or []:
                if not isinstance(r, dict) or 'id' not in r or r.get('drop_reason'):
                    continue
                idx = r['id'] - 1
                if 0 <= idx < len(source_items) and (not r.get('relevant') or (r.get('confidence') or 0) < 0.75):
                    rejects.append((r, source_items[idx]))
            if not rejects:
                return
            with self._event_memory_lock:
                mem, _ = self._load_event_memory()
            today = datetime.now(timezone.utc).astimezone(_EVENT_TZ).date()
            live = {k for k, t in self._event_scored_today(mem, today).items() if t == 1}
            if not live:
                return
            for r, art in rejects:
                headline = art.get('headline', '')
                desc = art.get('description') or ''
                if self._is_ec_survey_recap({'headline': headline, 'description': desc, 'summary': ''}):
                    continue
                if not self._t1_recheck_conf_eligible(r):
                    pulse_logger.log(
                        f"GEO T1 REJECT RECHECK | skip not borderline (relevant={r.get('relevant')} "
                        f"conf={r.get('confidence')}){label} | headline={headline[:90]}")
                    continue
                ident = _event_identity(self._event_ctx(headline, '', desc, '', '', art.get('link'), art), today)
                hits = []
                for rkey in sorted(live):
                    row = mem.get(rkey) or {}
                    m = self._t1_recheck_strict_match(ident, row)
                    if m is None:
                        continue
                    if self._t1_recheck_expired(row):
                        pulse_logger.log(
                            f"GEO T1 REJECT RECHECK | skip expired live T1 key={rkey} | "
                            f"expiry={self._t1_recheck_expiry(row)}{label} | headline={headline[:90]}")
                        continue
                    hits.append((rkey, m))
                if not hits:
                    continue
                if len(hits) > 1:
                    pulse_logger.log(
                        f"GEO T1 REJECT RECHECK | skip ambiguous ({len(hits)} live T1 events: "
                        f"{','.join(k for k, _ in hits)}){label} | headline={headline[:90]}")
                    continue
                rkey, (sa, sk, sp) = hits[0]
                direction = self._geo_live_t1_direction(mem[rkey])
                if direction is None:
                    continue
                prev = f"relevant={r.get('relevant')} conf={r.get('confidence')}"
                r['t1_recheck_prev'] = {k: r.get(k) for k in ('relevant', 'confidence', 'tier', 'direction')}
                r['relevant'] = True
                r['confidence'] = max(r.get('confidence') or 0, 0.75)
                # Reject-recheck KIND line disabled — the campaign record owns
                # kind now (see _geo_campaign_apply).
                r['tier'], r['direction'] = 1, direction
                r['t1_reject_recheck'] = rkey
                pulse_logger.log(
                    f"GEO T1 REJECT RECHECK | overrides=haiku_reject ({prev}){label} | vs live T1 key={rkey} | "
                    f"shared actor={','.join(sa)} action={','.join(sk)} where={','.join(sp)} strict | "
                    f"routed as Tier 1 first_print {direction} to t1_live fold/new-fact | "
                    f"matched=\"{(mem[rkey].get('sample_headline') or '')[:90]}\" | headline={headline[:90]}")
        except Exception as e:
            pulse_logger.log(f"⚠️ T1 reject recheck failed — rejects left as Haiku returned them: {e}", level="WARNING")

    def _geo_t1_reject_recheck_settle(self, source_items, classifications, label):
        """After _apply_event_rules(): a rechecked reject that the event rules
        did not fold is folded onto the matched live card (no vote, card's
        clock) unless it names a new escalation class (_T1_ESCALATION_CLASSES)
        the card never named. A new headline actor alone does NOT keep a vote
        on this path (normal t1_live behaviour is unchanged).
        Mutates in place; never raises."""
        try:
            todo = [r for r in classifications or [] if isinstance(r, dict) and r.get('t1_reject_recheck')]
            if not todo:
                return
            with self._event_memory_lock:
                mem, _ = self._load_event_memory()
            today = datetime.now(timezone.utc).astimezone(_EVENT_TZ).date()
            for r in todo:
                idx = r['id'] - 1
                art = source_items[idx] if 0 <= idx < len(source_items) else {}
                headline = art.get('headline', '')
                rkey = r['t1_reject_recheck']
                if r.get('event_folded'):
                    pulse_logger.log(f"GEO T1 REJECT RECHECK | folded into live Tier 1 event {r.get('event_key')} | "
                                     f"no vote{label} | headline={headline[:90]}")
                    continue
                row = mem.get(rkey)
                if row is None or self._t1_recheck_expired(row):
                    prev = r.pop('t1_recheck_prev', None) or {}
                    for k, v in prev.items():
                        r[k] = v
                    r.pop('t1_reject_recheck', None)
                    pulse_logger.log(f"GEO T1 REJECT RECHECK | skip expired live T1 key={rkey} | "
                                     f"Haiku reject restored{label} | headline={headline[:90]}")
                    continue
                ident = _event_identity(self._event_ctx(headline, '', art.get('description'), '', '',
                                                        art.get('link'), art), today)
                why = self._event_t1_new_fact(ident, row, _event_headline_norm(headline)) if row else None
                # On this path only a new escalation class earns a vote; a new
                # headline actor alone folds (Pierre, 10/13).
                actor_only = bool(why and why.startswith('new actor'))
                if actor_only:
                    esc = self._event_t1_new_fact(dict(ident, hl_actors=[]), row, _event_headline_norm(headline))
                    why, actor_note = esc, f" | ignored {why} (reject path: escalation class only)"
                else:
                    actor_note = ''
                if why or row is None:
                    pulse_logger.log(f"GEO T1 REJECT RECHECK | kept own vote ({why or 'event row gone'}){actor_note} | "
                                     f"Tier {r.get('tier')} {r.get('kind')} {r.get('direction')}{label} | headline={headline[:90]}")
                    continue
                r['event_folded'] = True
                r['event_key'] = rkey
                r['clock_anchor'] = row.get('clock_start') or row.get('first_seen')
                r['clock_hours'] = row.get('clock_hours') or (
                    24 if row.get('haiku_kind_on_first_seen') == 'follow_up' else MAX_ARTICLE_AGE_HOURS)
                r['t1_live_fold'] = True
                r['pre_rule_kind'] = r.get('pre_rule_kind') or r.get('kind')
                r['pre_rule_tier'] = r.get('pre_rule_tier') or r.get('tier')
                r['kind'] = 'follow_up'
                r['event_rule'] = '+'.join(x for x in (r.get('event_rule'), 't1_reject_recheck') if x)
                pulse_logger.log(f"GEO T1 REJECT RECHECK | folded into live Tier 1 event {rkey} | no new escalation class, no vote"
                                 f"{actor_note}{label} | clock=original {r['clock_anchor']} +{r['clock_hours']}h | headline={headline[:90]}")
        except Exception as e:
            pulse_logger.log(f"⚠️ T1 reject recheck settle failed: {e}", level="WARNING")

    def _geo_hard_keep_rejects(self, source_items, classifications, label):
        """Before event rules run: a Haiku reject (relevant false or
        confidence < 0.75) that meets a hard-keep rule is kept, with the
        keep's tier/direction. Mutates the classification in place."""
        for r in classifications or []:
            if not isinstance(r, dict) or 'id' not in r:
                continue
            idx = r['id'] - 1
            if not (0 <= idx < len(source_items)):
                continue
            art = source_items[idx]
            hk = _geo_hard_keep(art.get('headline', ''), art.get('description'), r.get('summary'))
            if not hk:
                continue
            if r.get('relevant') and (r.get('confidence') or 0) >= 0.75:
                r['hard_keep'] = hk['reason']  # tag only: Haiku's own tier/direction stand
                continue
            prev = f"relevant={r.get('relevant')} conf={r.get('confidence')}"
            r['relevant'] = True
            # Fixed 0.75: the minimum that passes every >= 0.75 gate (cache, scoring,
            # stock-move check), never inflated by a confident reject's confidence.
            r['confidence'] = 0.75
            r['tier'], r['direction'] = hk['tier'], hk['direction']
            if r.get('kind') not in ('first_print', 'follow_up'):
                r['kind'] = 'first_print'
            r['hard_keep'] = hk['reason']
            r['hard_keep_override'] = True   # origin marker: rescued from a Haiku reject
            if _geo_hk_price_only(hk['reason']):
                # Visibility only. The campaign step turns this into a
                # follow_up (24h, no pin) and calculate_score skips it.
                r['reaction_only'] = True
            pulse_logger.log(f"GEO KEEP | hard_keep={hk['reason']} | overrides=haiku_reject ({prev}){label} | "
                             f"Tier {hk['tier']} | {hk['direction']} | "
                             f"vote={'none (reaction_only)' if r.get('reaction_only') else 'yes'} | "
                             f"headline={art.get('headline', '')[:90]}")

    def _geo_campaign_apply_fresh(self, source_items, classifications, source=''):
        """Run _geo_campaign_apply as the single kind decision for each
        scoring-eligible classification (talk check folded in, not a separate
        pass). Loads the campaign records, applies the decision, saves."""
        records = _geo_load_campaigns()
        try:
            for r in classifications or []:
                if not isinstance(r, dict) or 'id' not in r:
                    continue
                if not r.get('relevant') or (r.get('confidence') or 0) < 0.75:
                    continue
                idx = r['id'] - 1
                if not (0 <= idx < len(source_items)):
                    continue
                art = source_items[idx]
                kind, logline = _geo_campaign_apply(
                    records, art.get('headline', ''), art.get('description', ''),
                    r.get('kind'), r.get('tier'), source, reaction_only=bool(r.get('reaction_only')))
                r['kind'] = kind
                # Stamp the new-data decision at ingestion: a seed first_print
                # or a campaign NEW FACT advanced the record. Display keys on
                # this stamp, never on list order or the folded flag alone.
                if logline and (logline.startswith('GEO CAMPAIGN SEED')
                                or logline.startswith('GEO CAMPAIGN NEW FACT')):
                    r['geo_advanced'] = True
                if logline and logline.startswith('GEO CAMPAIGN TALK FORCE FOLLOW_UP'):
                    # Transient marker (not in the cache whitelist): tells
                    # _event_decide()'s STRIKE CLOCK not to undo the talk force.
                    r['talk_forced'] = True
                if logline:
                    pulse_logger.log(logline)
        finally:
            _geo_save_campaigns(records)

    def _apply_event_rules(self, entries, log_loaded=False):
        """Rule B (14-day after-action cap) then Rule A (7-day event memory)
        for each entry {'ctx': ..., 'target': classification dict,
        'store': tag}. Mutates target['kind'] (and target['tier'] only when
        the age cap fires) in place, so the forced values are what get
        persisted/pinned/scored downstream. Any failure is logged and the
        classification keeps Haiku's original kind/tier. Returns the set of
        store tags whose target dicts changed."""
        changed_stores = set()
        try:
            decisions = []
            with self._event_memory_lock:
                mem, dropped = self._load_event_memory()
                if log_loaded:
                    pulse_logger.log(f"EVENT MEMORY loaded | keys={len(mem)} | dropped_expired={dropped}")
                dirty = dropped > 0
                now = datetime.now(timezone.utc)
                today = now.astimezone(_EVENT_TZ).date()
                disk_memo = []
                # Live in-memory scored state for THIS pass: every entry's own
                # record, as decided so far (a fold decided this pass is not a
                # vote). Unioned with the disk snapshot so a card that is live
                # in memory but not yet written can't be treated as unscored.
                live = [((e.get('ctx') or {}).get('headline', ''),
                         dict(e.get('target') or {}, classified_at=(e.get('target') or {}).get('classified_at')
                              or (e.get('target') or {}).get('pinned_at') or now.isoformat()))
                        for e in entries]

                def scored():
                    # Read the cache/pins from disk only when a Tier 1
                    # first_print fold candidate actually needs it.
                    if not disk_memo:
                        disk_memo.append(self._event_scored_disk_records())
                    return self._event_scored_today(mem, today, live_records=live, disk_records=disk_memo[0])

                def records():
                    if not disk_memo:
                        disk_memo.append(self._event_scored_disk_records())
                    return self._event_record_index(disk_memo[0], live)
                for n, entry in enumerate(entries):
                    try:
                        decision, touched = self._event_decide(entry, mem, now, today, scored, records)
                        dirty = dirty or touched
                        if decision:
                            decisions.append((entry, decision))
                            live[n] = (live[n][0], dict(live[n][1], kind=decision['kind'], tier=decision['tier'],
                                                        event_folded=bool(decision.get('fold'))
                                                        or live[n][1].get('event_folded')))
                    except Exception as e:
                        pulse_logger.log(
                            f"⚠️ Event rules failed for '{(entry.get('ctx') or {}).get('headline', '')[:60]}' — "
                            f"keeping Haiku kind/tier: {e}", level="WARNING")
                if dirty:
                    try:
                        atomic_write_json(GEO_EVENT_MEMORY_FILE, mem)
                    except Exception as e:
                        pulse_logger.log(f"⚠️ EVENT MEMORY save failed: {e}", level="WARNING")
            emitted = set()
            for entry, d in decisions:
                target = entry['target']
                target['kind'] = d['kind']
                target['tier'] = d['tier']
                target['event_rule'] = '+'.join(d['rules'])
                target['pre_rule_kind'] = d['haiku_kind']
                target['pre_rule_tier'] = d['haiku_tier']
                if d.get('fold'):
                    # Folded into an existing event: inherits the original
                    # card's clock, never pinned, never a separate vote.
                    target['event_folded'] = True
                    target['event_key'] = d['fold']['event_key']
                    target['clock_anchor'] = d['fold']['clock_anchor']
                    target['clock_hours'] = d['fold']['clock_hours']
                    if d['fold'].get('t1_live'):
                        # Read by the outcome-divergence keep (never overrides
                        # a live Tier 1 match). Not persisted.
                        target['t1_live_fold'] = True
                if d.get('takeover'):
                    # Holds the event's vote now: own card, event's clock.
                    target.update(d['takeover'])
                changed_stores.add(entry.get('store', ''))
                for line in d['logs']:
                    # A pin and its own cache entry are the same article; if
                    # both change in one pass, log the identical line once.
                    if line not in emitted:
                        emitted.add(line)
                        pulse_logger.log(line)
        except Exception as e:
            pulse_logger.log(f"⚠️ Event memory rules failed — keeping Haiku kind/tier: {e}", level="WARNING")
            return set()
        return changed_stores

    def _event_rule_entries_for_fresh(self, source_items, classifications):
        """Entries for freshly returned Haiku results (background_classify(),
        _reclassify_cached_pending()). Only scoring-eligible items
        (relevant, confidence >= 0.75) — the same bar known_relevant and
        update_pinned_store() use."""
        entries = []
        for r in classifications or []:
            if not isinstance(r, dict) or 'id' not in r:
                continue
            idx = r['id'] - 1
            if not (0 <= idx < len(source_items)):
                continue
            if not r.get('relevant') or (r.get('confidence') or 0) < 0.75:
                continue
            art = source_items[idx]
            entries.append({
                'ctx': self._event_ctx(art.get('headline', ''), r.get('summary'), art.get('description'),
                                       r.get('reason'), r.get('reasoning'), art.get('link'), art),
                'target': r,
                'store': 'fresh',
            })
        return entries

    def _apply_event_rules_to_known(self, items, gemini_cache, gemini_cache_file, pinned_stories):
        """Every fetch_news() cycle: load event memory (logs EVENT MEMORY
        loaded) and run the rules over already-classified entries for the
        current feed (cache hits) and active pins, oldest first — so the
        first cycle after deploy seeds memory from what's already live and
        caps a cached old after-action recap before it's scored. A re-seen
        article matches its own identity and is left alone. Changed cache
        entries / pins are persisted so the forced kind drives their clock."""
        try:
            entries = []
            for i in items:
                c = gemini_cache.get(i.get('headline', ''))
                if not isinstance(c, dict) or not c.get('relevant') or (c.get('confidence') or 0) < 0.75:
                    continue
                if self._clock_expired(c):
                    continue
                entries.append((c.get('classified_at', ''), {
                    'ctx': self._event_ctx(i.get('headline', ''), c.get('summary'), i.get('description'),
                                           c.get('reason'), c.get('tier_reasoning'), i.get('link'), i),
                    'target': c,
                    'store': 'cache',
                }))
            covered = {i.get('headline', '') for i in items}
            for p in pinned_stories or []:
                ph = p.get('headline', '')
                c = gemini_cache.get(ph)
                if ph in covered or not isinstance(c, dict) or not c.get('relevant') or (c.get('confidence') or 0) < 0.75:
                    continue
                covered.add(ph)
                entries.append((c.get('classified_at', ''), {
                    'ctx': self._event_ctx(ph, c.get('summary'), p.get('description') or c.get('summary'),
                                           c.get('reason'), c.get('tier_reasoning'), p.get('link'), p),
                    'target': c,
                    'store': 'cache',
                }))
            for p in pinned_stories or []:
                entries.append((p.get('classified_at') or p.get('pinned_at', ''), {
                    'ctx': self._event_ctx(p.get('headline', ''), p.get('summary'), p.get('summary'),
                                           p.get('reason'), p.get('tier_reasoning'), p.get('link'), p),
                    'target': p,
                    'store': 'pin',
                }))
            entries.sort(key=lambda e: e[0] or '')
            changed = self._apply_event_rules([e for _, e in entries], log_loaded=True)
            # Self-fold invariant over the same cache entries and pins
            # (heals records already on disk; persisted below).
            try:
                with self._event_memory_lock:
                    mem, _ = self._load_event_memory()
                # Pins first: a pin written before event_key was carried
                # borrows the key from its own cache entry (same headline).
                pin_recs = []
                for p in pinned_stories or []:
                    c = gemini_cache.get(p.get('headline', ''))
                    if p.get('event_folded') and not p.get('event_key') and isinstance(c, dict) and c.get('event_key'):
                        p['event_key'] = c['event_key']
                    pin_recs.append((p.get('headline', ''), p))
                if self._clear_self_folds(pin_recs, mem):
                    changed.add('pin')
                cache_recs = [(h, gemini_cache.get(h)) for h in covered]
                pin_by_headline = {h: p for h, p in pin_recs if h}
                if self._clear_self_folds(cache_recs, mem, restore_from=pin_by_headline):
                    changed.add('cache')
            except Exception as e:
                pulse_logger.log(f"⚠️ Self-fold check failed: {e}", level="WARNING")
            if 'cache' in changed:
                atomic_write_json(gemini_cache_file, gemini_cache)
            if 'pin' in changed:
                self.save_pinned_stories(pinned_stories)
        except Exception as e:
            pulse_logger.log(f"⚠️ Event memory pass on cached/pinned items failed — keeping stored kind/tier: {e}",
                             level="WARNING")

    def fetch_news(self):
        # Logging-only per-cycle fetch stats (read by fetch() to explain an
        # empty result). Never read by any filter, score, or return value.
        self._geo_fetch_stats = None
        # EC-survey recaps (Conference Board / UMich / JOLTS / claims / ADP /
        # ISM) are EC-owned — neutralize any cached classification for one
        # once per cycle so it can never come back as a Tier 1 Geo card.
        try:
            ec_cache_file = "/data/gemini_classifications.json"
            if os.path.exists(ec_cache_file):
                with open(ec_cache_file, 'r') as f:
                    ec_cache = json.load(f)
                ec_changed = False
                for ec_key, ec_rec in ec_cache.items():
                    if not isinstance(ec_rec, dict):
                        continue
                    if self._is_ec_survey_recap(ec_key) or self._is_ec_survey_recap(ec_rec):
                        ec_reject_log = "🚫 Geo EC-survey reject (cache row) | reason=excluded-type"
                    elif self._is_aviation_incident(ec_key) or self._is_aviation_incident(ec_rec):
                        ec_reject_log = "🚫 Geo aviation-incident reject (cache row) | reason=below-threshold"
                    else:
                        continue
                    if (ec_rec.get('relevant') is False and ec_rec.get('tier') is None
                            and ec_rec.get('kind') is None and ec_rec.get('gate_pass') is False):
                        continue
                    ec_rec['relevant'] = False
                    ec_rec['tier'] = None
                    ec_rec['kind'] = None
                    ec_rec['gate_pass'] = False
                    ec_changed = True
                    pulse_logger.log(f"{ec_reject_log}: '{str(ec_key)[:60]}'")
                if ec_changed:
                    atomic_write_json(ec_cache_file, ec_cache)
        except Exception as e:
            pulse_logger.log(f"⚠️ EC-survey cache purge failed: {e}", level="WARNING")
        if not THENEWS_API_KEY:
            pulse_logger.log("⚠️ THENEWS_API_KEY not set — skipping geopolitical news fetch", level="WARNING")
            return []
        categories = ['business', 'politics', 'tech']
        search_queries = [
            '"federal reserve" | tariff | tariffs | war | iran | sanctions | recession | trump'
        ]

        def _news_get(url, label, retries=3, backoff=2, timeout=15):
            # Same loop as utils.retry.fetch_with_retry (3 attempts, 2s/4s
            # waits, retry on 429/5xx and RequestException) plus one log line
            # per failed attempt with elapsed seconds and attempt number.
            last_exc = None
            last_response = None
            for attempt in range(retries):
                t0 = time.monotonic()
                try:
                    response = requests.get(url, timeout=timeout)
                    last_response = response
                    if response.status_code == 429 or response.status_code >= 500:
                        pulse_logger.log(
                            f"⚠️ TheNewsAPI {label} attempt {attempt + 1}/{retries} got HTTP {response.status_code} after {time.monotonic() - t0:.1f}s",
                            level="WARNING")
                        if attempt < retries - 1:
                            time.sleep(backoff * (2 ** attempt))
                            continue
                    pulse_logger.log(
                        f"TheNewsAPI {label} attempt {attempt + 1}/{retries} returned HTTP {response.status_code} in {time.monotonic() - t0:.1f}s")
                    return response
                except requests.exceptions.RequestException as e:
                    last_exc = e
                    kind = "timed out" if isinstance(e, requests.exceptions.Timeout) else "failed"
                    err = str(e).replace(THENEWS_API_KEY, "***")
                    pulse_logger.log(
                        f"⚠️ TheNewsAPI {label} attempt {attempt + 1}/{retries} {kind} after {time.monotonic() - t0:.1f}s: {type(e).__name__}: {err}",
                        level="WARNING")
                    if attempt < retries - 1:
                        time.sleep(backoff * (2 ** attempt))
            if last_exc:
                raise last_exc
            if last_response is None:
                raise RuntimeError(f"fetch_with_retry exhausted {retries} attempts with no response for TheNewsAPI {label}")
            return last_response

        def _log_feed_result(label, response, data):
            # Logging only: article count and any quota / rate-limit headers.
            # Never logs the URL (it carries the API key); header values are
            # masked for the key just in case.
            try:
                n = len(data.get('data') or []) if isinstance(data, dict) else 0
                hdrs = []
                for hk, hv in (getattr(response, 'headers', None) or {}).items():
                    hkl = str(hk).lower()
                    if 'remaining' in hkl or 'limit' in hkl or 'quota' in hkl:
                        hv = str(hv)
                        if THENEWS_API_KEY:
                            hv = hv.replace(THENEWS_API_KEY, "***")
                        hdrs.append(f"{hk}={hv}")
                pulse_logger.log(
                    f"📥 TheNewsAPI {label} | articles={n} | quota headers: {', '.join(hdrs) if hdrs else 'none'}")
            except Exception as e:
                pulse_logger.log(f"⚠️ TheNewsAPI {label} result logging failed: {type(e).__name__}", level="WARNING")

        def fetch_category(category):
            url = (
                f"https://api.thenewsapi.com/v1/news/top"
                f"?api_token={THENEWS_API_KEY}"
                f"&language=en"
                f"&categories={category}"
                f"&limit=25"
                f"&published_after={(datetime.now(pytz.utc) - timedelta(hours=MAX_ARTICLE_AGE_HOURS)).strftime('%Y-%m-%dT%H:%M:%S')}"
                f"&domains=reuters.com,apnews.com,cnbc.com,bloomberg.com,wsj.com,ft.com,marketwatch.com,foxbusiness.com,politico.com,axios.com,thehill.com,cbsnews.com,nbcnews.com,abcnews.go.com,washingtonpost.com,nytimes.com"
            )
            response = _news_get(url, f"top/{category}")
            if not response.ok:
                pulse_logger.log(f"⚠️ TheNewsAPI top stories returned {response.status_code} — skipping", level="WARNING")
                return {}
            data = response.json()
            _log_feed_result(f"top/{category}", response, data)
            return data

        def fetch_query(query):
            url = (
                f"https://api.thenewsapi.com/v1/news/all"
                f"?api_token={THENEWS_API_KEY}"
                f"&language=en"
                f"&search={requests.utils.quote(query)}"
                f"&sort=published_at"
                f"&limit=25"
                f"&published_after={(datetime.now(pytz.utc) - timedelta(hours=MAX_ARTICLE_AGE_HOURS)).strftime('%Y-%m-%dT%H:%M:%S')}"
                f"&domains=reuters.com,apnews.com,cnbc.com,bloomberg.com,wsj.com,ft.com,marketwatch.com,foxbusiness.com,politico.com,axios.com,thehill.com,cbsnews.com,nbcnews.com,washingtonpost.com,nytimes.com"
            )
            response = _news_get(url, "query")
            if not response.ok:
                pulse_logger.log(f"⚠️ TheNewsAPI query '{query}' returned {response.status_code} — skipping", level="WARNING")
                return {}
            data = response.json()
            _log_feed_result("query", response, data)
            return data

        items = []
        seen_titles = set()
        seen_lock = threading.Lock()
        # Logging-only counters (no condition below reads them).
        parse_stats = {'raw': 0, 'no_title': 0, 'not_relevant': 0, 'too_old': 0, 'duplicate': 0}

        def safe_parse(data):
            local_items = []
            for article in data.get('data', []):
                parse_stats['raw'] += 1
                title = article.get('title', '')
                if not title:
                    parse_stats['no_title'] += 1
                    continue
                description = article.get('description', '') or ''
                full_check_text = f"{title} {description}"
                if not self.is_market_relevant(full_check_text):
                    parse_stats['not_relevant'] += 1
                    continue
                published = article.get('published_at', '')
                try:
                    dt = datetime.fromisoformat(published.replace('Z', '+00:00'))
                    if dt.tzinfo is None:
                        dt = dt.replace(tzinfo=timezone.utc)
                    est = dt.astimezone(pytz.timezone(TIMEZONE))
                    timestamp = _et_display(dt)
                    date = est.strftime('%Y-%m-%d')
                    if self.is_article_too_old(published):
                        parse_stats['too_old'] += 1
                        continue
                except Exception as e:
                    pulse_logger.log(f"⚠️ Failed to parse article date in parallel fetch: {e}", level="WARNING")
                    timestamp = published
                    date = datetime.now(self.timezone).strftime('%Y-%m-%d')
                local_items.append({
                    'headline': title,
                    'description': ' '.join(description[:800].split()),
                    'source': article.get('source', 'TheNewsAPI'),
                    'timestamp': timestamp,
                    'date': date,
                    'link': article.get('url', ''),
                    'sentiment_score': self.get_sentiment_score(f"{title} {description}"),
                    'market_relevant': True
                })
            return local_items

        # Run 4 API calls in parallel — 3 categories + 1 combined search query
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as executor:
            cat_futures = [executor.submit(fetch_category, cat) for cat in categories]
            qry_futures = [executor.submit(fetch_query, q) for q in search_queries]
            all_futures = cat_futures + qry_futures

            try:
                completed = concurrent.futures.as_completed(all_futures, timeout=55)
                for future in completed:
                    try:
                        data = future.result()
                        batch = safe_parse(data)
                        with seen_lock:
                            for item in batch:
                                if item['headline'] not in seen_titles:
                                    seen_titles.add(item['headline'])
                                    items.append(item)
                                else:
                                    parse_stats['duplicate'] += 1
                    except Exception as e:
                        pulse_logger.log(f"⚠️ Parallel fetch failed: {e}", level="WARNING")
            except concurrent.futures.TimeoutError:
                pending = sum(1 for f in all_futures if not f.done())
                pulse_logger.log(f"⚠️ Geo futures timeout — {pending} fetch(es) did not complete; using {len(items)} articles collected so far", level="WARNING")

        pulse_logger.log(
            f"🧮 Geo parse | raw={parse_stats['raw']} | kept={len(items)} | dropped: "
            f"no_title={parse_stats['no_title']} not_relevant={parse_stats['not_relevant']} "
            f"too_old_48h={parse_stats['too_old']} duplicate_title={parse_stats['duplicate']}")
        self._geo_fetch_stats = {'raw': parse_stats['raw'], 'parsed': len(items)}

        if not items:
            pulse_logger.log("⚠️ All parallel fetches returned empty", level="WARNING")
            return []

        # HIGHEST PRIORITY — Manual geo blocklist (absolute first filter)
        manual_blocked = self._load_manual_blocklist_titles()
        if manual_blocked:
            pre_count = len(items)
            kept = []
            for i in items:
                if i['headline'].lower() in manual_blocked:
                    pulse_logger.log(f"🚫 Manually blocked by user: {i['headline'][:80]}")
                else:
                    kept.append(i)
            items = kept
            dropped = pre_count - len(items)
            if dropped:
                pulse_logger.log(f"🚫 Geo manual blocklist — {dropped} article(s) removed (highest priority)")

        # Load Gemini classification cache
        gemini_cache_file = "/data/gemini_classifications.json"
        try:
            if os.path.exists(gemini_cache_file):
                with open(gemini_cache_file, 'r') as f:
                    gemini_cache = json.load(f)
            else:
                gemini_cache = {}
        except Exception as e:
            pulse_logger.log(f"⚠️ Failed to load Haiku classification cache: {e}", level="WARNING")
            gemini_cache = {}

        # Scrub classification cache of manually blocked titles
        if manual_blocked:
            scrubbed = [k for k in gemini_cache if k.lower() in manual_blocked]
            for k in scrubbed:
                del gemini_cache[k]
                pulse_logger.log(f"🚫 Manually blocked by user (cache scrub): {k[:80]}")
            if scrubbed:
                atomic_write_json(gemini_cache_file, gemini_cache)
                pulse_logger.log(f"🚫 Geo manual blocklist — scrubbed {len(scrubbed)} entry(ies) from classification cache")

        # Early blocklist filter — remove blocked articles before classification/scoring
        early_blocklist = self._load_blocklist_strings()
        if early_blocklist:
            pre_count = len(items)
            filtered = []
            for i in items:
                headline_lower = i['headline'].lower()
                matched = [b for b in early_blocklist if b in headline_lower]
                if matched:
                    pulse_logger.log(f"🚫 Blocked by blocklist: {i['headline'][:80]} | matched: {matched[0][:60]}")
                else:
                    filtered.append(i)
            items = filtered
            early_blocked = pre_count - len(items)
            if early_blocked:
                pulse_logger.log(f"🚫 Early blocklist — {early_blocked} article(s) removed before classification")

        # Pins are loaded here (rather than just before injection below) so
        # the event-memory pass can see them alongside cache hits.
        pinned_stories = self.load_pinned_stories()

        # Event memory + 14-day after-action cap over already-classified
        # entries (cache hits + pins), BEFORE known_relevant reads kind for
        # its age window and before anything is scored. Persists any change.
        self._apply_event_rules_to_known(items, gemini_cache, gemini_cache_file, pinned_stories)

        # Split into already classified vs new
        new_items = [i for i in items if i['headline'] not in gemini_cache]
        known_relevant = []
        # Logging-only counters (no condition below reads them).
        cache_stats = {'haiku_rejected': 0, 'low_conf': 0, 'clock_expired': 0,
                       'kw_not_relevant': 0, 'kw_blocklisted': 0, 'kw_too_old': 0}
        for i in items:
            cached = gemini_cache.get(i['headline'], {})
            if cached.get('relevant') and cached.get('confidence', 0) >= 0.75:
                if self._clock_expired(cached):
                    cache_stats['clock_expired'] += 1
                    continue
                if cached.get('direction'):
                    direction = cached['direction']
                    i['sentiment_score'] = 0.8 if direction == 'bullish' else -0.8 if direction == 'bearish' else 0.0
                if cached.get('summary'):
                    i['description'] = cached['summary']
                self._apply_classification_fields(i, cached)
                known_relevant.append(i)
            elif i['headline'] in gemini_cache:
                if not cached.get('relevant'):
                    cache_stats['haiku_rejected'] += 1
                else:
                    cache_stats['low_conf'] += 1

        # Articles not yet classified — use keyword filter as temporary pass
        # Apply blocklist and age filter before allowing keyword fallback articles
        kw_blocklist = self._load_blocklist_strings()
        keyword_passed = []
        for i in new_items:
            if not self.is_market_relevant(i['headline']):
                cache_stats['kw_not_relevant'] += 1
                continue
            headline_lower = i['headline'].lower()
            if kw_blocklist:
                matched = [b for b in kw_blocklist if b in headline_lower]
                if matched:
                    pulse_logger.log(f"🚫 Blocked by blocklist (keyword fallback): {i['headline'][:80]} | matched: {matched[0][:60]}")
                    cache_stats['kw_blocklisted'] += 1
                    continue
            # published_at is not populated on live item dicts at this point
            # in the pipeline (safe_parse() never sets it — real age
            # enforcement already happened once, correctly, at ingestion
            # using the raw timestamp before it's dropped from the dict).
            # Only a malformed (present-but-unparseable) value fails closed.
            kw_published_at = i.get('published_at', '')
            if kw_published_at and self.is_article_too_old(kw_published_at):
                pulse_logger.log(f"🕐 Age cutoff (keyword fallback): {i['headline'][:80]}")
                cache_stats['kw_too_old'] += 1
                continue
            # Explicit marker (not inferred from missing haiku_tier/gemini_direction,
            # which a genuinely Haiku-confirmed item can also lack in rare malformed-
            # response cases) — this is the sole signal calculate_score() and
            # identify_flags() use to treat an item as not-yet-confirmed.
            i['keyword_fallback_only'] = True
            keyword_passed.append(i)

        # Return immediately — known relevant + keyword-passed new articles.
        # No same-story dedup here: every classified article scores independently,
        # regardless of whether Haiku judges it related to another live article.
        immediately_available = known_relevant + keyword_passed
        pulse_logger.log(
            f"🧮 Geo cache check | after_blocklists={len(items)} | cached={len(items) - len(new_items)} "
            f"new={len(new_items)} | known_relevant={len(known_relevant)} | skipped: "
            f"haiku_rejected={cache_stats['haiku_rejected']} conf_below_0.75={cache_stats['low_conf']} "
            f"clock_expired={cache_stats['clock_expired']} | keyword_fallback: passed={len(keyword_passed)} "
            f"not_relevant={cache_stats['kw_not_relevant']} blocklisted={cache_stats['kw_blocklisted']} "
            f"too_old={cache_stats['kw_too_old']} | sent_to_haiku={len(new_items)}")
        if self._geo_fetch_stats is not None:
            self._geo_fetch_stats['after_blocklists'] = len(items)

        # Inject pinned stories not already covered by a live article.
        # Only an exact headline match skips injection — a same-story judgment
        # never retires a pin, so a distinct article keeps contributing to
        # score until it ages out via TTL in load_pinned_stories().
        current_headlines = {i['headline'] for i in immediately_available}
        injected = 0
        for pin in pinned_stories:
            pin_headline = pin.get('headline', '')
            # Exact headline already present — skip re-injecting, but keep the pin alive
            if pin_headline in current_headlines:
                continue
            # No live coverage — inject the pin
            injected_item = {
                'headline': pin_headline,
                'description': pin.get('summary', ''),
                'source': pin.get('source', ''),
                'timestamp': pin.get('timestamp', ''),
                'date': pin.get('date', ''),
                'link': pin.get('link', ''),
                'sentiment_score': 0.8 if pin.get('direction') == 'bullish' else -0.8 if pin.get('direction') == 'bearish' else 0.0,
                'market_relevant': True,
                'pinned': True
            }
            self._apply_classification_fields(injected_item, pin)
            immediately_available.append(injected_item)
            current_headlines.add(pin_headline)
            injected += 1

        # Display-only: mark every item whose headline is in the pin file
        # (live copies AND injected pins) so the board can show the pin icon
        # while the live article is still in the feed. Not read by scoring,
        # tiers, clocks, the add-back loop above, or the Haiku re-send gate;
        # the existing `pinned` flag is left untouched.
        pin_headlines = {p.get('headline', '') for p in pinned_stories if p.get('headline')}
        for i in immediately_available:
            if i.get('headline', '') in pin_headlines:
                i['pin_active'] = True

        # Hard age cutoff — drop stale articles before scoring. published_at
        # is not populated on live item dicts by this point in the pipeline
        # (safe_parse() never sets it — real age enforcement already
        # happened once, correctly, at ingestion using the raw timestamp
        # before it's dropped from the dict), and pinned items never carry
        # it either (they use pinned_at, checked separately inside
        # load_pinned_stories(), which already ran before these items were
        # injected above). A missing value therefore means "not applicable
        # here," not "unknown age" — only a malformed (present but
        # unparseable) value fails closed.
        before_age = len(immediately_available)
        age_kept = []
        for i in immediately_available:
            published_at = i.get('published_at', '')
            if published_at and self.is_article_too_old(published_at):
                pulse_logger.log(f"🕐 Age cutoff: {i['headline'][:80]}")
                continue
            age_kept.append(i)
        immediately_available = age_kept
        aged_out = before_age - len(immediately_available)
        if aged_out:
            pulse_logger.log(f"🕐 Age cutoff — {aged_out} article(s) dropped (>{MAX_ARTICLE_AGE_HOURS}h old)")

        # Final blocklist pass — catches anything injected after early filter (e.g. pins)
        late_blocklist = self._load_blocklist_strings()
        if late_blocklist:
            before = len(immediately_available)
            kept = []
            for i in immediately_available:
                headline_lower = i['headline'].lower()
                matched = [b for b in late_blocklist if b in headline_lower]
                if matched:
                    pulse_logger.log(f"🚫 Blocked by blocklist: {i['headline'][:80]} | matched: {matched[0][:60]}")
                else:
                    kept.append(i)
            immediately_available = kept
            blocked = before - len(immediately_available)
            if blocked:
                pulse_logger.log(f"🚫 Final blocklist — {blocked} article(s) filtered out")

        # Geo manual blocklist final pass — catches pinned stories injected after early filter
        manual_blocked_final = self._load_manual_blocklist_titles()
        if manual_blocked_final:
            before = len(immediately_available)
            kept = []
            for i in immediately_available:
                if i['headline'].lower() in manual_blocked_final:
                    pulse_logger.log(f"🚫 Manually blocked by user: {i['headline'][:80]}")
                else:
                    kept.append(i)
            immediately_available = kept
            manual_dropped = before - len(immediately_available)
            if manual_dropped:
                pulse_logger.log(f"🚫 Geo manual blocklist (final pass) — {manual_dropped} article(s) filtered out")

        pulse_logger.log(f"⚡ Returning {len(immediately_available)} articles instantly ({len(known_relevant)} Haiku-verified, {len(keyword_passed)} keyword-passed, {injected} pinned)")

        # Backfill tier for cache entries that predate contextual tiering — restricted
        # to headlines active in this run, processed one Haiku call per article.
        active_headlines = [i['headline'] for i in immediately_available]
        threading.Thread(target=self.backfill_missing_tiers, args=(active_headlines,), daemon=True).start()

        # Run Gemini on new items in background
        if new_items:
            def background_classify():
                try:
                    pulse_logger.log(f"🤖 Haiku background classifying {len(new_items)} new articles with full text...")
                    classifications = self._classify_relevance_batch_chunked(new_items)
                    duplicate_headlines = set()
                    if classifications:
                        # Event memory + 14-day cap: may overwrite r['kind'] (and
                        # cap r['tier']) in place BEFORE new_class is built, the
                        # cache is written, update_pinned_store() runs (which
                        # already skips kind == follow_up), and anything scores.
                        self._geo_t1_reject_recheck(new_items, classifications, '')
                        self._geo_hard_keep_rejects(new_items, classifications, '')
                        self._geo_stock_move_excludes(new_items, classifications, '')
                        self._geo_campaign_apply_fresh(new_items, classifications)
                        self._apply_event_rules(self._event_rule_entries_for_fresh(new_items, classifications))
                        self._geo_t1_reject_recheck_settle(new_items, classifications, '')
                        for r in classifications:
                            idx = r['id'] - 1
                            if idx < len(new_items):
                                headline = new_items[idx]['headline']
                                tier = r.get('tier')
                                if tier not in (1, 2, 3):
                                    if tier is not None:
                                        pulse_logger.log(f"⚠️ Haiku returned malformed tier '{tier}' for '{headline[:60]}' — falling back to keyword tiering", level="WARNING")
                                    tier = None
                                # Tier/reasoning consistency — Haiku's prose has
                                # named a different tier than its structured
                                # field (Oct 14 Houthis/Saudi pin: "Tier 1
                                # catalyst" prose with tier=2). The affirmative
                                # prose claim wins: it's the analyzed judgment;
                                # the structured field is the summary most
                                # likely mis-set. Written back to r so
                                # update_pinned_store() and the cache see it.
                                claimed = self._reasoning_tier_claim(r.get('reasoning', ''))
                                if claimed is not None and claimed != tier:
                                    pulse_logger.log(
                                        f"🧭 Tier/reasoning mismatch — reasoning claims Tier {claimed}, "
                                        f"structured tier={tier} | using {claimed} | '{headline[:60]}'",
                                        level="WARNING")
                                    tier = claimed
                                    r['tier'] = claimed
                                kind = r.get('kind')
                                kind_defaulted = kind not in ('first_print', 'follow_up')
                                if kind_defaulted:
                                    if kind is not None:
                                        pulse_logger.log(f"⚠️ Haiku returned malformed kind '{kind}' for '{headline[:60]}' — defaulting to first_print", level="WARNING")
                                    kind = 'first_print'
                                kind_hours = 24 if kind == 'follow_up' else MAX_ARTICLE_AGE_HOURS
                                kind_display = f"{kind} ({kind_hours}h{', defaulted' if kind_defaulted else ''})"
                                if r.get('event_folded'):
                                    kind_display = f"{kind} (folded — original clock {r.get('clock_anchor')} +{r.get('clock_hours')}h, no vote)"
                                text_source = new_items[idx].get('_text_source', 'unknown')
                                new_class = {
                                    'relevant': r.get('relevant', False),
                                    'confidence': r.get('confidence', 0),
                                    'category': r.get('category', ''),
                                    'direction': r.get('direction', None),
                                    'reason': r.get('reason', ''),
                                    'summary': r.get('summary', ''),
                                    'uncertainty_score': r.get('uncertainty_score', 0),
                                    'tier': tier,
                                    'kind': kind,
                                    # False only when Haiku explicitly failed this item under the
                                    # POLITICAL PRESSURE ON THE FED — GATE (visible/clocked, never
                                    # scored — see calculate_score()). Defaults true/absent-key-safe
                                    # for every other item, same as before this field existed.
                                    'gate_pass': r.get('gate_pass', True),
                                    'reaction_only': bool(r.get('reaction_only')),
                                    'tier_reasoning': r.get('reasoning', ''),
                                    'text_source': text_source,
                                    # Stored source text for later force_reclassify() —
                                    # see update_pinned_store()'s new_entry for the full
                                    # rationale (never re-fetched from story_url).
                                    'article_text': new_items[idx].get('_full_text', ''),
                                    'classified_at': datetime.now(timezone.utc).isoformat()
                                }
                                for f in ('event_rule', 'pre_rule_kind', 'pre_rule_tier',
                                          'event_folded', 'event_key', 'clock_anchor', 'clock_hours', 'hard_keep', 'hard_keep_override', 'drop_reason',
                                          't1_reject_recheck', 'geo_advanced'):
                                    if f in r:
                                        new_class[f] = r[f]

                                # Duplicate-event check — same underlying story, just re-titled.
                                # Compared against the 15 most recently classified active
                                # (relevant, within-TTL) entries, not the full cache.
                                duplicate_of = None
                                if new_class['relevant']:
                                    active_entries = [
                                        (h, c) for h, c in gemini_cache.items()
                                        if h != headline and c.get('relevant')
                                        and not self._clock_expired(c)
                                    ]
                                    active_entries.sort(key=lambda hc: hc[1].get('classified_at', ''), reverse=True)
                                    candidates = active_entries[:15]
                                    duplicate_of = self._find_same_story(
                                        headline, new_class.get('summary', ''), candidates)
                                    # Explicit outcome every time this runs — a silent miss here is
                                    # exactly what let the Sep 18 Warsh recap open a fresh pin
                                    # instead of folding into anything: there was no log line either
                                    # way, so "ran and found nothing" was indistinguishable from
                                    # "never ran at all."
                                    if duplicate_of is None:
                                        pulse_logger.log(
                                            f"🔍 is_same_story() — no match for '{headline[:60]}' "
                                            f"against {len(candidates)} candidate(s)"
                                        )
                                    else:
                                        # Hard keep overrides a duplicate drop: the item
                                        # stays its own card (never staged into the pin).
                                        hk = _geo_hard_keep(headline, new_items[idx].get('description'),
                                                            new_class.get('summary'))
                                        # A valid duplicate = same event already on the board,
                                        # SAME DAY, no new fact: the target is itself a hard-keep
                                        # card classified today (ET). Cross-day never qualifies.
                                        dup_rec = gemini_cache.get(duplicate_of) or {}
                                        dup_at = _event_parse_iso(dup_rec.get('classified_at'))
                                        same_day_keep = bool(
                                            dup_rec.get('hard_keep') and dup_at
                                            and dup_at.astimezone(_EVENT_TZ).date() == datetime.now(_EVENT_TZ).date())
                                        if hk and not same_day_keep:
                                            new_class['tier'] = r['tier'] = tier = hk['tier']
                                            new_class['direction'] = r['direction'] = hk['direction']
                                            new_class['hard_keep'] = r['hard_keep'] = hk['reason']
                                            pulse_logger.log(
                                                f"GEO KEEP | hard_keep={hk['reason']} | overrides=duplicate of "
                                                f"'{duplicate_of[:60]}' | Tier {hk['tier']} | {hk['direction']} | "
                                                f"headline={headline[:90]}")
                                            duplicate_of = None

                                if duplicate_of:
                                    existing = gemini_cache[duplicate_of]
                                    tier_changed = existing.get('tier') != new_class['tier']
                                    direction_changed = existing.get('direction') != new_class['direction']
                                    confidence_shifted = abs((existing.get('confidence') or 0) - (new_class.get('confidence') or 0)) >= 0.10
                                    if r.get('t1_live_fold') or not (tier_changed or direction_changed or confidence_shifted):
                                        duplicate_of = self._outcome_divergence_resolve(
                                            headline, duplicate_of, existing, new_class, r)

                                if duplicate_of:
                                    existing = gemini_cache[duplicate_of]
                                    tier_changed = existing.get('tier') != new_class['tier']
                                    direction_changed = existing.get('direction') != new_class['direction']
                                    confidence_shifted = abs((existing.get('confidence') or 0) - (new_class.get('confidence') or 0)) >= 0.10

                                    # Only reached when the three cheap label checks above all
                                    # agree — exactly the blind spot that let a stale "trade deal
                                    # near-final" anchor keep absorbing "50% retaliatory tariffs
                                    # imposed" headlines: both score bearish/tier-2 for unrelated
                                    # reasons, so label agreement alone can't tell real staleness
                                    # from coincidence. has_outcome_diverged() re-reads the actual
                                    # summary/reason text instead of the coarse labels; a
                                    # divergence is kept as its own card above, so only
                                    # UNCHANGED reads reach here with matching labels.
                                    materially_changed = tier_changed or direction_changed or confidence_shifted
                                    if materially_changed and existing.get('hard_keep'):
                                        pulse_logger.log(
                                            f"GEO KEEP | hard_keep={existing['hard_keep']} | protected from merge by "
                                            f"'{headline[:60]}' | headline={duplicate_of[:90]}")
                                    elif materially_changed:
                                        # A single Haiku read — even at confidence 1.0 — is not
                                        # reliable enough to flip a PINNED entry's classification
                                        # (confirmed incident: one same-story headline merged in at
                                        # conf=1.0 flipped a stable pin's direction, then a second
                                        # merge 6.5h later flipped it back, also at conf=1.0).
                                        # Pinned entries therefore require two consecutive merge
                                        # reads agreeing on direction AND tier before committing;
                                        # the first read is staged as pending_merge on the entry.
                                        # Confidence is deliberately not part of the agreement
                                        # check. A disagreeing read replaces the staged candidate;
                                        # an unconfirmed candidate just ages out with the entry's
                                        # normal 48h TTL. Non-pinned entries keep single-merge
                                        # overwrite behavior unchanged.
                                        is_pinned = any(
                                            p.get('headline') == duplicate_of
                                            for p in self.load_pinned_stories()
                                        )
                                        if is_pinned:
                                            pending = existing.get('pending_merge')
                                            if (
                                                pending
                                                and pending.get('direction') == new_class['direction']
                                                and pending.get('tier') == new_class['tier']
                                            ):
                                                merged_class = self._guarded_duplicate_merge(existing, new_class, duplicate_of, headline)
                                                gemini_cache[duplicate_of] = merged_class
                                                gemini_cache[duplicate_of].pop('pending_merge', None)
                                                pulse_logger.log(f"🔁 Pinned entry updated after 2 agreeing merges: '{headline[:60]}' → '{duplicate_of[:60]}'")
                                                self._refresh_pin_classification(duplicate_of, merged_class, incoming_headline=headline)
                                            else:
                                                if pending:
                                                    pulse_logger.log(f"🔁 Pinned entry staged candidate cleared by disagreeing merge: '{duplicate_of[:60]}'")
                                                gemini_cache[duplicate_of]['pending_merge'] = new_class
                                                pulse_logger.log(f"🔁 Pinned entry candidate staged, awaiting confirmation: '{headline[:60]}' → '{duplicate_of[:60]}'")
                                        else:
                                            merged_class = self._guarded_duplicate_merge(existing, new_class, duplicate_of, headline)
                                            gemini_cache[duplicate_of] = merged_class
                                            pulse_logger.log(f"🔁 Duplicate event — updated existing entry in place: '{headline[:60]}' → merged into '{duplicate_of[:60]}'")
                                            self._refresh_pin_classification(duplicate_of, merged_class, incoming_headline=headline)
                                    else:
                                        pulse_logger.log(f"🔁 Duplicate event — no material change, skipped: '{headline[:60]}' (same as '{duplicate_of[:60]}')")
                                    gemini_cache[headline] = {
                                        'relevant': False,
                                        'duplicate_of': duplicate_of,
                                        'drop_reason': 'duplicate',
                                        'classified_at': datetime.now(timezone.utc).isoformat()
                                    }
                                    self._geo_log_drop(headline, 'duplicate', f"same story as '{duplicate_of[:60]}'")
                                    duplicate_headlines.add(headline)
                                else:
                                    if not new_class['relevant'] or (new_class.get('confidence') or 0) < 0.75:
                                        new_class['drop_reason'] = self._geo_drop_code(headline, new_class, new_items[idx])
                                        self._geo_log_drop(headline, new_class['drop_reason'],
                                                           f"haiku relevant={new_class['relevant']} conf={new_class.get('confidence')}")
                                    if (tier is None and new_class['relevant'] and (new_class.get('confidence') or 0) >= 0.75
                                            and new_class.get('direction') in ('bullish', 'bearish')):
                                        new_class['no_tier_hold'] = {k: new_items[idx].get(k, '') for k in
                                                                     ('source', 'timestamp', 'date', 'link', 'published_at')}
                                    gemini_cache[headline] = new_class
                                    pulse_logger.log(
                                        f"🧭 Haiku tier | {headline[:60]} | Tier {tier if tier is not None else 'N/A (fallback)'} | "
                                        f"{r.get('direction', 'unknown')} | conf={r.get('confidence', 0)} | kind={kind_display} | src={text_source} | {r.get('reasoning', '')}"
                                    )
                        atomic_write_json(gemini_cache_file, gemini_cache)
                        filtered_classifications = [
                            r for r in classifications
                            if r['id'] - 1 < len(new_items)
                            and new_items[r['id'] - 1]['headline'] not in duplicate_headlines
                        ]
                        self.update_pinned_store(new_items, filtered_classifications)

                        # Re-merge into the pillar cache immediately rather than
                        # waiting for the next full fetch_news() cycle. Without
                        # this, a keyword-fallback article that Haiku just
                        # confirmed or rejected (gemini_cache above is already
                        # up to date) would sit unpromoted/undropped in the
                        # already-served pillar cache for up to the 3-minute
                        # freshness window plus however long until the next
                        # scheduled cycle.
                        try:
                            pillar_cached = cache.load(self.cache_key)
                            if pillar_cached:
                                # persist=True so the emptied/promoted served
                                # list is what the next empty-fetch cycle
                                # re-serves — and so _commit_served_state logs
                                # the post-Haiku Geopolitical updated line.
                                self._refresh_cached_data(pillar_cached['data'], persist=True)
                        except Exception as e:
                            pulse_logger.log(f"⚠️ Background classify — failed to re-merge into pillar cache: {e}", level="WARNING")

                        pulse_logger.log(f"✅ Haiku background done — {len(classifications)} articles classified with summaries")
                except Exception as e:
                    pulse_logger.log(f"⚠️ Background Haiku failed: {e}", level="WARNING")

            bg_thread = threading.Thread(target=background_classify, daemon=True)
            bg_thread.start()

        def sort_key(item):
            for field in ('timestamp', 'published_at', 'date'):
                val = item.get(field) or ''
                if val:
                    try:
                        parsed = _parse_article_ts(val)
                        return parsed.isoformat()
                    except Exception:
                        pass
            return datetime.min.replace(tzinfo=timezone.utc).isoformat()

        immediately_available.sort(key=sort_key, reverse=True)

        return immediately_available

    def identify_flags(self, items):
        flags = []
        high_impact_keywords = {
            'nuclear': 95,
            'war': 90, 'wars': 90,
            'invasion': 92, 'invade': 92, 'invades': 92, 'invaded': 92, 'invading': 92,
            'missile': 88, 'missiles': 88,
            'attack': 85, 'attacks': 85, 'attacked': 85, 'attacking': 85,
            'bomb': 85, 'bombs': 85, 'bombing': 85, 'bombed': 85,
            'default': 85, 'defaulted': 85, 'defaulting': 85,
            'fomc': 85,
            'rate hike': 80, 'rate hikes': 80, 'rate cut': 80, 'rate cuts': 80,
            'powell': 78,
            'federal reserve': 78, 'tariff': 80, 'tariffs': 80, 'debt ceiling': 80,
            'shutdown': 75,
            'sanctions': 75, 'sanction': 75, 'sanctioned': 75, 'sanctioning': 75,
            'troops': 78,
            'recession': 75, 'ceasefire': 70,
            'deal': 65, 'deals': 65,
            'agreement': 65, 'agreements': 65,
            'escalation': 72, 'escalate': 72, 'escalates': 72, 'escalated': 72, 'escalating': 72,
            'inflation': 70,
            'gdp': 68, 'jobs': 67
        }
        low_quality_sources = [
            'truthout', 'rawstory', 'mediaite', 'salon',
            'huffpost', 'breitbart', 'dailykos', 'thegatewaypundit',
            'thestockmarketwatch.com', 'rt.com', 'sputnik',
            'investing.com', 'economictimes.indiatimes.com', 'asiaone.com',
            'indiatimes.com', 'timesofindia.com', 'hindustantimes.com',
            'thecanary.co', 'uctoday.com', 'tass.com', 'tass.ru',
            'sputniknews.com', 'presstv.ir'
        ]
        trusted_sources = [
            'reuters', 'associated press', 'cnbc', 'bloomberg',
            'wall street journal', 'financial times', 'politico', 'axios',
            'marketwatch', 'fox business', 'the hill'
        ]

        for item in items:
            text = item['headline'].lower()
            source = item.get('source', '').lower()
            if any(lqs in source for lqs in low_quality_sources):
                continue
            priority = 0
            flag_type = None
            for keyword, score in high_impact_keywords.items():
                if self._keyword_matches(text, keyword):
                    if score > priority:
                        priority = score
                        flag_type = keyword
            if priority >= 65:
                if any(ts in source for ts in trusted_sources):
                    priority = min(priority + 5, 99)
                if item.get('keyword_fallback_only'):
                    # Not yet Haiku-confirmed — show as pending rather than a
                    # directional badge derived from the HF sentiment model,
                    # which is exactly the guess that produced the false
                    # "Bearish" read this display change is meant to prevent.
                    predicted_impact = 'pending classification'
                else:
                    predicted_impact = item.get('gemini_direction') if item.get('gemini_direction') else ('bearish' if item['sentiment_score'] < -0.3 else 'bullish' if item['sentiment_score'] > 0.3 else 'neutral')
                flags.append({
                    'title': item['headline'],
                    'priority': priority,
                    'flag_type': flag_type,
                    'status': 'Developing',
                    'source': item['source'],
                    'date': item['date'],
                    'timestamp': item['timestamp'],
                    'link': item['link'],
                    'sentiment': item['sentiment_score'],
                    'predicted_impact': predicted_impact,
                    'context': item.get('description', ''),
                    # Display-only pin marker carried onto the flag card.
                    'pin_active': bool(item.get('pinned') or item.get('pin_active'))
                })

        flags.sort(key=lambda x: x['priority'], reverse=True)
        return flags[:5]

    def _get_article_priority(self, item):
        """Return keyword-based flag priority for an article (0 = no qualifying keyword)."""
        _keywords = {
            'nuclear': 95,
            'war': 90, 'wars': 90,
            'invasion': 92, 'invade': 92, 'invades': 92, 'invaded': 92, 'invading': 92,
            'missile': 88, 'missiles': 88,
            'attack': 85, 'attacks': 85, 'attacked': 85, 'attacking': 85,
            'bomb': 85, 'bombs': 85, 'bombing': 85, 'bombed': 85,
            'default': 85, 'defaulted': 85, 'defaulting': 85,
            'fomc': 85,
            'rate hike': 80, 'rate hikes': 80, 'rate cut': 80, 'rate cuts': 80,
            'powell': 78,
            'federal reserve': 78, 'tariff': 80, 'tariffs': 80, 'debt ceiling': 80,
            'shutdown': 75,
            'sanctions': 75, 'sanction': 75, 'sanctioned': 75, 'sanctioning': 75,
            'troops': 78,
            'recession': 75, 'ceasefire': 70,
            'deal': 65, 'deals': 65,
            'agreement': 65, 'agreements': 65,
            'escalation': 72, 'escalate': 72, 'escalates': 72, 'escalated': 72, 'escalating': 72,
            'inflation': 70,
            'gdp': 68, 'jobs': 67
        }
        _low_quality = [
            'truthout', 'rawstory', 'mediaite', 'salon', 'huffpost', 'breitbart',
            'dailykos', 'thegatewaypundit', 'thestockmarketwatch.com', 'rt.com',
            'sputnik', 'investing.com', 'economictimes.indiatimes.com', 'asiaone.com',
            'indiatimes.com', 'timesofindia.com', 'hindustantimes.com',
            'thecanary.co', 'uctoday.com', 'tass.com', 'tass.ru',
            'sputniknews.com', 'presstv.ir'
        ]
        _trusted = [
            'reuters', 'associated press', 'cnbc', 'bloomberg',
            'wall street journal', 'financial times', 'politico', 'axios',
            'marketwatch', 'fox business', 'the hill'
        ]
        text = item.get('headline', '').lower()
        source = item.get('source', '').lower()
        if any(lqs in source for lqs in _low_quality):
            return 0
        priority = 0
        for keyword, kw_score in _keywords.items():
            if self._keyword_matches(text, keyword):
                if kw_score > priority:
                    priority = kw_score
        if priority >= 65 and any(ts in source for ts in _trusted):
            priority = min(priority + 5, 99)
        return priority

    def calculate_score(self, items, flags):
        """Three-tier magnitude-weighted score. Tier comes from Haiku's contextual classification
        (haiku_tier, set during background classification) when available — Haiku evaluates real
        market impact/context rather than headline keywords. Falls back to keyword priority /
        confidence thresholds when Haiku tier is missing or malformed.
        Tier 1 (±1.7, 4× weight) | Tier 2 (±0.75, 2× weight) | Tier 3 (±0.35, 1× weight)
        Haiku path: article_score = tier_base × haiku_confidence.
        Fallback path: article_score = tier_base × confidence × flag_multiplier
        (flag_multiplier = 1 + 0.2 × priority/100 when priority ≥65).
        """
        if not items:
            self._last_score_stats = {
                'voting': 0, 'pending_haiku': 0, 'gate_failed': 0,
                'reaction_only': 0, 'folded': 0, 'event_folded': 0,
            }
            return 0.0
        # Loaded once per call — see EC_FOLD_* / _check_ec_fold() above.
        ec_anchors = self._load_ec_event_anchors()
        weighted_sum = 0.0
        total_weight = 0.0
        haiku_tier_count = 0
        fallback_tier_count = 0
        pending_count = 0
        gate_failed_count = 0
        reaction_only_count = 0
        folded_count = 0
        event_folded_count = 0
        votes = []  # (item, signed weighted score, weight)
        tier_map = {1: (1.7, 4.0), 2: (0.75, 2.0), 3: (0.35, 1.0)}
        # Self-fold invariant at scoring time (e.g. a served cached snapshot
        # or pin list from before the on-disk heal). Memory read only when
        # some item is folded.
        if any(isinstance(i, dict) and i.get('event_folded') for i in items):
            try:
                with self._event_memory_lock:
                    mem, _ = self._load_event_memory()
                self._clear_self_folds([(i.get('headline', ''), i) for i in items], mem)
            except Exception as e:
                pulse_logger.log(f"⚠️ Self-fold check failed: {e}", level="WARNING")

        def _not_scored(item, reason):
            # Silent non-votes of pinned Tier 1/2 cards show up in the logs.
            # Logging only — never changes the score.
            if (item.get('pinned') or item.get('pin_active')) and item.get('haiku_tier') in (1, 2):
                pulse_logger.log(
                    f"⚠️ PINNED CARD NOT SCORED | tier={item.get('haiku_tier')} | reason={reason} | "
                    f"headline={str(item.get('headline') or '')[:90]}", level="WARNING")
        for item in items:
            item.pop('event_superseded', None)
            # Keyword-fallback-only articles (no Haiku confirmation yet) never
            # contribute to the score — a pure keyword match is not a confirmed
            # classification. They stay visible (identify_flags() shows them as
            # "Pending Classification") and get promoted to normal scoring once
            # Haiku confirms or dropped entirely if Haiku rejects them.
            if item.get('keyword_fallback_only'):
                pending_count += 1
                _not_scored(item, 'keyword_fallback_only')
                continue
            # Gate-failed items (e.g. political pressure on the Fed with no
            # new concrete action — see the POLITICAL PRESSURE ON THE FED —
            # GATE prompt section) are a fully Haiku-confirmed verdict, not a
            # pending one — counted separately from pending_count so the log
            # line doesn't misreport them as "awaiting classification." They
            # stay visible on their normal FIRST_PRINT/FOLLOW_UP clock but
            # NEVER contribute a score. Checked before direction/sentiment_score
            # are even read — direction alone ("neutral") is not a safe
            # guarantee of zero, since a missing/neutral gemini_direction falls
            # through to the local sentiment analyzer's score on the headline,
            # which can still be nonzero.
            if item.get('haiku_gate_pass') is False:
                gate_failed_count += 1
                _not_scored(item, 'gate_failed')
                continue
            # Price-reaction-only items (Haiku's reaction_only verdict: the
            # article's own news is a market price move caused by a geo event,
            # not a new event) stay visible but NEVER contribute a score —
            # the event's own card carries the vote (Price-Reaction Cap).
            # Checked on the flag, not the kind, so no later kind promotion
            # can restore the vote.
            if item.get('reaction_only'):
                reaction_only_count += 1
                _not_scored(item, 'reaction_only')
                continue
            # App-layer EC fold (Sep 18 Warsh fix) — a recap/analysis article
            # about an FOMC event the EC pillar already scored never
            # contributes a second Geo score for that same event. Checked
            # before direction/sentiment_score for the same reason as the
            # gate above. See _check_ec_fold()'s docstring for the full
            # (a)-(d) condition breakdown.
            # Event-identity fold: same event as an earlier card, which
            # already carries the vote — this one is visible on the
            # original's clock but never votes a second time.
            if item.get('event_folded'):
                event_folded_count += 1
                _not_scored(item, 'event_folded')
                continue
            if self._check_ec_fold(item, ec_anchors):
                item['kind'] = 'follow_up'  # already true by construction (condition d) — set explicitly for clarity
                item['ec_folded'] = True
                folded_count += 1
                _not_scored(item, 'ec_folded')
                continue
            if self._is_ec_survey_recap(item):
                pulse_logger.log(
                    f"🚫 Geo EC-survey reject (score skipped): {str(item.get('headline') or '')[:80]}"
                )
                _not_scored(item, 'ec_survey_recap')
                continue
            if self._is_aviation_incident(item):
                pulse_logger.log(
                    f"🚫 Geo aviation-incident reject (score skipped): {str(item.get('headline') or '')[:80]}"
                )
                _not_scored(item, 'aviation_incident')
                continue
            # Direction
            direction = item.get('gemini_direction')
            if direction == 'bullish':
                sign = 1.0
            elif direction == 'bearish':
                sign = -1.0
            else:
                s = item.get('sentiment_score', 0.0)
                sign = 1.0 if s > 0 else (-1.0 if s < 0 else 0.0)
            if sign == 0.0:
                _not_scored(item, 'no_direction')
                continue
            # Haiku confidence (None for unclassified articles)
            haiku_conf = item.get('haiku_confidence')
            haiku_tier = item.get('haiku_tier')
            if haiku_tier not in tier_map:
                # Ticket 2: the keyword backup no longer scores a directional
                # item that has no tier. Visible, not scored, until Haiku tiers it.
                self._geo_log_drop(item.get('headline', ''), 'below-threshold', 'detail=keyword backup returned no tier')
                _not_scored(item, 'no_tier')
                continue
            if haiku_tier in tier_map:
                haiku_tier_count += 1
                tier_score, tier_weight = tier_map[haiku_tier]
                conf = haiku_conf if haiku_conf is not None else 1.0
                article_score = tier_score * conf
                item_kind = item.get('kind')
                kind_hours = 24 if item_kind == 'follow_up' else MAX_ARTICLE_AGE_HOURS
                kind_display = f"{item_kind} ({kind_hours}h)" if item_kind in ('first_print', 'follow_up') else "N/A"
                pulse_logger.log(
                    f"🧭 Geo tier (Haiku) | {item.get('headline', '')[:60]} | Tier {haiku_tier} | {direction} | "
                    f"conf={conf} | kind={kind_display} | {item.get('haiku_tier_reasoning', '')}"
                )
            else:
                fallback_tier_count += 1
                # Fallback — keyword-based tier classification (used when Haiku tier
                # is missing/malformed, e.g. unclassified article or failed batch)
                kw_priority = self._get_article_priority(item)
                # Keyword fallback is capped at Tier 2 — only Haiku (which reads context)
                # can assign Tier 1. Binary: signal present → Tier 2; no signal → Tier 3.
                # haiku_conf >= 0.65 without a valid haiku_tier means Haiku ran but returned
                # a malformed tier — confidence is still a signal, so treat as Tier 2.
                if kw_priority >= 65 or (haiku_conf is not None and haiku_conf >= 0.65):
                    tier_score, tier_weight = 0.75, 2.0
                else:
                    tier_score, tier_weight = 0.35, 1.0
                conf = haiku_conf if haiku_conf is not None else 1.0
                article_score = tier_score * conf
                if kw_priority >= 65:
                    article_score *= (1 + 0.2 * kw_priority / 100)
                pulse_logger.log(
                    f"🧭 Geo tier (keyword fallback) | {item.get('headline', '')[:60]} | base={tier_score} | "
                    f"priority={kw_priority} | {direction} | conf={conf}"
                )
            votes.append((item, article_score * sign * tier_weight, tier_weight))
        superseded = self._event_superseded([v[0] for v in votes])
        for n, (item, contribution, weight) in enumerate(votes):
            if n in superseded:
                item['event_superseded'] = True
                event_folded_count += 1
                _not_scored(item, 'event_superseded')
                continue
            weighted_sum += contribution
            total_weight += weight
        voting_count = len(votes) - len(superseded)
        tiered_count = haiku_tier_count + fallback_tier_count
        if tiered_count:
            pulse_logger.log(
                f"📊 Geo tier source ratio — Haiku: {haiku_tier_count}/{tiered_count} "
                f"({round(haiku_tier_count / tiered_count * 100)}%) | Keyword fallback: {fallback_tier_count}/{tiered_count}"
            )
        if pending_count:
            pulse_logger.log(f"⏳ Geo — {pending_count} article(s) excluded from score, pending Haiku classification")
        if gate_failed_count:
            pulse_logger.log(f"🚪 Geo — {gate_failed_count} article(s) excluded from score, failed the political pressure gate (visible, non-scoring)")
        if reaction_only_count:
            pulse_logger.log(f"🚫 Geo — {reaction_only_count} article(s) excluded from score, price-reaction only (visible, non-scoring)")
        if folded_count:
            pulse_logger.log(f"🔗 Geo — {folded_count} article(s) excluded from score, folded into an existing EC event (visible, non-scoring)")
        if event_folded_count:
            pulse_logger.log(f"🔗 Geo — {event_folded_count} article(s) excluded from score, folded into an earlier card's event (original clock, no second vote)")
        self._last_score_stats = {
            'voting': voting_count,
            'pending_haiku': pending_count,
            'gate_failed': gate_failed_count,
            'reaction_only': reaction_only_count,
            'folded': folded_count,
            'event_folded': event_folded_count,
        }
        if total_weight == 0:
            return 0.0
        return round(max(-2.0, min(2.0, weighted_sum / total_weight)), 2)

    def _reclassify_cached_pending(self, cached_items):
        """Re-trigger Haiku classification for cached articles that were never classified.

        Called when fetch_news() returns empty (API timeout / rate-limit) and the pipeline
        falls back to stale cached data.  Without this, any article that is stuck in
        keyword-fallback state at the moment of an outage stays unclassified for the
        entire duration of that outage — the normal background thread only fires when
        fetch_news() returns live articles.
        """
        if not self.anthropic_client or not cached_items:
            return
        gemini_cache_file = "/data/gemini_classifications.json"
        try:
            if os.path.exists(gemini_cache_file):
                with open(gemini_cache_file, 'r') as f:
                    gc = json.load(f)
            else:
                gc = {}
        except Exception:
            gc = {}

        pending = [
            i for i in cached_items
            if not i.get('pinned')
            and not i.get('haiku_tier')
            and not i.get('gemini_direction')
            and i.get('headline', '') not in gc
        ]
        if not pending:
            return

        pulse_logger.log(f"🔄 Cache fallback — re-queuing {len(pending)} unclassified article(s) for Haiku")

        def _classify():
            try:
                classifications = self.classify_relevance_batch(pending)
                if not classifications:
                    return
                self._geo_t1_reject_recheck(pending, classifications, ' (fallback reclassification)')
                self._geo_hard_keep_rejects(pending, classifications, ' (fallback reclassification)')
                self._geo_stock_move_excludes(pending, classifications, ' (fallback reclassification)')
                self._geo_campaign_apply_fresh(pending, classifications, ' (fallback reclassification)')
                self._apply_event_rules(self._event_rule_entries_for_fresh(pending, classifications))
                self._geo_t1_reject_recheck_settle(pending, classifications, ' (fallback reclassification)')
                for r in classifications:
                    idx = r['id'] - 1
                    if 0 <= idx < len(pending):
                        headline = pending[idx]['headline']
                        tier = r.get('tier')
                        if tier not in (1, 2, 3):
                            tier = None
                        kind = r.get('kind')
                        kind_defaulted = kind not in ('first_print', 'follow_up')
                        if kind_defaulted:
                            if kind is not None:
                                pulse_logger.log(f"⚠️ Haiku returned malformed kind '{kind}' for '{headline[:60]}' (fallback reclassification) — defaulting to first_print", level="WARNING")
                            kind = 'first_print'
                        kind_hours = 24 if kind == 'follow_up' else MAX_ARTICLE_AGE_HOURS
                        kind_display = f"{kind} ({kind_hours}h{', defaulted' if kind_defaulted else ''})"
                        if r.get('event_folded'):
                            kind_display = f"{kind} (folded — original clock {r.get('clock_anchor')} +{r.get('clock_hours')}h, no vote)"
                        text_source = pending[idx].get('_text_source', 'unknown')
                        gc[headline] = {
                            'relevant': r.get('relevant', False),
                            'confidence': r.get('confidence', 0),
                            'category': r.get('category', ''),
                            'direction': r.get('direction', None),
                            'reason': r.get('reason', ''),
                            'summary': r.get('summary', ''),
                            'uncertainty_score': r.get('uncertainty_score', 0),
                            'tier': tier,
                            'kind': kind,
                            'gate_pass': r.get('gate_pass', True),
                            'reaction_only': bool(r.get('reaction_only')),
                            'tier_reasoning': r.get('reasoning', ''),
                            'text_source': text_source,
                            'article_text': pending[idx].get('_full_text', ''),
                            'classified_at': datetime.now(timezone.utc).isoformat()
                        }
                        for f in ('event_rule', 'pre_rule_kind', 'pre_rule_tier',
                                  'event_folded', 'event_key', 'clock_anchor', 'clock_hours', 'hard_keep', 'hard_keep_override', 'drop_reason',
                                          't1_reject_recheck', 'geo_advanced'):
                            if f in r:
                                gc[headline][f] = r[f]
                        if not gc[headline]['relevant'] or (gc[headline].get('confidence') or 0) < 0.75:
                            gc[headline]['drop_reason'] = self._geo_drop_code(headline, gc[headline], pending[idx])
                            self._geo_log_drop(headline, gc[headline]['drop_reason'],
                                               f"fallback reclassification relevant={gc[headline]['relevant']} "
                                               f"conf={gc[headline].get('confidence')}")
                        pulse_logger.log(
                            f"🔄 Fallback-reclassified: '{headline[:60]}' → "
                            f"{'relevant' if r.get('relevant') else 'irrelevant'} | "
                            f"Tier {tier or 'N/A'} | {r.get('direction', 'unknown')} | kind={kind_display} | src={text_source}"
                        )
                atomic_write_json(gemini_cache_file, gc)
                # An accepted first_print Tier 1 is pinned here too (only that
                # class; update_pinned_store() applies its usual gates).
                t1_fp = [r for r in classifications
                         if 0 <= r['id'] - 1 < len(pending) and r.get('tier') == 1
                         and r.get('kind') == 'first_print' and not r.get('event_folded')]
                if t1_fp:
                    self.update_pinned_store(pending, t1_fp)
                pulse_logger.log(f"✅ Fallback reclassification done — {len(classifications)} article(s) classified")
            except Exception as e:
                pulse_logger.log(f"⚠️ Fallback reclassification failed: {e}", level="WARNING")

        threading.Thread(target=_classify, daemon=True).start()

    def _filter_blocklisted_items(self, news_items):
        """Remove any article currently on the keyword or manual blocklist from
        a cached news_items list. Mirrors the two 'final pass' checks already
        applied inside fetch_news() (keyword substring match + manual exact
        title match) — needed here too because cache-fallback paths in fetch()
        can serve a snapshot captured before a blocklist add took effect."""
        if not news_items:
            return news_items, 0
        kw_blocklist = self._load_blocklist_strings()
        manual_blocked = self._load_manual_blocklist_titles()
        if not kw_blocklist and not manual_blocked:
            return news_items, 0
        kept = []
        removed = 0
        for item in news_items:
            headline_lower = item.get('headline', '').lower()
            if manual_blocked and headline_lower in manual_blocked:
                pulse_logger.log(f"🚫 Manually blocked by user (cache fallback): {item.get('headline', '')[:80]}")
                removed += 1
                continue
            matched = [b for b in kw_blocklist if b in headline_lower] if kw_blocklist else []
            if matched:
                pulse_logger.log(f"🚫 Blocked by blocklist (cache fallback): {item.get('headline', '')[:80]} | matched: {matched[0][:60]}")
                removed += 1
                continue
            kept.append(item)
        return kept, removed

    def _merge_fresh_classifications(self, all_items):
        """Pick up Haiku classification results that landed in
        gemini_classifications.json (via background_classify(),
        _reclassify_cached_pending(), or daily_relevance_revalidation()) but
        never made it back into this cached fetch() result.

        Only items explicitly marked keyword_fallback_only are candidates —
        not "any item missing haiku_tier/gemini_direction", since a
        genuinely Haiku-confirmed item can rarely lack both (e.g. a
        malformed direction in an otherwise-relevant response) and would be
        wrongly treated as still-pending by that inference.

        Three outcomes per pending item:
        - No cache entry yet → still pending, left untouched.
        - Haiku rejected it (relevant: false) → dropped from the list
          entirely, same as it would never have entered known_relevant.
        - Haiku confirmed it (relevant: true, confidence >= 0.75) → fields
          merged in and keyword_fallback_only cleared, promoting it to
          normal scoring."""
        if not all_items:
            return all_items, 0
        gemini_cache_file = "/data/gemini_classifications.json"
        try:
            if os.path.exists(gemini_cache_file):
                with open(gemini_cache_file, 'r') as f:
                    gc = json.load(f)
            else:
                return all_items, 0
        except Exception:
            return all_items, 0

        kept = []
        updated = 0
        for item in all_items:
            if self._is_ec_survey_recap(item):
                pulse_logger.log(
                    f"🚫 Geo EC-survey reject (cache drop) | reason=excluded-type: '{item.get('headline', '')[:60]}'"
                )
                updated += 1  # forces _refresh_cached_data() to recompute flags/score without it
                continue
            if self._is_aviation_incident(item):
                pulse_logger.log(
                    f"🚫 Geo aviation-incident reject (cache drop) | reason=below-threshold: '{item.get('headline', '')[:60]}'"
                )
                updated += 1  # forces _refresh_cached_data() to recompute flags/score without it
                continue
            if not item.get('keyword_fallback_only'):
                kept.append(item)
                continue
            cached = gc.get(item.get('headline', ''), {})
            if not cached:
                kept.append(item)  # Haiku hasn't classified it yet — still pending
                continue
            if not cached.get('relevant') or cached.get('confidence', 0) < 0.75:
                self._geo_log_drop(item.get('headline', ''), self._geo_drop_code(item.get('headline', ''), cached, item),
                                   "cache refresh — removed from served list")
                updated += 1
                continue  # drop — matches how known_relevant would never have included it
            if cached.get('direction'):
                direction = cached['direction']
                item['sentiment_score'] = 0.8 if direction == 'bullish' else -0.8 if direction == 'bearish' else 0.0
            if cached.get('summary'):
                item['description'] = cached['summary']
            self._apply_classification_fields(item, cached)
            item['keyword_fallback_only'] = False
            pulse_logger.log(f"🔄 Cache refresh — picked up fresh classification, promoted to scoring: '{item.get('headline', '')[:60]}'")
            updated += 1
            kept.append(item)
        return kept, updated



    def log_startup_baseline(self):
        """Exactly one Geopolitical updated baseline per process boot.

        Restores the pillar cache (if any), applies the same served-list heals
        as a normal refresh, and logs one line via _commit_served_state with
        source=startup. Any heal that would have logged source=reconciled /
        blocklist / aged-out / haiku-merge is folded into that single startup
        line (force_source). Does not persist unless the heal actually changed
        the served picture. Subsequent calls in the same process are no-ops,
        so __init__ and main.py can both invoke this safely.
        """
        if getattr(self, '_startup_baseline_logged', False):
            return
        self._startup_baseline_logged = True

        existing = cache.load(self.cache_key)
        if not existing or not isinstance(existing.get('data'), dict):
            empty = {
                'pillar': 'geopolitical',
                'status': 'startup',
            }
            self._commit_served_state(
                empty, [], 'startup', persist=False, always_log=True,
            )
            return

        # persist=True is gated inside _commit_served_state on changed=True.
        self._refresh_cached_data(
            existing['data'],
            persist=True,
            force_source='startup',
            force_always_log=True,
        )

    def _served_fingerprint(self, data):

        """Comparable picture of what is on the Pulse — used so we log a
        fresh Geopolitical updated line only when the served list (or its
        score/flag counts) actually changed, not on every quiet 5-min cycle."""
        if not isinstance(data, dict):
            return None
        items = data.get('all_items') or data.get('news_items') or []
        counts = data.get('served_counts') or {}
        return (
            round(float(data.get('pillar_score') or 0), 2),
            int(counts.get('voting') or 0),
            int(counts.get('pending_haiku') or 0),
            len(data.get('active_flags') or []),
            len(items),
            tuple((i.get('headline') or '') for i in items),
        )

    def _commit_served_state(self, data, items, source, *, persist=False, always_log=False):
        """ONE choke point for every served-list mutation.

        Recomputes flags + score from `items`, writes all_items / news_items /
        active_flags / pillar_score / total_items / served_counts /
        last_recomputed onto `data`, optionally persists the pillar cache,
        and logs a Geopolitical updated line with split counts whenever the
        served picture changed (or when always_log=True for a fresh live /
        pinned_only construction).

        Does NOT overwrite data['timestamp'] — that stays the live-fetch
        stamp so dashboard/API consumers that treat it as "when this live
        fetch was built" keep working; last_recomputed is the field that
        moves on every Haiku-merge / cache-refresh / reconcile / age-out.

        source labels (combinable with '+'): live | pinned_only | startup |
        haiku-merge | blocklist | aged-out | reconciled | cache-refresh
        """
        if data is None:
            data = {}
        items = list(items or [])
        prev_fp = self._served_fingerprint(data)

        # Scoring input is UNCHANGED from main: flags from the FULL list.
        # (Verified: calculate_score() never reads its flags argument —
        # it re-derives tier/flag priority per item — so the staged
        # display-flags change could not have moved the score, but keeping
        # the main call exact removes the question entirely.)
        flags = self.identify_flags(items)
        score = self.calculate_score(items, flags)
        stats = getattr(self, '_last_score_stats', None) or {}
        voting = int(stats.get('voting') or 0)
        pending = int(stats.get('pending_haiku') or 0)

        # Replace, don't duplicate — display only, scoring untouched.
        # One card per event_key. The card shows the newest article that
        # ADVANCED the event (geo_advanced stamp from the campaign layer:
        # seed first_print or a NEW FACT). A folded article with no stamp
        # is a recap/rewording and is never shown. Vote, tier, clock and
        # pin stay with the anchor event record: a replacement copies the
        # anchor and swaps headline/description/source/timestamp/date/link
        # only, never mutating a scored item. A non-folded item always
        # gets its own card, so a Hormuz-style upgrade that keeps the same
        # event_key can never hide a voting item behind another card.
        # Unkeyed items show as their own cards, as on main.
        # Two passes because items arrive newest-first: a folded article
        # carrying new data can be NEWER than its anchor, so anchors must
        # be placed before any replacement is judged. First advanced
        # article in list order is the newest, and it wins. Board order
        # is first appearance, as on main.
        display_items = []
        cards_by_key = {}  # event_key -> index into display_items
        for item in items:
            if not isinstance(item, dict):
                continue
            key = item.get('event_key')
            if (key and item.get('event_folded')) or item.get('event_superseded'):
                continue
            if key:
                cards_by_key[key] = len(display_items)
            display_items.append(item)
        for item in items:
            if not isinstance(item, dict) or not item.get('event_folded'):
                continue
            key = item.get('event_key')
            if not key or not item.get('geo_advanced'):
                continue
            if key not in cards_by_key:
                # Anchor gone: show the newest advanced folded article so
                # the story does not vanish; a recap alone never revives it.
                cards_by_key[key] = len(display_items)
                display_items.append(item)
                continue
            card = display_items[cards_by_key[key]]
            if card.get('updated_from_event_article'):
                continue
            replacement = dict(card)
            for f in ('headline', 'description', 'source', 'timestamp',
                      'date', 'link'):
                if f in item:
                    replacement[f] = item[f]
            replacement['updated_from_event_article'] = True
            display_items[cards_by_key[key]] = replacement

        display_flags = self.identify_flags(display_items)

        tz = getattr(self, 'timezone', None) or pytz.timezone(TIMEZONE)
        now = datetime.now(tz).isoformat()

        data['all_items'] = items
        data['news_items'] = display_items[:10]
        data['active_flags'] = display_flags
        data['total_items'] = len(items)
        data['pillar_score'] = score
        data['last_recomputed'] = now
        data['served_counts'] = {
            'voting': voting,
            'pending_haiku': pending,
            'flags': len(display_flags),
            'articles': len(items),
            'cards': len(display_items),
        }

        new_fp = self._served_fingerprint(data)
        changed = prev_fp != new_fp

        # Never rewrite the pillar cache on a no-op recompute (startup baseline
        # and quiet refreshes must not bump the cache file timestamp).
        if persist and changed:
            cache.save(self.cache_key, data)

        if always_log or changed:
            # Keep the "✓ Geopolitical updated" prefix so existing watchers /
            # greps that match on it still hit. Split counts replace the old
            # "N active flags | M articles" body (hit_patterns.txt does not
            # parse that body; Tier-1 watch keys on GEO KEEP / outcome-divergence).
            pulse_logger.log(
                f"✓ Geopolitical updated | voting={voting} pending_haiku={pending} "
                f"flags={len(display_flags)} articles={len(items)} cards={len(display_items)} | Score: {score} | source={source}"
            )
        return data, changed

    def _refresh_cached_data(self, data, persist=False, force_source=None, force_always_log=False):
        """Bring a cached fetch() result up to date before serving it:
        1) merge in any Haiku classification that arrived since this snapshot
           was cached but never made it back into the served item list, and
        2) re-filter against the current blocklist state.
        Operates on `all_items` (the full scoring set), not the top-10
        `news_items` display slice, and falls back to `news_items` for any
        cache entry saved before `all_items` existed. Recomputes
        active_flags/pillar_score/news_items via _commit_served_state (the
        single Geopolitical-updated choke point) if either step changed
        anything. persist=True writes the pillar cache after a real change
        (used by the Haiku background merge)."""
        all_items = data.get('all_items', data.get('news_items', []))
        all_items, merged = self._merge_fresh_classifications(all_items)
        filtered, removed = self._filter_blocklisted_items(all_items)

        # 48h TTL — previously only enforced inside fetch_news() when a live fetch
        # actually ran. On repeated fetch failures/empty results this path served
        # the same cached all_items indefinitely, past their TTL. published_at is
        # not populated on live item dicts (real age enforcement already happened
        # once, correctly, at ingestion) or on pinned items (which use pinned_at,
        # checked inside load_pinned_stories()) — a missing value means "not
        # applicable here," not "unknown age," so it's exempted from this filter
        # regardless of pin status. Only a malformed (present but unparseable)
        # value fails closed.
        before_age = len(filtered)
        filtered = [
            i for i in filtered
            if not i.get('published_at')
            or not self.is_article_too_old(i.get('published_at', ''))
        ]
        aged_out = before_age - len(filtered)
        reconciled = self._reconcile_served_items(filtered)

        if not merged and not removed and not aged_out and not reconciled:
            if force_always_log:
                # No heal mutated the list — still emit the forced baseline
                # (startup) from the restored items without rewriting cache.
                self._commit_served_state(
                    data, filtered, force_source or 'cache-refresh',
                    persist=False, always_log=True,
                )
            return data

        parts = []
        if merged:
            parts.append('haiku-merge')
        if removed:
            parts.append('blocklist')
        if aged_out:
            parts.append('aged-out')
        if reconciled:
            parts.append('reconciled')
        # force_source folds heal reasons into one baseline line (startup)
        # so we never log both source=reconciled and source=startup.
        source = force_source or ('+'.join(parts) if parts else 'cache-refresh')

        data, _changed = self._commit_served_state(
            data, filtered, source, persist=persist, always_log=force_always_log,
        )
        score = data.get('pillar_score', 0.0)
        # Keep the per-reason detail lines (watchers / tests key on them); the
        # Geopolitical updated line above is the authoritative served picture.
        if merged:
            pulse_logger.log(f"🔄 Cache refresh — merged {merged} newly-classified article(s), score recomputed: {score}")
        if removed:
            pulse_logger.log(f"🚫 Cache fallback — removed {removed} blocklisted item(s), score recomputed: {score}")
        if reconciled:
            pulse_logger.log(f"🧭 Cache refresh — reconciled {reconciled} served item(s), score recomputed: {score}")
        if aged_out:
            pulse_logger.log(f"🕐 Cache fallback — aged out {aged_out} item(s) past 48h TTL, score recomputed: {score}")
        return data

    def _backfill_live_published_at(self, data):
        """Best-effort published_at backfill on the data fetch() is about to
        return, sourced from each item's own timestamp/date when missing.
        Folded in from the former geo_pin_ttl.py monkeypatch (previously
        wrapped fetch() externally, applied to whatever the original
        returned) — same effect, now applied natively at each return site."""
        if not isinstance(data, dict):
            return data
        for key in ('all_items', 'news_items'):
            for item in data.get(key) or []:
                if not (item.get('published_at') or '').strip():
                    item['published_at'] = (
                        (item.get('timestamp') or '').strip()
                        or (item.get('date') or '').strip()
                    )
        return data

    def fetch(self):
        try:
            # Runs every fetch() call, unconditionally — before the cache-age
            # branch below, so it applies regardless of which path executes
            # afterward (cache-hit, live fetch, or the pinned-only fallback).
            # Cheap: no network call, no Haiku call, just two local cache
            # reads and mechanical matching. See its own docstring for why
            # this is a genuinely separate pass from the ingest-time fold.
            self._reevaluate_pinned_ec_folds()
            # Same unconditional per-refresh contract for the scoring-state
            # self-heals (tier claim, price-reaction reaction_only): one
            # shared path with the startup pass. Silent on a no-op.
            self._reconcile_scoring_state('Refresh')

            existing = cache.load(self.cache_key)
            age_minutes = cache.get_age_minutes(self.cache_key)
            if existing and age_minutes < 3:
                pulse_logger.log("↺ Geopolitical — using cache (TheNewsAPI refresh every 3min)")
                return self._backfill_live_published_at(self._refresh_cached_data(existing['data']))

            items = self.fetch_news()

            if not items:
                st = getattr(self, '_geo_fetch_stats', None)
                if not st:
                    why = "no fetch stats (API key missing or fetch raised)"
                elif st.get('raw', 0) == 0:
                    why = "news API returned 0 articles"
                else:
                    why = (f"all {st.get('raw', 0)} fetched articles filtered out — "
                           f"parse kept {st.get('parsed', 0)}, after blocklists "
                           f"{st.get('after_blocklists', st.get('parsed', 0))}, served 0")
                pulse_logger.log(f"↺ Geopolitical — fetch empty ({why}), using last cache")
                if existing:
                    self._reclassify_cached_pending(existing['data'].get('all_items', existing['data'].get('news_items', [])))
                    existing['data']['status'] = 'cached'
                    return self._backfill_live_published_at(self._refresh_cached_data(existing['data']))
                pinned = self.load_pinned_stories()
                if pinned:
                    pulse_logger.log(f"⚠️ Geopolitical — News API unavailable and no cache, using {len(pinned)} pinned stories only", level="WARNING")
                    result = {
                        'pillar': 'geopolitical',
                        'timestamp': datetime.now(self.timezone).isoformat(),
                        'status': 'pinned_only',
                    }
                    self._commit_served_state(
                        result, pinned, 'pinned_only', persist=False, always_log=True
                    )
                    return self._backfill_live_published_at(result)
                return None

            result = {
                'pillar': 'geopolitical',
                'timestamp': datetime.now(self.timezone).isoformat(),
                'status': 'live',
            }
            self._commit_served_state(
                result, items, 'live', persist=True, always_log=True
            )
            return self._backfill_live_published_at(result)

        except Exception as e:
            error_handler.handle(e, "Geopolitical")
            cached = cache.load(self.cache_key)
            if cached:
                cached['data']['status'] = 'stale'
                return self._backfill_live_published_at(self._refresh_cached_data(cached['data']))
            return None

geopolitical_pipeline = GeopoliticalPipeline()
