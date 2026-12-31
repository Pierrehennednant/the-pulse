"""Automated read of no-number Fed events (FOMC Meeting Minutes).

Same store and pre-commitment lock as the manual read (utils/fed_read.py):
  1. Release day, before release: Haiku writes Expected from the statement,
     SEP medians and presser (only if Expected is empty).
  2. After release: fetch the official text from federalreserve.gov. No text,
     no verdict: the card stays Pending. News summaries are never used.
  3. Haiku delta verdict plus a plain takeaway. A market-moving verdict needs a
     quote that is verbatim in the official text, or it becomes no_surprise.
  4. Only a bullish/bearish tag votes, capped, and it expires at the next
     red-folder print or Friday 4:00 PM ET, whichever comes first.
A tag changed by hand wins over the automatic one. A read cleared by hand
stays cleared.

Adding another no-number Fed event = a title in FED_READ_EVENTS plus a row in
TEXT_SOURCES.
"""
import json
import re
import unicodedata
from datetime import datetime, timedelta

from utils.fed_read import FED_READ_EVENTS, read_key, release_datetime

VOTE_CAP = 0.35          # Fed Chair speech cap is 0.55
MANUAL_CONFIDENCE = 0.75
MIN_TEXT_CHARS = 8000
QUOTE_MIN_WORDS, QUOTE_MAX_WORDS = 6, 40
MODEL = "claude-haiku-5-5"

STATEMENT_URL = "https://www.federalreserve.gov/newsevents/pressreleases/monetary{ymd}a.htm"
TEXT_SOURCES = {
    'FOMC Meeting Minutes': "https://www.federalreserve.gov/monetarypolicy/fomcminutes{ymd}.htm",
}


def meeting_date(release_date, decision_dates):
    """The FOMC decision the minutes cover: the latest one 14-60 days before."""
    found = [d for d in decision_dates if 14 <= (release_date - d).days <= 60]
    return max(found) if found else None


def normalize(text):
    text = unicodedata.normalize('NFKC', text or '')
    for a, b in (('\u2018', "'"), ('\u2019', "'"), ('\u201c', '"'), ('\u201d', '"'),
                 ('\u2010', '-'), ('\u2011', '-'), ('\u2012', '-'), ('\u2013', '-'),
                 ('\u2014', '-'), ('\u2212', '-'), ('\u2044', '/')):
        text = text.replace(a, b)
    return re.sub(r'\s+', ' ', text).strip().lower()


def quote_is_verbatim(quote, text):
    q = normalize(quote).strip(' ".')
    words = len(q.split())
    return QUOTE_MIN_WORDS <= words <= QUOTE_MAX_WORDS and q in normalize(text)


def plain_words(text):
    """bullish/bearish only on the card."""
    text = re.sub(r'\bhawkish\b', 'bearish', str(text or ''), flags=re.I)
    return re.sub(r'\bdovish\b', 'bullish', text, flags=re.I).strip()[:600]


def parse_json(raw):
    try:
        out = json.loads(raw[raw.index('{'):raw.rindex('}') + 1])
        return out if isinstance(out, dict) else None
    except (ValueError, AttributeError):
        return None


def parse_verdict(raw, official_text):
    """Guarded verdict from Haiku's reply. None = unreadable (retry later)."""
    out = parse_json(raw)
    if not out or out.get('verdict') not in ('no_surprise', 'market_moving'):
        return None
    plan = plain_words(out.get('plan'))
    takeaway = plain_words(out.get('takeaway'))
    if not plan or not takeaway:
        return None
    verdict = {'verdict': 'no_surprise', 'direction': 'none', 'confidence': 0.5,
               'takeaway': takeaway, 'plan': plan, 'quote': '',
               'said_plain': plain_words(out.get('said_plain')), 'discarded': ''}
    quote = str(out.get('quote') or '')
    if out['verdict'] == 'no_surprise':
        verdict['quote'] = quote if quote_is_verbatim(quote, official_text) else ''
        return verdict
    reason = ''
    if out.get('direction') not in ('bullish', 'bearish'):
        reason = 'no direction'
    elif not quote_is_verbatim(quote, official_text):
        reason = 'quote not verbatim in the minutes'
    if reason:
        verdict.update(takeaway=f"No surprise. {plan}", discarded=reason)
        return verdict
    try:
        confidence = float(out.get('confidence'))
    except (TypeError, ValueError):
        confidence = 0.5
    if not 0.5 <= confidence <= 1.0:      # also catches nan
        confidence = 0.5
    verdict.update(verdict='market_moving', direction=out['direction'],
                   confidence=confidence, quote=quote)
    return verdict


def expiry(release_dt, events, tz, excluded):
    """Next red-folder print after the release, or that Friday 4:00 PM ET."""
    friday = release_dt.date() + timedelta(days=(4 - release_dt.weekday()) % 7)
    naive = datetime(friday.year, friday.month, friday.day, 16, 0)
    end = tz.localize(naive) if hasattr(tz, 'localize') else naive.replace(tzinfo=tz)
    for other in events:
        if other.get('title') in excluded or str(other.get('impact', '')).lower() != 'high':
            continue
        when = release_datetime(other.get('time_est', ''), other.get('event_date', ''), tz)
        if when is not None and release_dt < when < end:
            end = when
    return end


def vote_for(event, events, now, tz, excluded):
    """This event's score, or None if it does not vote right now."""
    if event.get('title') not in FED_READ_EVENTS:
        return None
    read = event.get('fed_read') or {}
    direction = {'bullish': 1.0, 'bearish': -1.0}.get(read.get('tag'))
    source = read.get('tag_source')
    if direction is None or source not in ('auto', 'manual'):
        return None
    release_dt = release_datetime(event.get('time_est', ''), event.get('event_date', ''), tz)
    if release_dt is None or now < release_dt or now >= expiry(release_dt, events, tz, excluded):
        return None
    confidence = ((read.get('auto') or {}).get('confidence', 0.5)
                  if source == 'auto' else MANUAL_CONFIDENCE)
    return round(VOTE_CAP * direction * confidence, 4)


def apply_manual(existing, read, now):
    """Fold one hand save (already through fed_read.apply_update) into the
    stored read, keeping the automatic fields."""
    existing = existing or {}
    if read is None:
        return {'cleared_by_hand': True, 'updated_at': now.isoformat()} if existing else None
    if existing.get('auto'):
        read['auto'] = existing['auto']
    if read.get('tag', '') != existing.get('tag', ''):
        read['tag_source'] = 'manual'
    elif existing.get('tag_source'):
        read['tag_source'] = existing['tag_source']
    if read.get('expected') and read.get('expected') == existing.get('expected'):
        if existing.get('expected_source'):
            read['expected_source'] = existing['expected_source']
    return read


def baseline_prompt(statement, sep, presser):
    return (
        "You write what the market ALREADY KNOWS from the last FOMC meeting, before its "
        "minutes come out. Use only the material below.\n"
        "Reply with 2 short plain sentences a beginner understands: the current plan for "
        "rates, and what the Fed is most worried about. Say bullish or bearish (for stocks), "
        "never hawkish or dovish. No preamble.\n\n"
        f"SEP federal funds medians by year: {sep}\n\nSTATEMENT:\n{statement}\n\n"
        f"PRESS CONFERENCE:\n{presser or 'not available'}"
    )


def verdict_prompt(expected, statement, sep, presser, minutes):
    return (
        "Question: did these FOMC minutes say anything the statement, projections and press "
        "conference had NOT already told the market? Default is no_surprise. Minutes rarely "
        "move markets. Conditional language counts only if the minutes say the condition is "
        "being met.\n"
        "Check specifically: (1) how many participants ('a couple', 'several', 'many') wanted "
        "faster or bigger hikes or cuts than the projections show; (2) dissents not explained "
        "at the press conference; (3) changes to balance-sheet runoff; (4) any shift in what "
        "the committee is most worried about (inflation, growth, jobs).\n"
        "Reply with JSON only:\n"
        '{"verdict": "no_surprise" or "market_moving", "direction": "bullish", "bearish" or '
        '"none" (for stocks), "confidence": 0.5 to 1.0, '
        '"plan": "one plain sentence: the plan the Fed is on now", '
        '"takeaway": "2-3 VERY simple short sentences, like explaining to a beginner. '
        "Keep the key words: the plan, inflation is the worry, bullish or bearish. Example "
        "shape: The plan is unchanged. Inflation is still the worry. What is new is some of "
        "them want to hike faster. If no surprise, say the plan is unchanged and restate it. "
        'No long sentences, no jargon", '
        '"said_plain": "one VERY simple sentence saying in plain words what the quote below '
        'means, like explaining to a beginner", '
        '"quote": "one sentence copied exactly from the minutes, 40 words max"}\n'
        "Say bullish or bearish, never hawkish or dovish.\n\n"
        f"ALREADY EXPECTED: {expected}\nSEP federal funds medians by year: {sep}\n\n"
        f"STATEMENT:\n{statement}\n\nPRESS CONFERENCE:\n{presser or 'not available'}\n\n"
        f"MINUTES:\n{minutes}"
    )


def run(events, now, tz, *, get_reads, save_read, fetch_text, fetch_presser,
        ask, sep_medians, decision_dates, log):
    """Write the baseline / verdict when due. ask/fetch_* return None on failure."""
    for event in events:
        title = event.get('title', '')
        if title not in FED_READ_EVENTS or title not in TEXT_SOURCES:
            continue
        event_date = event.get('event_date', '')
        release_dt = release_datetime(event.get('time_est', ''), event_date, tz)
        if release_dt is None:
            continue
        key = read_key(title, event_date)
        read = get_reads().get(key) or {}
        if read.get('cleared_by_hand') or read.get('auto'):
            continue
        released = now >= release_dt
        if not released and (now.date() != release_dt.date() or read.get('expected')):
            continue
        meeting = meeting_date(release_dt.date(), decision_dates)
        if meeting is None:
            log(f"⚠️ Fed auto: no FOMC meeting date found for {key}")
            continue
        ymd = meeting.strftime('%Y%m%d')

        minutes = url = None
        if released:
            url = TEXT_SOURCES[title].format(ymd=ymd)
            minutes = fetch_text(url)
            if not minutes or len(minutes) < MIN_TEXT_CHARS:
                log(f"🏛️ Fed auto: official text not available, card stays Pending | {url}")
                continue
            log(f"🏛️ Fed auto: text fetched | {len(minutes)} chars | {url}")

        statement = fetch_text(STATEMENT_URL.format(ymd=ymd))
        if not statement:
            log(f"🏛️ Fed auto: statement not available, retrying next cycle | {key}")
            continue
        presser = fetch_presser(meeting.isoformat())
        if not presser:
            log(f"⚠️ Fed auto: presser transcript not available, baseline without it | {key}")
        sep_rows = [d for d in sep_medians if d <= meeting.isoformat()]
        sep = sep_medians[max(sep_rows)] if sep_rows else 'not available'

        expected = read.get('expected')
        if not expected:
            reply = ask(baseline_prompt(statement, sep, presser), 300)
            expected = plain_words(reply)
            if not expected:
                log(f"⚠️ Fed auto: baseline reply empty, retrying next cycle | {key}")
                continue
            fresh = dict(get_reads().get(key) or {})
            if fresh.get('cleared_by_hand'):
                continue
            if not fresh.get('expected'):
                fresh.update(expected=expected, expected_at=now.isoformat(),
                             expected_source='auto', updated_at=now.isoformat())
                fresh.setdefault('surprise', '')
                fresh.setdefault('tag', '')
                save_read(key, fresh)
                log(f"🏛️ Fed auto: baseline written{' AFTER release' if released else ''} | {key} | {expected}")
            expected = fresh['expected']
        if not released:
            continue

        reply = ask(verdict_prompt(expected, statement, sep, presser, minutes), 900)
        verdict = parse_verdict(reply or '', minutes)
        if verdict is None:
            log(f"⚠️ Fed auto: verdict unreadable, card stays Pending | {key} | reply='{(reply or '')[:200]}'")
            continue
        fresh = dict(get_reads().get(key) or {})
        if fresh.get('cleared_by_hand'):
            continue
        fresh['auto'] = dict(verdict, at=now.isoformat(), url=url)
        fresh['updated_at'] = now.isoformat()
        if fresh.get('tag_source') != 'manual':
            fresh['tag'] = verdict['direction'] if verdict['verdict'] == 'market_moving' else 'no_surprise'
            fresh['tag_source'] = 'auto'
        save_read(key, fresh)
        log(f"🏛️ Fed auto: verdict | {key} | {verdict['verdict']} | {verdict['direction']} | "
            f"conf={verdict['confidence']:.2f} | discarded={verdict['discarded'] or '-'} | "
            f"takeaway={verdict['takeaway']} | quote={verdict['quote']}")
