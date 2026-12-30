"""The "expected vs surprise" read for Fed events with no number.

FOMC Meeting Minutes have no Previous, Expected or Actual: the feed shows
N/A for all three and a number box can only invite a meaningless entry. This
replaces that box with a short written read, for bias only:

  * expected  - what the market already knew going in (the last statement,
                dot plot and press conference). Meant to be written BEFORE
                the release.
  * surprise  - anything new versus that, written after the release.
  * tag       - bullish / bearish / no_surprise.

Automation and scoring live in utils/fed_auto.py. Two guarantees, both structural (same shape as utils/previous_override.py):
  * The read lives in its own file and in its own display field
    (event['fed_read']). It never touches actual, forecast, previous,
    result, market_impact or evt_score, and the event stays in
    SCORING_EXCLUSIONS. Only a bullish/bearish surprise tag votes
    (utils/fed_auto.py); everything else is display only.
  * Pre-commitment: once the release time has passed, an Expected that was
    written before the release can no longer be changed (only cleared with
    the whole read). An Expected first written after the release is kept
    but marked as such on the card.

Scope: FED_READ_EVENTS. Widening it to another no-number Fed event is a
one-line change, deliberately not made here.
"""
from datetime import datetime

FED_READ_EVENTS = ('FOMC Meeting Minutes',)

TAGS = ('bullish', 'bearish', 'no_surprise')

MAX_TEXT_LEN = 600


def read_key(title, event_date=''):
    return f"{title}::{event_date}" if event_date else title


def is_fed_read_event(title):
    return title in FED_READ_EVENTS


def release_datetime(time_est, event_date, tz):
    """Release time as an aware datetime, from the card's time_est
    ('Wed Dec 30, 02:00 PM EST') and event_date ('2026-12-30').
    None if either can't be read."""
    try:
        clock = time_est.split(',', 1)[1].strip().rsplit(' ', 1)[0]  # '02:00 PM'
        naive = datetime.strptime(f"{event_date} {clock}", '%Y-%m-%d %I:%M %p')
        # pytz zones (the app) need localize(); zoneinfo zones take tzinfo.
        return tz.localize(naive) if hasattr(tz, 'localize') else naive.replace(tzinfo=tz)
    except Exception:
        return None


def validate(expected, surprise, tag):
    """Return (ok, error). Empty strings are allowed (field left blank)."""
    for name, value in (('expected', expected), ('surprise', surprise), ('tag', tag)):
        if not isinstance(value, str):
            return False, f'{name} must be a string'
        if '\x00' in value:
            return False, 'Null bytes not allowed'
    if len(expected) > MAX_TEXT_LEN or len(surprise) > MAX_TEXT_LEN:
        return False, f'Text fields are limited to {MAX_TEXT_LEN} characters'
    if tag and tag not in TAGS:
        return False, 'tag must be bullish, bearish or no_surprise'
    return True, None


def apply_update(existing, expected, surprise, tag, now, release_dt):
    """Merge one save into the stored read. Pure.

    Returns (new_read, error). new_read is None when every field is empty
    (the read is cleared)."""
    existing = existing or {}
    if not expected and not surprise and not tag:
        return None, None

    old_expected = existing.get('expected', '')
    old_expected_at = existing.get('expected_at')
    locked = False
    if old_expected and old_expected_at and release_dt is not None:
        try:
            locked = (datetime.fromisoformat(old_expected_at) < release_dt
                      and now >= release_dt)
        except Exception:
            locked = False
    if locked and expected != old_expected:
        return None, ('Expected was written before the release and is locked. '
                      'Clear the whole read to start over.')

    read = {
        'expected': expected,
        'surprise': surprise,
        'tag': tag,
        'updated_at': now.isoformat(),
    }
    if expected and expected == old_expected and old_expected_at:
        read['expected_at'] = old_expected_at
    elif expected:
        read['expected_at'] = now.isoformat()
    return read, None


def merge_fed_reads(events, reads, tz):
    """Attach reads to events as the display-only field fed_read, and flag
    every in-scope event with fed_read_event so the card swaps its number
    box for the read form. Pure: no I/O, touches only those two fields."""
    for event in events:
        event.pop('fed_read', None)
        event.pop('fed_read_event', None)
        title = event.get('title', '')
        if not is_fed_read_event(title):
            continue
        event['fed_read_event'] = True
        read = reads.get(read_key(title, event.get('event_date', '')))
        if not read or read.get('cleared_by_hand'):
            continue
        shown = dict(read)
        release_dt = release_datetime(event.get('time_est', ''), event.get('event_date', ''), tz)
        shown['expected_after_release'] = False
        if read.get('expected') and read.get('expected_at') and release_dt is not None:
            try:
                shown['expected_after_release'] = (
                    datetime.fromisoformat(read['expected_at']) >= release_dt)
            except Exception:
                pass
        event['fed_read'] = shown
    return events
