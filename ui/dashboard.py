import hmac
import json
import os
import threading
from datetime import datetime, timedelta
from functools import wraps

import pytz
from flask import (Flask, jsonify, redirect, render_template, request,
                   session, url_for)

from config import DASHBOARD_PASSWORD, SECRET_KEY, TIMEZONE
from pipelines.manual_input import manual_input_pipeline
from processors.snapshot_generator import snapshot_generator
from utils.file_lock import atomic_write_json
from utils import fed_read as fed_read_util
from utils import fed_auto
from utils.logger import pulse_logger

app = Flask(__name__, template_folder='templates')
# SECRET_KEY must be set in Railway env vars. Without it sessions reset on every restart.
app.secret_key = SECRET_KEY or os.urandom(24)
app.config['PERMANENT_SESSION_LIFETIME'] = timedelta(days=7)

_MAX_TITLE_LEN = 200
_MAX_VALUE_LEN = 50


# ---------------------------------------------------------------------------
# Auth helpers
# ---------------------------------------------------------------------------

def _is_api_request():
    return request.path.startswith('/api/')

def require_auth(f):
    @wraps(f)
    def decorated(*args, **kwargs):
        if not DASHBOARD_PASSWORD:
            return f(*args, **kwargs)
        if not session.get('authenticated'):
            if _is_api_request():
                return jsonify({'error': 'Unauthorized'}), 401
            return redirect(url_for('login', next=request.path))
        return f(*args, **kwargs)
    return decorated


# ---------------------------------------------------------------------------
# Login / logout
# ---------------------------------------------------------------------------

@app.route('/login', methods=['GET', 'POST'])
def login():
    if not DASHBOARD_PASSWORD:
        return redirect(url_for('home'))
    error = None
    if request.method == 'POST':
        submitted = request.form.get('password', '')
        if hmac.compare_digest(submitted, DASHBOARD_PASSWORD):
            session.permanent = True
            session['authenticated'] = True
            next_url = request.args.get('next', '/')
            if not next_url.startswith('/'):
                next_url = '/'
            return redirect(next_url)
        error = 'Incorrect password.'
    return render_template('login.html', error=error)

@app.route('/logout')
def logout():
    session.clear()
    return redirect(url_for('login'))


# ---------------------------------------------------------------------------
# Validation helpers
# ---------------------------------------------------------------------------

def _validate_manual_input(event_title, actual_value):
    """Return (ok, error_message). Checks type, length, and no null bytes."""
    if not isinstance(event_title, str) or not isinstance(actual_value, str):
        return False, 'event_title and actual_value must be strings'
    if not event_title or not actual_value:
        return False, 'Missing event_title or actual_value'
    if len(event_title) > _MAX_TITLE_LEN:
        return False, f'event_title exceeds {_MAX_TITLE_LEN} characters'
    if len(actual_value) > _MAX_VALUE_LEN:
        return False, f'actual_value exceeds {_MAX_VALUE_LEN} characters'
    if '\x00' in event_title or '\x00' in actual_value:
        return False, 'Null bytes not allowed'
    return True, None

def _run_partial_refresh(label):
    """Recompute bias from cached pillars and save a fresh snapshot.
    Always reads EC data from cache — callers must update the cache before
    calling if their action changed EC event data. No outbound HTTP calls.
    """
    from pipelines.institutional import institutional_pipeline
    from processors.data_formatter import data_formatter
    from processors.bias_calculator import bias_calculator
    from utils.cache import cache

    ec_cached = cache.load('economic_calendar')
    econ_data = ec_cached['data'] if ec_cached else {
        'pillar': 'economic_calendar', 'events': [], 'pillar_score': 0, 'status': 'live'
    }

    macro_cached = cache.load('macro_sentiment')
    macro_data = macro_cached['data'] if macro_cached else {}

    # Read COT from the permanent file directly — never trigger a CFTC fetch
    # during a partial refresh. fetch() can hit CFTC on Fridays and, when
    # that fails, overwrites the file with blank data, making the display
    # permanently blank until the next successful Friday fetch.
    inst_data = None
    try:
        with open(institutional_pipeline.permanent_file, 'r') as _f:
            _cot = json.load(_f)
        if _cot.get('nq_futures'):
            inst_data = _cot
            inst_data.setdefault('status', 'live')
    except Exception as _e:
        pulse_logger.log(f"⚠️ Partial refresh — could not load COT file: {_e}", level="WARNING")

    geo_cached = cache.load('geopolitical')
    geo_data = geo_cached['data'] if geo_cached else {}

    formatted_data = data_formatter.standardize({
        'macro': macro_data,
        'economic': econ_data,
        'institutional': inst_data,
        'geopolitical': geo_data,
    })

    # Derive bias_threshold from EC pipeline's weak_ec_week flag — same
    # canonical source as _get_weekly_threshold(), same pattern already used
    # in main.py's run_pulse(). Deliberately NOT reading
    # /data/prop_firm_weekly_threshold.json directly here: that file can be
    # briefly stale relative to THIS cycle's own live EC data (it's only
    # corrected once compute_prop_firm() -> _get_weekly_threshold() runs,
    # which happens after this line), whereas weak_ec_week is computed fresh,
    # in-memory, every time economic_calendar.py's fetch() runs — no caching
    # delay, so no staleness window at all.
    _ec_weak = formatted_data.get('economic', {}).get('weak_ec_week')
    if _ec_weak is True:
        bias_threshold = 0.30
    elif _ec_weak is False:
        bias_threshold = 0.33
    else:
        bias_threshold = 0.50

    bias_score = bias_calculator.compute(formatted_data, bias_threshold=bias_threshold)

    from pipelines.recommendation import prop_firm_engine
    prop_recommendation = prop_firm_engine.compute_prop_firm(
        bias_score,
        formatted_data.get('geopolitical', {}),
        formatted_data.get('macro', {}),
        formatted_data.get('economic', {}),
    )
    bias_score['recommendation_prop'] = prop_recommendation

    snapshot_generator.save(bias_score, formatted_data)
    pulse_logger.log(f"✅ {label} partial refresh complete")


# ---------------------------------------------------------------------------
# Dashboard routes
# ---------------------------------------------------------------------------

@app.route('/')
@require_auth
def home():
    latest = snapshot_generator.get_latest()
    return render_template('dashboard.html', snapshot=latest)

@app.route('/snapshot/<snapshot_id>')
@require_auth
def view_snapshot(snapshot_id):
    snapshot = snapshot_generator.load(snapshot_id)
    if not snapshot:
        return "Snapshot not found", 404
    return render_template('dashboard.html', snapshot=snapshot)


# ---------------------------------------------------------------------------
# API routes
# ---------------------------------------------------------------------------

@app.route('/api/latest')
@require_auth
def api_latest():
    latest = snapshot_generator.get_latest()
    return jsonify(latest)

@app.route('/api/call-log')
@require_auth
def api_call_log():
    """The permanent morning call log (JSON lines), for grading Pulse calls
    against the journal. Optional ?days=N keeps only the last N days."""
    path = snapshot_generator.call_log_file
    if not os.path.exists(path):
        return app.response_class('', mimetype='application/x-ndjson')
    with open(path, 'r') as f:
        lines = f.readlines()
    days = request.args.get('days', type=int)
    if days and days > 0:
        cutoff = (datetime.now(pytz.timezone(TIMEZONE)) - timedelta(days=days)).date().isoformat()
        kept = []
        for ln in lines:
            try:
                if str(json.loads(ln).get('ts', ''))[:10] >= cutoff:
                    kept.append(ln)
            except Exception:
                continue
        lines = kept
    return app.response_class(''.join(lines), mimetype='application/x-ndjson')

@app.route('/api/snapshot/<snapshot_id>')
@require_auth
def api_snapshot(snapshot_id):
    snapshot = snapshot_generator.load(snapshot_id)
    if not snapshot:
        return jsonify({'error': 'Snapshot not found'}), 404
    return jsonify(snapshot)

@app.route('/api/manual_input', methods=['POST'])
@require_auth
def manual_input():
    try:
        data = request.get_json()
        event_title = data.get('event_title')
        actual_value = data.get('actual_value')
        story_url = data.get('story_url', None)
        event_date = data.get('event_date', '')
        confidence = data.get('confidence', 0.75)
        # Rate decision events only (Federal Funds Rate — the sole entry point,
        # see pipelines/economic_calendar.py's RATE_DECISION_EVENTS). None for
        # every other event type.
        priced_action = data.get('priced_action', None)
        dots_signal = data.get('dots_signal', None)

        # FOMC Statement is informational-only — Federal Funds Rate is the
        # sole entry point for Action/Priced Action (see
        # economic_calendar.py's RATE_DECISION_EVENTS). Reject at the API
        # level too, not just the UI, so nothing can create a second,
        # duplicate signal by posting directly.
        if event_title == 'FOMC Statement':
            return jsonify({
                'error': 'FOMC Statement is informational-only — enter '
                         'Action / Priced Action on Federal Funds Rate instead.'
            }), 400

        if fed_read_util.is_fed_read_event(event_title):
            return jsonify({
                'error': f'{event_title} has no number to enter — use the '
                         'expected vs surprise read on its card instead.'
            }), 400

        ok, err = _validate_manual_input(event_title, actual_value)
        if not ok:
            return jsonify({'error': err}), 400

        success = manual_input_pipeline.save_actual(
            event_title, actual_value, story_url, event_date=event_date,
            confidence=confidence, priced_action=priced_action, dots_signal=dots_signal
        )

        if success:
            # Update the EC cache in place — no live Forex Factory fetch needed.
            try:
                from pipelines.economic_calendar import economic_calendar_pipeline
                from utils.cache import cache as _cache
                ec_cached = _cache.load('economic_calendar')
                if ec_cached:
                    ec_data = ec_cached['data']
                    matched_event = None
                    for event in ec_data.get('events', []):
                        if event.get('title') == event_title and (not event_date or event.get('event_date', '') == event_date):
                            result, market_impact, reason = economic_calendar_pipeline.get_market_implication(
                                event_title, actual_value,
                                event.get('forecast', ''), event.get('previous', ''),
                                priced_action=priced_action,
                                event_date=event.get('event_date', '')
                            )
                            event['actual'] = actual_value
                            event['result'] = result
                            event['market_impact'] = market_impact
                            event['reason'] = reason
                            event['confidence'] = confidence
                            # Re-derive the speaker from the CURRENT code, not
                            # the row's fetch-time value: a row built before a
                            # speaker fix shipped still carries the old
                            # classification ('Other'), and calculate_score
                            # reads speaker_type off the cached row. Without
                            # this, a manual save scores under the old cap
                            # until the next full fetch rebuilds the row —
                            # which is exactly the wait-until-4-PM gap this
                            # change closes. General: applies to every manual
                            # entry, not just pressers.
                            event['speaker_type'] = economic_calendar_pipeline._classify_speaker(event_title)
                            if event_title in economic_calendar_pipeline.RATE_DECISION_EVENTS:
                                event['priced_action'] = priced_action
                                event['dots_signal'] = dots_signal
                            if story_url:
                                event['story_url'] = story_url
                            matched_event = event
                            break
                    ec_data['pillar_score'] = economic_calendar_pipeline.calculate_score(ec_data['events'])
                    _cache.save('economic_calendar', ec_data)
                    # Score to the logs, not the card: the entry's effect is
                    # verifiable immediately, without a dashboard change.
                    if matched_event is not None:
                        pulse_logger.log(
                            f"📝 manual_input score | {event_title} | {event_date} | "
                            f"evt_score={matched_event.get('evt_score')} | "
                            f"pillar_score={ec_data['pillar_score']}"
                        )
            except Exception as cache_err:
                pulse_logger.log(f"⚠️ manual_input cache update failed: {cache_err}", level="WARNING")
            try:
                _run_partial_refresh(f"manual_input | {event_title}")
            except Exception as refresh_err:
                pulse_logger.log(f"⚠️ manual_input partial refresh failed: {refresh_err}", level="WARNING")

            return jsonify({'status': 'saved', 'event': event_title, 'actual': actual_value})

        return jsonify({'error': 'Failed to save'}), 500
    except Exception as e:
        return jsonify({'error': str(e)}), 500

@app.route('/api/manual_inputs')
@require_auth
def get_manual_inputs():
    inputs = manual_input_pipeline.get_inputs()
    return jsonify(inputs)

@app.route('/api/internal/manual_inputs')
def internal_manual_inputs():
    """Service-to-service read of THIS service's manual inputs, for the engine
    service to pull (each Railway service has its own /data volume). Shared-secret
    header instead of the login session; disabled (401) until PULSE_INTERNAL_TOKEN
    is set. Local file only, so a service can never pull from itself."""
    expected = os.environ.get('PULSE_INTERNAL_TOKEN', '')
    supplied = request.headers.get('X-Pulse-Token', '')
    if not expected or not hmac.compare_digest(supplied.encode(), expected.encode()):
        return jsonify({'error': 'Unauthorized'}), 401
    return jsonify(manual_input_pipeline.get_local_inputs())

@app.route('/api/reset_manual_input', methods=['POST'])
@require_auth
def reset_manual_input():
    try:
        data = request.get_json()
        event_title = data.get('event_title')
        event_date = data.get('event_date', '')
        if not isinstance(event_title, str) or not event_title:
            return jsonify({'error': 'Missing event_title'}), 400
        if len(event_title) > _MAX_TITLE_LEN or '\x00' in event_title:
            return jsonify({'error': 'Invalid event_title'}), 400
        if event_title == 'FOMC Statement':
            return jsonify({'error': 'FOMC Statement has nothing to reset — informational-only.'}), 400

        with open('/data/permanent_manual_inputs.json', 'r') as f:
            inputs = json.load(f)
        mi_key = manual_input_pipeline.make_key(event_title, event_date)
        # Remove compound key; also remove legacy title-only key if present
        changed = False
        if mi_key in inputs:
            del inputs[mi_key]
            changed = True
        if event_title in inputs:
            del inputs[event_title]
            changed = True
        if changed:
            atomic_write_json('/data/permanent_manual_inputs.json', inputs)

        # Reset the event in the EC cache in place — no live Forex Factory fetch needed.
        try:
            from pipelines.economic_calendar import economic_calendar_pipeline
            from utils.cache import cache as _cache
            ec_cached = _cache.load('economic_calendar')
            if ec_cached:
                ec_data = ec_cached['data']
                for event in ec_data.get('events', []):
                    if event.get('title') == event_title and (not event_date or event.get('event_date', '') == event_date):
                        event['actual'] = 'Pending'
                        if event.get('is_speech'):
                            event['result'] = 'speech'
                            event['market_impact'] = 'unknown'
                            event['reason'] = f"{event_title} — No data to parse. Market will reprice on tone. No trade 30 minutes before."
                        else:
                            event['result'] = 'pending'
                            event['market_impact'] = 'unknown'
                            event['reason'] = f'{event_title} not yet released'
                        event.pop('story_url', None)
                        event.pop('story_context', None)
                        event.pop('evt_score', None)
                        event.pop('confidence', None)
                        # Keep the row's speaker classification current, same
                        # reason as the save path: the next entry must score
                        # under the current code, not the row's fetch-time value.
                        event['speaker_type'] = economic_calendar_pipeline._classify_speaker(event_title)
                        break
                ec_data['pillar_score'] = economic_calendar_pipeline.calculate_score(ec_data['events'])
                _cache.save('economic_calendar', ec_data)
                pulse_logger.log(
                    f"📝 reset_manual_input | {event_title} | {event_date} | "
                    f"pillar_score={ec_data['pillar_score']}"
                )
        except Exception as cache_err:
            pulse_logger.log(f"⚠️ reset_manual_input cache update failed: {cache_err}", level="WARNING")
        try:
            _run_partial_refresh(f"reset_manual_input | {event_title}")
        except Exception as refresh_err:
            pulse_logger.log(f"⚠️ reset_manual_input partial refresh failed: {refresh_err}", level="WARNING")

        return jsonify({'status': 'reset', 'event': event_title})
    except Exception as e:
        return jsonify({'error': str(e)}), 500

def _find_cached_ec_event(ec_cached, event_title, event_date):
    for event in ((ec_cached or {}).get('data') or {}).get('events', []):
        if event.get('title') == event_title and (not event_date or event.get('event_date', '') == event_date):
            return event
    return None


@app.route('/api/previous_override', methods=['POST'])
@require_auth
def previous_override():
    """Display-only correction of an EC card's Previous (data revisions the
    feed has not picked up). Never touches Actual, Expected or any score:
    scoring reads event['previous'], which keeps the feed's value; this sets
    previous_display / previous_override only. See utils/previous_override.py.
    An empty previous_value clears the override."""
    try:
        data = request.get_json() or {}
        event_title = data.get('event_title')
        event_date = data.get('event_date', '')
        value = data.get('previous_value')
        clearing = isinstance(value, str) and value.strip() == ''
        ok, err = _validate_manual_input(event_title, 'x' if clearing else value)
        if not ok:
            return jsonify({'error': err}), 400
        if event_title == 'FOMC Statement':
            return jsonify({'error': 'FOMC Statement is informational-only.'}), 400

        from utils.cache import cache as _cache
        ec_cached = _cache.load('economic_calendar')
        match = _find_cached_ec_event(ec_cached, event_title, event_date)
        if match is None:
            return jsonify({'error': 'Event not on the current calendar'}), 404
        key_date = match.get('event_date', '')

        if clearing:
            manual_input_pipeline.drop_previous_overrides(
                [manual_input_pipeline.make_key(event_title, key_date)])
            match.pop('previous_display', None)
            match.pop('previous_override', None)
            status = 'cleared'
        else:
            value = value.strip()
            if not manual_input_pipeline.save_previous_override(
                    event_title, key_date, value, match.get('previous')):
                return jsonify({'error': 'Failed to save'}), 500
            match['previous_display'] = value
            match['previous_override'] = True
            status = 'saved'
        _cache.save('economic_calendar', ec_cached['data'])
        pulse_logger.log(
            f"📝 previous_override {status} | {event_title} | {key_date} | "
            f"feed={match.get('previous')} | shown={match.get('previous_display', match.get('previous'))} | "
            f"evt_score={match.get('evt_score')} | "
            f"pillar_score={ec_cached['data'].get('pillar_score')}"
        )
        try:
            _run_partial_refresh(f"previous_override | {event_title}")
        except Exception as refresh_err:
            pulse_logger.log(f"⚠️ previous_override partial refresh failed: {refresh_err}", level="WARNING")
        return jsonify({'status': status, 'event': event_title})
    except Exception as e:
        return jsonify({'error': str(e)}), 500


@app.route('/api/fed_read', methods=['POST'])
@require_auth
def fed_read():
    """Hand edit of the expected-vs-surprise read for a no-number Fed event
    (FOMC Meeting Minutes). Never touches actual, forecast or previous. A tag
    set here beats the automatic one and, if bullish/bearish, votes (see
    utils/fed_auto.py). All fields empty clears the read for good."""
    try:
        data = request.get_json() or {}
        event_title = data.get('event_title')
        event_date = data.get('event_date', '')
        expected = (data.get('expected') or '').strip()
        surprise = (data.get('surprise') or '').strip()
        tag = (data.get('tag') or '').strip()
        if not isinstance(event_title, str) or not fed_read_util.is_fed_read_event(event_title):
            return jsonify({'error': 'This event does not take an expected vs surprise read.'}), 400
        ok, err = fed_read_util.validate(expected, surprise, tag)
        if not ok:
            return jsonify({'error': err}), 400

        from utils.cache import cache as _cache
        ec_cached = _cache.load('economic_calendar')
        match = _find_cached_ec_event(ec_cached, event_title, event_date)
        if match is None:
            return jsonify({'error': 'Event not on the current calendar'}), 404
        key_date = match.get('event_date', '')
        key = fed_read_util.read_key(event_title, key_date)

        tz = pytz.timezone(TIMEZONE)
        now = datetime.now(tz)
        release_dt = fed_read_util.release_datetime(match.get('time_est', ''), key_date, tz)
        existing = manual_input_pipeline.get_fed_reads().get(key)
        read, lock_err = fed_read_util.apply_update(existing, expected, surprise, tag, now, release_dt)
        if lock_err:
            return jsonify({'error': lock_err}), 409
        cleared = read is None
        read = fed_auto.apply_manual(existing, read, now)
        if not manual_input_pipeline.save_fed_read(key, read):
            return jsonify({'error': 'Failed to save'}), 500

        reads = manual_input_pipeline.get_fed_reads()
        fed_read_util.merge_fed_reads(ec_cached['data'].get('events', []), reads, tz)
        before = ec_cached['data'].get('pillar_score')
        score = economic_calendar_pipeline.calculate_score(ec_cached['data'].get('events', []))
        if ec_cached['data'].get('weak_ec_week'):
            score = round(score * 0.5, 2)
        ec_cached['data']['pillar_score'] = score
        _cache.save('economic_calendar', ec_cached['data'])
        status = 'cleared' if cleared else 'saved'
        pulse_logger.log(
            f"📝 fed_read {status} | {event_title} | {key_date} | "
            f"tag={(read or {}).get('tag') or '-'} | source={(read or {}).get('tag_source') or '-'} | "
            f"pillar_score={before} -> {score}"
        )
        try:
            _run_partial_refresh(f"fed_read | {event_title}")
        except Exception as refresh_err:
            pulse_logger.log(f"⚠️ fed_read partial refresh failed: {refresh_err}", level="WARNING")
        return jsonify({'status': status, 'event': event_title})
    except Exception as e:
        return jsonify({'error': str(e)}), 500


@app.route('/api/delete_ec_event', methods=['POST'])
@require_auth
def delete_ec_event():
    try:
        from pipelines.economic_calendar import economic_calendar_pipeline
        from utils.cache import cache

        data = request.get_json()
        event_title = data.get('event_title')
        if not isinstance(event_title, str) or not event_title:
            return jsonify({'error': 'Missing event_title'}), 400
        if len(event_title) > _MAX_TITLE_LEN or '\x00' in event_title:
            return jsonify({'error': 'Invalid event_title'}), 400

        ec_cached = cache.load('economic_calendar')
        if not ec_cached:
            return jsonify({'error': 'No EC cache to modify'}), 404

        ec_data = ec_cached['data']
        event = next((e for e in ec_data.get('events', []) if e.get('title') == event_title), None)
        if not event:
            return jsonify({'error': 'Event not found'}), 404

        economic_calendar_pipeline.add_to_blocklist(event_title, event.get('time_est', ''))

        # Strip the deleted event from the cache so the bias recompute below doesn't
        # need a live Forex Factory fetch to apply the blocklist.
        ec_data['events'] = [e for e in ec_data['events'] if e.get('title') != event_title]
        ec_data['pillar_score'] = economic_calendar_pipeline.calculate_score(ec_data['events'])
        cache.save('economic_calendar', ec_data)

        try:
            _run_partial_refresh(f"delete_ec_event | {event_title}")
        except Exception as refresh_err:
            pulse_logger.log(f"⚠️ delete_ec_event partial refresh failed: {refresh_err}", level="WARNING")

        return jsonify({'status': 'deleted', 'event': event_title})
    except Exception as e:
        return jsonify({'error': str(e)}), 500

@app.route('/api/ec-blocklist', methods=['GET'])
@require_auth
def get_ec_blocklist():
    from pipelines.economic_calendar import economic_calendar_pipeline
    blocklist = economic_calendar_pipeline._load_blocklist()
    entries = {k: v for k, v in blocklist.items() if not k.startswith('__')}
    return jsonify(entries)

@app.route('/api/ec-blocklist', methods=['DELETE'])
@require_auth
def remove_ec_blocklist():
    from pipelines.economic_calendar import economic_calendar_pipeline
    data = request.get_json()
    title = data.get('title') if data else None
    if not isinstance(title, str) or not title.strip():
        return jsonify({'error': 'Missing title'}), 400
    title = title.strip()
    blocklist = economic_calendar_pipeline._load_blocklist()
    matched = [k for k in blocklist if not k.startswith('__') and k.startswith(title + '::')]
    if not matched:
        if title in blocklist and not title.startswith('__'):
            matched = [title]
    if not matched:
        return jsonify({'error': 'Title not found in EC blocklist'}), 404
    for key in matched:
        del blocklist[key]
    economic_calendar_pipeline._save_blocklist(blocklist)
    pulse_logger.log(f"🚫 EC blocklist — removed: {matched}")
    return jsonify({'status': 'removed', 'keys_removed': matched, 'blocklist': {k: v for k, v in blocklist.items() if not k.startswith('__')}})

GEO_MANUAL_BLOCKLIST_FILE = '/data/geo_manual_blocklist.json'

def _load_geo_manual_blocklist():
    try:
        if os.path.exists(GEO_MANUAL_BLOCKLIST_FILE):
            with open(GEO_MANUAL_BLOCKLIST_FILE, 'r') as f:
                raw = json.load(f)
            if isinstance(raw, list):
                return [e for e in raw if isinstance(e, dict) and e.get('title')]
    except Exception:
        pass
    return []

@app.route('/api/geo-blocklist', methods=['GET'])
@require_auth
def get_geo_blocklist():
    return jsonify(_load_geo_manual_blocklist())

def _finish_geo_blocklist_post_actions(label):
    """Runs AFTER the blocklist file write and AFTER the HTTP response has
    already been sent (called from a background thread, never inline in
    the request handler). Live reproduction (2026-09-23) found
    `from pipelines.geopolitical import geopolitical_pipeline` can stall
    ~23s in this environment when its own dependency (the sentiment-
    analysis model) fails to load — running that import, the cache sync,
    the pin-store scrub, and _run_partial_refresh() synchronously in the
    request path meant a slow/failed import could make the whole
    block/unblock request take longer than _blocklistAction()'s 15s
    client-side timeout, so the UI reported a failure even though the
    actual blocklist file write (the part that matters for correctness)
    had already succeeded before this function was ever called.

    Import-scoping note (same as the earlier fix this replaces): import
    once, bind the name (None on failure) — never inside just the first
    try block — since `from pipelines.geopolitical import
    geopolitical_pipeline` anywhere in a function makes that name
    function-local for the WHOLE function per Python's scoping rules,
    and a later block using it after a failed import would otherwise
    raise UnboundLocalError instead of a clear message.
    """
    try:
        from pipelines.geopolitical import geopolitical_pipeline
    except Exception as import_err:
        geopolitical_pipeline = None
        pulse_logger.log(f"⚠️ {label} — could not import geopolitical_pipeline: {import_err}", level="WARNING")
    # Sync the geo pillar cache — _run_partial_refresh() below reads this
    # cache raw, with no blocklist filtering of its own. Without this, the
    # freshly-(un)blocked article (and the score it contributes) stays in
    # the cache until the next scheduled fetch() cycle, up to 5 minutes
    # later, even though the blocklist file itself is already updated.
    if geopolitical_pipeline is not None:
        try:
            from utils.cache import cache as _cache
            geo_cached = _cache.load('geopolitical')
            if geo_cached:
                refreshed = geopolitical_pipeline._refresh_cached_data(geo_cached['data'])
                _cache.save('geopolitical', refreshed)
        except Exception as cache_err:
            pulse_logger.log(f"⚠️ {label} cache sync failed: {cache_err}", level="WARNING")
        # Also scrub the persisted pin store — _refresh_cached_data() above
        # only touches this cycle's cached all_items, it never looks at
        # pinned_stories.json. Without this, a blocked PINNED article stays
        # in the pin file untouched, and only gets purged whenever the next
        # genuine live fetch_news() cycle happens to run
        # load_pinned_stories() — which can be delayed indefinitely during
        # a TheNewsAPI outage stretch, since every cache-fallback cycle in
        # between skips this function entirely.
        try:
            geopolitical_pipeline.load_pinned_stories()
        except Exception as pin_err:
            pulse_logger.log(f"⚠️ {label} pin scrub failed: {pin_err}", level="WARNING")
    try:
        _run_partial_refresh(label)
    except Exception as refresh_err:
        pulse_logger.log(f"⚠️ {label} partial refresh failed: {refresh_err}", level="WARNING")


def _finish_geo_unpin_post_actions(label, headline, link):
    """Unpin's background post-action. Unpin keeps the card, so first clear
    its pin marker on the cached geo pillar (dropping an injected pin copy
    only if its own 48h clock already expired) and recompute the geo score,
    then hand off to the SAME post-action block uses
    (_finish_geo_blocklist_post_actions: cache sync, pin scrub,
    _run_partial_refresh -> fresh snapshot for /api/latest)."""
    try:
        from pipelines.geopolitical import geopolitical_pipeline as gp
        from utils.cache import cache as _cache
        key = gp._unpin_headline_key(headline)

        def _is_target(item):
            same_link = bool(link) and (item.get('link') or '').strip() == link
            return same_link or gp._unpin_headline_key(
                item.get('headline') or item.get('title') or '') == key

        geo_cached = _cache.load('geopolitical')
        data = geo_cached.get('data') if geo_cached else None
        if isinstance(data, dict):
            items = data.get('all_items', data.get('news_items', [])) or []
            kept, cleared, dropped = [], 0, 0
            for item in items:
                if _is_target(item) and (item.get('pinned') or item.get('pin_active')):
                    if item.get('pinned') and gp._pin_is_expired(item):
                        dropped += 1          # injected pin copy past its clock
                        continue
                    item['pinned'] = False
                    item['pin_active'] = False
                    cleared += 1
                kept.append(item)
            if cleared or dropped:
                flags = gp.identify_flags(kept)
                score = gp.calculate_score(kept, flags)
                data.update({'all_items': kept, 'news_items': kept[:10],
                             'active_flags': flags, 'total_items': len(kept),
                             'pillar_score': score})
                _cache.save('geopolitical', data)
                pulse_logger.log(f"📌 {label} — cache pin marker cleared={cleared} dropped_expired={dropped}, score recomputed: {score}")
    except Exception as cache_err:
        pulse_logger.log(f"⚠️ {label} cached pin-marker clear failed: {cache_err}", level="WARNING")
    _finish_geo_blocklist_post_actions(label)


@app.route('/api/geo-blocklist', methods=['POST'])
@require_auth
def add_geo_blocklist():
    data = request.get_json()
    title = data.get('title') if data else None
    if not isinstance(title, str) or not title.strip():
        return jsonify({'error': 'Missing title'}), 400
    if len(title) > _MAX_TITLE_LEN or '\x00' in title:
        return jsonify({'error': 'Invalid title'}), 400
    blocklist = _load_geo_manual_blocklist()
    title = title.strip()
    if not any(entry['title'] == title for entry in blocklist):
        blocklist.append({
            'title': title,
            'blocked_at': datetime.now(pytz.utc).isoformat()
        })
        atomic_write_json(GEO_MANUAL_BLOCKLIST_FILE, blocklist)
    pulse_logger.log(f"🚫 Geo manual blocklist — added: {title[:60]}")
    # The write above is the only part that matters for correctness, and
    # it's already durable at this point. Cache sync / pin scrub / partial
    # refresh are best-effort freshness, not correctness — self-heal on
    # the next cycle regardless — so they run in the background AFTER this
    # response goes out, not before it (see _finish_geo_blocklist_post_actions
    # for why: they can stall for many seconds on a slow/broken
    # dependency, and the frontend must see 'added' well under its own
    # 15s timeout since the file write it cares about already happened).
    threading.Thread(
        target=_finish_geo_blocklist_post_actions,
        args=(f"geo-blocklist | {title[:40]}",),
        daemon=True
    ).start()
    return jsonify({'status': 'added', 'title': title, 'blocklist': blocklist})

@app.route('/api/geo-blocklist', methods=['DELETE'])
@require_auth
def remove_geo_blocklist():
    data = request.get_json()
    title = data.get('title') if data else None
    if not isinstance(title, str) or not title.strip():
        return jsonify({'error': 'Missing title'}), 400
    blocklist = _load_geo_manual_blocklist()
    title = title.strip()
    new_blocklist = [entry for entry in blocklist if entry['title'] != title]
    if len(new_blocklist) == len(blocklist):
        return jsonify({'error': 'Title not found in blocklist'}), 404
    atomic_write_json(GEO_MANUAL_BLOCKLIST_FILE, new_blocklist)
    pulse_logger.log(f"🚫 Geo manual blocklist — removed: {title[:60]}")
    # Same reasoning as add_geo_blocklist() — keep the two symmetric, as
    # the rest of this codebase already insists they should be. The
    # original bug report that started this whole investigation was about
    # UNBLOCK hanging on exactly this same stall, so this side needs the
    # same fix at least as much as add does.
    threading.Thread(
        target=_finish_geo_blocklist_post_actions,
        args=(f"geo-unblock | {title[:40]}",),
        daemon=True
    ).start()
    return jsonify({'status': 'removed', 'title': title, 'blocklist': new_blocklist})

@app.route('/api/geo-tier-override', methods=['PATCH'])
@require_auth
def geo_tier_override():
    data = request.get_json()
    title = data.get('title') if data else None
    tier = data.get('tier') if data else None
    if not isinstance(title, str) or not title.strip():
        return jsonify({'error': 'Missing title'}), 400
    if tier not in (1, 2, 3):
        return jsonify({'error': 'tier must be 1, 2, or 3'}), 400
    cache_file = '/data/gemini_classifications.json'
    try:
        with open(cache_file, 'r') as f:
            cache = json.load(f)
    except Exception as e:
        return jsonify({'error': f'Failed to load classification cache: {e}'}), 500
    title = title.strip()
    if title not in cache:
        return jsonify({'error': 'Title not found in classification cache'}), 404
    old_tier = cache[title].get('tier')
    cache[title]['tier'] = tier
    atomic_write_json(cache_file, cache)
    pulse_logger.log(f"🧭 Geo tier override | {title[:60]} | {old_tier} → {tier}")
    return jsonify({'status': 'updated', 'title': title, 'old_tier': old_tier, 'tier': tier, 'entry': cache[title]})

@app.route('/api/geo-force-reclassify', methods=['POST'])
@require_auth
def geo_force_reclassify():
    """Manual trigger for GeopoliticalPipeline.force_reclassify() — re-runs
    the full current classification prompt against a pinned or cached
    item's STORED source text (never a live fetch of story_url) and
    applies the direction-dependent clock/anchor rule. No automatic/
    scheduled version — this route is the only trigger surface."""
    data = request.get_json()
    headline = data.get('headline') if data else None
    if not isinstance(headline, str) or not headline.strip():
        return jsonify({'error': 'Missing headline'}), 400
    from pipelines.geopolitical import geopolitical_pipeline
    result = geopolitical_pipeline.force_reclassify(headline.strip())
    if not result.get('ok'):
        return jsonify({'error': result.get('error', 'Reclassification failed')}), 400
    return jsonify(result)

@app.route('/api/geo-unpin', methods=['POST'])
@require_auth
def geo_unpin():
    """Manual trigger for GeopoliticalPipeline.unpin_story() — removes the
    pin from a pinned story WITHOUT blocking or deleting the article.
    The article stays in the classification cache and lives out its normal
    24h/48h clock. No automatic/scheduled version — this route is the only
    trigger surface."""
    data = request.get_json(silent=True)
    data = data if isinstance(data, dict) else {}
    # The dashboard's shared _blocklistAction() helper sends {title: ...};
    # accept `headline` first, then `title`, so either caller shape works.
    headline = data.get('headline')
    if not isinstance(headline, str) or not headline.strip():
        headline = data.get('title')
    link = data.get('link')
    link = link.strip() if isinstance(link, str) else ''
    if not isinstance(headline, str) or not headline.strip():
        return jsonify({'error': 'Missing headline'}), 400
    from pipelines.geopolitical import geopolitical_pipeline
    result = geopolitical_pipeline.unpin_story(headline.strip(), link=link)
    if not result.get('ok'):
        return jsonify({'error': result.get('error', 'Unpin failed')}), 400
    # _blocklistAction() only accepts status 'added'/'removed' as success.
    result['status'] = 'removed'
    # Same post-response background refresh block gets (reuses its function).
    threading.Thread(
        target=_finish_geo_unpin_post_actions,
        args=(f"geo-unpin | {result.get('headline', headline)[:40]}",
              result.get('headline', headline), link),
        daemon=True
    ).start()
    return jsonify(result)

@app.route('/api/macro/manual_pull', methods=['POST'])
@require_auth
def macro_manual_pull():
    """Manual trigger for MacroSentimentPipeline.run_manual_pull() — a live
    yfinance VIX/VXN pull outside the scheduled 09:40/09:45/09:55/10:30 ET
    slots. The value is stored under a separate session key the schedule
    never touches, so the scheduled pulls keep working exactly as before.
    On success the macro pillar is recomputed immediately (same shared
    path as the scheduled run) so the dashboard reflects the pull without
    waiting for the next 5-minute cycle. No automatic/scheduled version —
    this route is the only trigger surface."""
    from pipelines.macro_sentiment import macro_sentiment_pipeline
    from processors.pulse_refresh import refresh_macro_now
    result = macro_sentiment_pipeline.run_manual_pull()
    if not result.get('ok'):
        return jsonify({'error': result.get('error', 'Manual pull failed')}), 400
    snapshot_id, bias_score = refresh_macro_now()
    if snapshot_id:
        result['snapshot_id'] = snapshot_id
        result['bias'] = bias_score.get('bias')
        result['confidence'] = bias_score.get('confidence')
    else:
        result['refresh_warning'] = 'Pull stored, but immediate recompute unavailable — next 5-minute cycle will pick it up'
    return jsonify(result)

@app.route('/calendar')
@require_auth
def calendar_page():
    """Day Probability Calendar — ratings and reasons ONLY (no bias, no
    confidence, no pillar data, by design). This page intentionally carries
    none of the dashboard's lockdown code, so it stays reachable while the
    dashboard is locked."""
    from pipelines.probability_calendar import probability_calendar
    cal = None
    try:
        cal = probability_calendar.fetch()
    except Exception as e:
        pulse_logger.log(f"⚠️ Probability calendar failed: {e}", level="WARNING")
    return render_template('calendar.html', cal=cal)

@app.route('/api/calendar')
@require_auth
def api_calendar():
    from pipelines.probability_calendar import probability_calendar
    try:
        return jsonify(probability_calendar.fetch())
    except Exception as e:
        return jsonify({'error': str(e)}), 500

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=8080, debug=False)
