import json
import os
import time
from datetime import datetime
import pytz
import requests
from config import TIMEZONE
from utils.file_lock import atomic_write_json
from utils.retry import fetch_with_retry
from utils.logger import pulse_logger
from utils.error_handler import error_handler
from bs4 import BeautifulSoup

class ManualInputPipeline:
    def __init__(self):
        self.timezone = pytz.timezone(TIMEZONE)
        self.cache_key = "manual_inputs"
        self.permanent_file = "/data/permanent_manual_inputs.json"
        self.headers = {'User-Agent': 'Mozilla/5.0'}
        # Engine-side pull state (see _pull_remote). Each Railway service has
        # its own /data volume, so entries saved on the dashboard (web) service
        # never reach the engine's file. The engine pulls them instead.
        self._remote_cache = None
        self._remote_checked_at = 0.0
        self._REMOTE_TTL = 30  # seconds between pulls, success or failure

    @staticmethod
    def make_key(title, event_date=''):
        if event_date:
            return f"{title}::{event_date}"
        return title

    def save_actual(self, event_title, actual_value, story_url=None, event_date='',
                     confidence=0.75, priced_action=None, dots_signal=None):
        try:
            story_context = None
            if story_url:
                story_context = self.fetch_story_context(story_url)

            try:
                with open(self.permanent_file, 'r') as f:
                    inputs = json.load(f)
            except (FileNotFoundError, json.JSONDecodeError):
                inputs = {}

            key = self.make_key(event_title, event_date)
            inputs[key] = {
                'actual': actual_value,
                'story_url': story_url,
                'story_context': story_context,
                'confidence': confidence,
                # Rate decision events only (Federal Funds Rate / FOMC Statement):
                # priced_action is the market-implied Action the morning of the
                # meeting (Hold/+25/+50/-25), watcher-entered from the public CME
                # FedWatch page — no free programmatic feed exists (see feasibility
                # check). dots_signal is an optional, separate, capped SEP/dots
                # override (±0.35–0.55) — a manual judgment call, never merged into
                # the rate-decision score itself. Both None for every other event.
                'priced_action': priced_action,
                'dots_signal': dots_signal,
                'timestamp': datetime.now(self.timezone).isoformat()
            }

            atomic_write_json(self.permanent_file, inputs)

            pulse_logger.log(f"✓ Manual input saved permanently | {key}: {actual_value}")
            return True
        except Exception as e:
            error_handler.handle(e, "Manual Input")
            return False

    def fetch_story_context(self, url):
        try:
            response = fetch_with_retry(url, headers=self.headers, timeout=10)
            soup = BeautifulSoup(response.content, 'html.parser')
            paragraphs = soup.find_all('p')
            text = ' '.join([p.get_text(strip=True) for p in paragraphs[:5]])
            return text[:500] if text else None
        except Exception as e:
            error_handler.handle(e, "Story Context Fetcher")
            return None

    def _load_local(self):
        """Return (inputs, error). Local file only."""
        try:
            with open(self.permanent_file, 'r') as f:
                return json.load(f), None
        except Exception as e:
            return {}, e

    def get_local_inputs(self):
        """This service's own file, no remote pull. Served by the internal
        route so the web service never pulls from itself."""
        return self._load_local()[0]

    def _pull_remote(self):
        """Pull the dashboard service's manual inputs over HTTP.

        Active only when MANUAL_INPUTS_SOURCE_URL and PULSE_INTERNAL_TOKEN are
        both set (engine service). Unset anywhere else, so behaviour is
        unchanged until both are configured. Returns the remote dict, the last
        good copy if this pull fails, or None if nothing has ever been pulled.
        """
        base = os.environ.get('MANUAL_INPUTS_SOURCE_URL', '').strip().rstrip('/')
        token = os.environ.get('PULSE_INTERNAL_TOKEN', '')
        if not base or not token:
            return None
        now = time.time()
        if now - self._remote_checked_at < self._REMOTE_TTL:
            return self._remote_cache
        self._remote_checked_at = now
        try:
            resp = requests.get(
                f"{base}/api/internal/manual_inputs",
                headers={'X-Pulse-Token': token},
                timeout=5,
            )
            resp.raise_for_status()
            data = resp.json()
            if not isinstance(data, dict):
                raise ValueError("manual inputs response is not an object")
            if data != self._remote_cache:
                pulse_logger.log(f"📥 Manual inputs pulled from dashboard service | {len(data)} entries")
            self._remote_cache = data
        except Exception as e:
            held = 'holding last good copy' if self._remote_cache is not None else 'no copy yet'
            pulse_logger.log(f"⚠️ Manual inputs pull failed ({held}): {type(e).__name__}", level="WARNING")
        return self._remote_cache

    def get_inputs(self):
        local, local_err = self._load_local()
        remote = self._pull_remote()
        if remote is None:
            if local_err is not None:
                pulse_logger.log(f"⚠️ Failed to load manual inputs file: {local_err}", level="WARNING")
            return local
        # Dashboard entries win on the same key; engine-local entries
        # (auto-detected speech tags) are kept alongside them.
        merged = dict(local)
        merged.update(remote)
        return merged

    def clear_old_inputs(self):
        try:
            with open(self.permanent_file, 'r') as f:
                inputs = json.load(f)
            now = datetime.now(self.timezone)
            fresh = {}
            for title, data in inputs.items():
                try:
                    ts = datetime.fromisoformat(data['timestamp'])
                    if ts.tzinfo is None:
                        ts = self.timezone.localize(ts)
                    if (now - ts).total_seconds() < 604800:
                        fresh[title] = data
                except Exception as e:
                    pulse_logger.log(f"⚠️ Failed to parse timestamp for manual input '{title}': {e}", level="WARNING")
            atomic_write_json(self.permanent_file, fresh)
        except Exception as e:
            error_handler.handle(e, "Manual Input Cleanup")

manual_input_pipeline = ManualInputPipeline()
