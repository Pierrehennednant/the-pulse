import json
import os
import uuid
from utils.file_lock import atomic_write_json
from datetime import datetime
import pytz
from config import TIMEZONE
from utils.logger import pulse_logger

# Permanent record of the morning calls, weekdays 8:00-11:00 AM ET. A line
# is written for the first snapshot of the morning, then only when the call
# or any of its inputs changes (bias, score, confidence, threshold, EC
# weight, or any pillar's score, status, weight or override flag). What the
# Pulse said at any minute is the last line at or before that minute.
# Append-only, never pruned (~1 KB a line, a handful of lines a day), so
# Pulse calls can be graded later against what the market did. Snapshots
# themselves keep only the last 50 (~4 hours).
CALL_LOG_FILE = '/data/pulse_call_log.jsonl'
CALL_LOG_START_HOUR = 8    # ET, inclusive
CALL_LOG_END_HOUR = 11     # ET, exclusive


class SnapshotGenerator:
    def __init__(self, snapshot_dir="/data/snapshots", call_log_file=CALL_LOG_FILE):
        self.snapshot_dir = snapshot_dir
        self.call_log_file = call_log_file
        self._last_call = None   # (date ISO, signature) of the last line written
        self.timezone = pytz.timezone(TIMEZONE)

    def _in_call_log_window(self, now):
        return now.weekday() < 5 and CALL_LOG_START_HOUR <= now.hour < CALL_LOG_END_HOUR

    def _call_log_entry(self, snapshot_id, now, bias_score, formatted_data):
        """What the Pulse said, and every input that made it, for one
        snapshot. Read-only over bias_score/formatted_data."""
        bias_score = bias_score or {}
        rec = bias_score.get('recommendation_prop') or {}
        econ = (formatted_data or {}).get('economic') or {}
        pillars = {}
        for key, c in (bias_score.get('pillar_contributions') or {}).items():
            pillars[key] = {
                'score': c.get('raw_score'),
                'status': c.get('status'),
                'base_weight': c.get('base_weight'),
                'weight': c.get('weight'),
                'contribution': c.get('contribution'),
                'silent': c.get('silent'),
                'override_excluded': c.get('override_excluded', False),
            }
        return {
            'ts': now.isoformat(),
            'snapshot_id': snapshot_id,
            'bias': bias_score.get('bias'),
            'final_score': bias_score.get('final_score'),
            'confidence': bias_score.get('confidence'),
            'confidence_label': bias_score.get('confidence_label'),
            'agreement_pct': bias_score.get('agreement_pct'),
            'active_pillars': bias_score.get('active_pillars'),
            'directive': bias_score.get('directive'),
            'bias_threshold': rec.get('bias_threshold'),
            'quiet_week': rec.get('quiet_week'),
            'ec_weight': rec.get('ec_weight'),
            'prop_label': rec.get('label'),
            'weak_ec_week': econ.get('weak_ec_week'),
            'red_folder_days': econ.get('red_folder_days'),
            'pillars': pillars,
        }

    @staticmethod
    def _call_signature(entry):
        """Everything that defines the call, without time or snapshot id.
        Two snapshots with the same signature said the same thing."""
        keys = ('bias', 'final_score', 'confidence', 'agreement_pct',
                'active_pillars', 'bias_threshold', 'ec_weight', 'pillars')
        return json.dumps({k: entry.get(k) for k in keys}, sort_keys=True, default=str)

    def _load_last_call(self):
        """(date ISO, signature) of the file's last line, so a restart
        doesn't write a duplicate. None if the file is missing or empty."""
        try:
            with open(self.call_log_file, 'rb') as f:
                f.seek(0, os.SEEK_END)
                size = f.tell()
                f.seek(max(0, size - 8192))
                tail = f.read().decode('utf-8', errors='ignore')
            lines = [ln for ln in tail.splitlines() if ln.strip()]
            if not lines:
                return None
            last = json.loads(lines[-1])
            return (str(last.get('ts', ''))[:10], self._call_signature(last))
        except Exception:
            return None

    def _append_call_log(self, snapshot_id, now, bias_score, formatted_data):
        """Append a line in the morning window: the first snapshot of the
        day, then only when the call changes. Never raises: a failed append
        must not cost the snapshot or the refresh."""
        if not self._in_call_log_window(now):
            return
        try:
            entry = self._call_log_entry(snapshot_id, now, bias_score, formatted_data)
            today = now.date().isoformat()
            sig = self._call_signature(entry)
            if self._last_call is None:
                self._last_call = self._load_last_call()
            if self._last_call is not None and self._last_call[0] == today:
                if self._last_call[1] == sig:
                    return
                entry['reason'] = 'changed'
            else:
                entry['reason'] = 'first_of_day'
            with open(self.call_log_file, 'a') as f:
                f.write(json.dumps(entry, default=str) + '\n')
            self._last_call = (today, sig)
        except Exception as e:
            pulse_logger.log(f"⚠️ Call log append failed: {e}", level="WARNING")

    def _ensure_exists(self):
        os.makedirs(self.snapshot_dir, exist_ok=True)
        os.makedirs(os.path.join(self.snapshot_dir, "daily"), exist_ok=True)

    def generate_id(self):
        return str(uuid.uuid4())

    def save(self, bias_score, formatted_data):
        self._ensure_exists()
        now = datetime.now(self.timezone)
        timestamp = now.isoformat()
        snapshot_id = self.generate_id()
        weekly = {}
        try:
            with open('/data/permanent_weekly_summary.json', 'r') as f:
                weekly = json.load(f)
        except Exception as e:
            pulse_logger.log(f"⚠️ Failed to load weekly summary for snapshot: {e}", level="WARNING")
        snapshot = {
            'id': snapshot_id,
            'timestamp': timestamp,
            'bias': bias_score,
            'pillars': formatted_data,
            'weekly_summary': weekly or None
        }
        snapshot_file = os.path.join(self.snapshot_dir, f"snapshot_{snapshot_id}.json")
        atomic_write_json(snapshot_file, snapshot)
        pulse_logger.log(f"📸 Snapshot saved | ID: {snapshot_id}")
        self._append_call_log(snapshot_id, now, bias_score, formatted_data)

        # Keep only last 50 snapshots
        if not os.path.exists(self.snapshot_dir):
            return snapshot_id
        all_snapshots = sorted(
            [f for f in os.listdir(self.snapshot_dir)
             if os.path.isfile(os.path.join(self.snapshot_dir, f))],
            key=lambda f: os.path.getmtime(os.path.join(self.snapshot_dir, f)),
            reverse=True
        )
        if len(all_snapshots) > 50:
            for old_file in all_snapshots[50:]:
                try:
                    os.remove(os.path.join(self.snapshot_dir, old_file))
                except Exception as e:
                    pulse_logger.log(f"⚠️ Failed to remove old snapshot {old_file}: {e}", level="WARNING")

        return snapshot_id

    def save_daily(self, bias_score, formatted_data):
        self._ensure_exists()
        daily_dir = os.path.join(self.snapshot_dir, "daily")
        timestamp = datetime.now(self.timezone).isoformat()
        snapshot_id = self.generate_id()
        weekly = {}
        try:
            with open('/data/permanent_weekly_summary.json', 'r') as f:
                weekly = json.load(f)
        except Exception as e:
            pulse_logger.log(f"⚠️ Failed to load weekly summary for daily snapshot: {e}", level="WARNING")
        snapshot = {
            'id': snapshot_id,
            'timestamp': timestamp,
            'bias': bias_score,
            'pillars': formatted_data,
            'weekly_summary': weekly or None
        }
        snapshot_file = os.path.join(daily_dir, f"snapshot_{snapshot_id}.json")
        atomic_write_json(snapshot_file, snapshot)

        # Keep only last 10 daily snapshots
        all_snapshots = sorted(
            os.listdir(daily_dir),
            key=lambda f: os.path.getmtime(os.path.join(daily_dir, f)),
            reverse=True
        )
        if len(all_snapshots) > 10:
            for old_file in all_snapshots[10:]:
                try:
                    os.remove(os.path.join(daily_dir, old_file))
                except Exception as e:
                    pulse_logger.log(f"⚠️ Failed to remove old daily snapshot {old_file}: {e}", level="WARNING")

        return snapshot_id

    def has_daily_for_today(self):
        """Return True if a daily snapshot already exists for today in EST."""
        daily_dir = os.path.join(self.snapshot_dir, "daily")
        if not os.path.exists(daily_dir):
            return False
        today_str = datetime.now(self.timezone).strftime('%Y-%m-%d')
        for f in os.listdir(daily_dir):
            if not f.endswith('.json'):
                continue
            try:
                with open(os.path.join(daily_dir, f), 'r') as fp:
                    snap = json.load(fp)
                ts = snap.get('timestamp', '')
                if not ts:
                    continue
                dt = datetime.fromisoformat(ts)
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=pytz.utc)
                if dt.astimezone(self.timezone).strftime('%Y-%m-%d') == today_str:
                    return True
            except Exception:
                continue
        return False

    def load(self, snapshot_id):
        snapshot_file = os.path.join(self.snapshot_dir, f"snapshot_{snapshot_id}.json")
        if os.path.exists(snapshot_file):
            with open(snapshot_file, 'r') as f:
                return json.load(f)
        return None

    def get_latest(self):
        if not os.path.exists(self.snapshot_dir):
            return None
        files = sorted(
            [f for f in os.listdir(self.snapshot_dir)
             if os.path.isfile(os.path.join(self.snapshot_dir, f))],
            key=lambda f: os.path.getmtime(os.path.join(self.snapshot_dir, f)),
            reverse=True
        )
        if files:
            try:
                with open(os.path.join(self.snapshot_dir, files[0]), 'r') as f:
                    return json.load(f)
            except Exception as e:
                pulse_logger.log(f"⚠️ Failed to load latest snapshot: {e}", level="WARNING")
                return None
        return None

snapshot_generator = SnapshotGenerator()
