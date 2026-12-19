"""Morning call log: one line per snapshot on weekdays 8:00-11:00 AM ET,
nothing outside it, and a failed append never breaks the snapshot. Runs
with no installed deps and a temp dir in place of /data (stubs only)."""
import importlib.util, json, pathlib, sys, tempfile, types
from datetime import datetime
from zoneinfo import ZoneInfo

ROOT = pathlib.Path(__file__).resolve().parents[1]
ET = ZoneInfo("America/New_York")

pytz = types.ModuleType('pytz'); pytz.timezone = ZoneInfo
config = types.ModuleType('config'); config.TIMEZONE = "US/Eastern"
logger = types.ModuleType('utils.logger')
logs = []
logger.pulse_logger = types.SimpleNamespace(log=lambda m, **k: logs.append(m))
fl = types.ModuleType('utils.file_lock')
def atomic_write_json(path, data, indent=2):
    pathlib.Path(path).write_text(json.dumps(data))
fl.atomic_write_json = atomic_write_json
for name, mod in {'pytz': pytz, 'config': config, 'utils.logger': logger,
                  'utils.file_lock': fl}.items():
    sys.modules[name] = mod

spec = importlib.util.spec_from_file_location('sg', ROOT / 'processors/snapshot_generator.py')
sg = importlib.util.module_from_spec(spec); spec.loader.exec_module(sg)

tmp = pathlib.Path(tempfile.mkdtemp())
log_file = tmp / 'pulse_call_log.jsonl'
gen = sg.SnapshotGenerator(snapshot_dir=str(tmp / 'snapshots'), call_log_file=str(log_file))

bias = {'bias': 'Bearish', 'final_score': -0.731, 'confidence': 59,
        'confidence_label': 'Low Conviction', 'agreement_pct': 0.6, 'active_pillars': 3,
        'directive': 'weak edge',
        'recommendation_prop': {'bias_threshold': 0.33, 'quiet_week': False, 'ec_weight': 30,
                                'label': 'Prop Firm — Bearish, weak edge'},
        'pillar_contributions': {
            'economic_calendar': {'raw_score': 0.0, 'status': 'live', 'base_weight': 30,
                                  'weight': 30, 'contribution': 0.0, 'silent': False},
            'institutional': {'raw_score': 0.6, 'status': 'live', 'base_weight': 12, 'weight': 12,
                              'contribution': 0.0, 'silent': False, 'override_excluded': True}}}
formatted = {'economic': {'weak_ec_week': False, 'red_folder_days': 2}}

fail = 0
def check(name, cond):
    global fail
    fail += not cond
    print(('PASS' if cond else 'FAIL'), name)

def save_at(dt):
    class FakeDT(datetime):
        @classmethod
        def now(cls, tz=None):
            return dt
    sg.datetime = FakeDT
    return gen.save(bias, formatted)

def lines():
    return log_file.read_text().splitlines() if log_file.exists() else []

save_at(datetime(2026, 12, 14, 7, 59, tzinfo=ET))   # Mon 7:59, before window
check('nothing logged before 8:00', len(lines()) == 0)
sid = save_at(datetime(2026, 12, 14, 9, 24, tzinfo=ET))   # Mon 9:24, in window
check('one line at 9:24', len(lines()) == 1)
e = json.loads(lines()[0])
check('line has the call', e['bias'] == 'Bearish' and e['confidence'] == 59 and e['final_score'] == -0.731)
check('line has the snapshot id', e['snapshot_id'] == sid)
check('line has pillar inputs', e['pillars']['economic_calendar']['score'] == 0.0
      and e['pillars']['institutional']['override_excluded'] is True)
check('line has week settings', e['bias_threshold'] == 0.33 and e['ec_weight'] == 30
      and e['red_folder_days'] == 2)
save_at(datetime(2026, 12, 14, 11, 0, tzinfo=ET))   # Mon 11:00, window closed
check('nothing logged at 11:00', len(lines()) == 1)
save_at(datetime(2026, 12, 19, 9, 30, tzinfo=ET))   # Saturday
check('nothing logged on a weekend', len(lines()) == 1)
save_at(datetime(2026, 12, 15, 10, 59, tzinfo=ET))  # Tue 10:59
check('appends, never rewrites', len(lines()) == 2)

gen.call_log_file = str(tmp / 'missing_dir' / 'x.jsonl')
try:
    sid2 = save_at(datetime(2026, 12, 15, 9, 0, tzinfo=ET))
    ok = bool(sid2) and any('Call log append failed' in m for m in logs)
except Exception:
    ok = False
check('failed append does not break the snapshot', ok)

print('FAILED' if fail else 'ALL PASS')
sys.exit(1 if fail else 0)
