"""Morning call log: weekdays 8:00-11:00 AM ET only; the first snapshot of
the morning, then a line only when the call changes; no duplicate after a
restart; a failed append never breaks the snapshot. Runs with no installed
deps and a temp dir in place of /data (stubs only)."""
import copy, importlib.util, json, pathlib, sys, tempfile, types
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

def save_at(dt, b=None, g=None):
    class FakeDT(datetime):
        @classmethod
        def now(cls, tz=None):
            return dt
    sg.datetime = FakeDT
    return (g or gen).save(b or bias, formatted)

def lines():
    return log_file.read_text().splitlines() if log_file.exists() else []

save_at(datetime(2026, 12, 14, 7, 59, tzinfo=ET))   # Mon 7:59, before window
check('nothing logged before 8:00', len(lines()) == 0)
sid = save_at(datetime(2026, 12, 14, 9, 24, tzinfo=ET))   # Mon 9:24, first of day
check('one line at 9:24', len(lines()) == 1)
e = json.loads(lines()[0])
check('first line marked first_of_day', e['reason'] == 'first_of_day')
check('line has the call', e['bias'] == 'Bearish' and e['confidence'] == 59 and e['final_score'] == -0.731)
check('line has the snapshot id', e['snapshot_id'] == sid)
check('line has pillar inputs', e['pillars']['economic_calendar']['score'] == 0.0
      and e['pillars']['institutional']['override_excluded'] is True)
check('line has week settings', e['bias_threshold'] == 0.33 and e['ec_weight'] == 30
      and e['red_folder_days'] == 2)

save_at(datetime(2026, 12, 14, 9, 29, tzinfo=ET))   # same call 5 min later
check('unchanged call writes nothing', len(lines()) == 1)

b2 = copy.deepcopy(bias); b2['confidence'] = 56
save_at(datetime(2026, 12, 14, 9, 34, tzinfo=ET), b2)
check('changed confidence writes a line', len(lines()) == 2
      and json.loads(lines()[-1])['reason'] == 'changed')

b3 = copy.deepcopy(b2); b3['pillar_contributions']['economic_calendar']['status'] = 'stale'
save_at(datetime(2026, 12, 14, 9, 39, tzinfo=ET), b3)
check('changed pillar status writes a line', len(lines()) == 3)

save_at(datetime(2026, 12, 14, 11, 0, tzinfo=ET), b2)   # Mon 11:00, window closed
check('nothing logged at 11:00', len(lines()) == 3)
save_at(datetime(2026, 12, 19, 9, 30, tzinfo=ET), b2)   # Saturday
check('nothing logged on a weekend', len(lines()) == 3)

save_at(datetime(2026, 12, 15, 8, 0, tzinfo=ET), b3)    # Tue, same call as Mon close
check('new day always writes its first line', len(lines()) == 4
      and json.loads(lines()[-1])['reason'] == 'first_of_day')

gen2 = sg.SnapshotGenerator(snapshot_dir=str(tmp / 'snapshots'), call_log_file=str(log_file))
save_at(datetime(2026, 12, 15, 8, 5, tzinfo=ET), b3, gen2)   # restart, same call
check('restart does not duplicate the last line', len(lines()) == 4)

gen.call_log_file = str(tmp / 'missing_dir' / 'x.jsonl')
gen._last_call = None
try:
    sid2 = save_at(datetime(2026, 12, 16, 9, 0, tzinfo=ET))
    ok = bool(sid2) and any('Call log append failed' in m for m in logs)
except Exception:
    ok = False
check('failed append does not break the snapshot', ok)

print('FAILED' if fail else 'ALL PASS')
sys.exit(1 if fail else 0)
