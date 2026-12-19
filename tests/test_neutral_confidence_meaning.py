"""A Neutral read has no directional call: its confidence label says so,
and it never counts as crossing the calendar's 55% gate. Bias, score and
the confidence number itself are unchanged. Runs with no installed deps
and no /data access (stubs only)."""
import importlib.util, pathlib, re, sys, types
from zoneinfo import ZoneInfo

ROOT = pathlib.Path(__file__).resolve().parents[1]

# --- stubs ---------------------------------------------------------------
pytz = types.ModuleType('pytz'); pytz.timezone = ZoneInfo
config = types.ModuleType('config')
config.PILLAR_WEIGHTS = {"economic_calendar": 30, "geopolitical": 25,
                         "institutional": 12, "macro_sentiment": 20}
config.COT_SCORE_CAP = 0.6; config.TIMEZONE = "US/Eastern"
logger = types.ModuleType('utils.logger')
logger.pulse_logger = types.SimpleNamespace(log=lambda *a, **k: None)
inst = types.ModuleType('pipelines.institutional')
inst.institutional_pipeline = types.SimpleNamespace(_cache_confirmed_newest=lambda d, n: True)
for name, mod in {'pytz': pytz, 'config': config, 'utils.logger': logger,
                  'pipelines.institutional': inst}.items():
    sys.modules[name] = mod

spec = importlib.util.spec_from_file_location('bc', ROOT / 'processors/bias_calculator.py')
bc = importlib.util.module_from_spec(spec); spec.loader.exec_module(bc)
calc = bc.BiasCalculator()

def pillars(ec, geo, inst_s, macro):
    return {'economic': {'pillar_score': ec, 'status': 'live'},
            'geopolitical': {'pillar_score': geo, 'status': 'live'},
            'institutional': {'pillar_score': inst_s, 'status': 'live'},
            'macro': {'pillar_score': macro, 'status': 'live'}}

fail = 0
def check(name, cond):
    global fail
    fail += not cond
    print(('PASS' if cond else 'FAIL'), name)

# 1. All pillars neutral: high agreement on Neutral, but no call.
r = calc.compute(pillars(0.0, 0.0, 0.0, 0.0), bias_threshold=0.33)
check('all-neutral bias is Neutral', r['bias'] == 'Neutral')
check('all-neutral confidence number unchanged (>=55, agreement only)', r['confidence'] >= 55)
check('all-neutral label is No Directional Call', r['confidence_label'] == 'No Directional Call')

# 2. Dec 18 shape: EC 0, Geo 0, COT +1.0 (capped), Macro -0.83 -> Neutral.
r = calc.compute(pillars(0.0, 0.0, 1.0, -0.83), bias_threshold=0.33)
check('Dec 18 shape stays Neutral', r['bias'] == 'Neutral')
check('Dec 18 shape label is No Directional Call', r['confidence_label'] == 'No Directional Call')

# 3. Directional call keeps its normal label.
r = calc.compute(pillars(0.0, -1.53, 1.0, -0.83), bias_threshold=0.33)
check('Dec 14 shape is Bearish', r['bias'] == 'Bearish')
check('Dec 14 shape label unchanged', r['confidence_label'] in
      ('Low Conviction', 'Moderate Confidence', 'High Confidence'))

# --- calendar gate (method source only, no pipeline imports) -------------
src = (ROOT / 'pipelines/probability_calendar.py').read_text()
meth = re.search(r"    def _pulse_confidence\(self\):.*?(?=\n    def )", src, re.S).group(0)
ns = {}
exec("class C:\n" + meth, ns)
snapmod = types.ModuleType('processors.snapshot_generator')
sys.modules['processors.snapshot_generator'] = snapmod
def gate(bias_dict):
    snapmod.snapshot_generator = types.SimpleNamespace(
        get_latest=lambda: {'bias': bias_dict} if bias_dict is not None else None)
    return ns['C']()._pulse_confidence()

check('Neutral 57% counts as under the gate', gate({'bias': 'Neutral', 'confidence': 57}) == 0)
check('Bearish 59% passes through', gate({'bias': 'Bearish', 'confidence': 59}) == 59)
check('Bullish 70% passes through', gate({'bias': 'Bullish', 'confidence': 70}) == 70)
check('no snapshot is None', gate(None) is None)
check('missing confidence is None', gate({'bias': 'Neutral'}) is None)

print('FAILED' if fail else 'ALL PASS')
sys.exit(1 if fail else 0)
