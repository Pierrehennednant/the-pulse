"""Short Haiku calls run with thinking off; a changed headline is never handed
to the duplicate check. Stubbed client: proves the request and the guard, not
what Haiku answers. No /data, no network."""
import os, sys, tempfile, pathlib
from types import SimpleNamespace as NS
os.chdir(tempfile.mkdtemp())
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
import pipelines.geopolitical as g

LOGGED = []
g.pulse_logger.log = lambda m, *a, **k: LOGGED.append(m)
fail = 0
def check(name, ok):
    global fail; fail += not ok; print('PASS' if ok else 'FAIL', name)

CALLS = []
def client(reply):
    def create(**kw):
        CALLS.append(kw)
        return NS(content=[NS(type='text', text=reply)] if reply else [], stop_reason='end_turn' if reply else 'max_tokens')
    return NS(messages=NS(create=create))

P = g.GeopoliticalPipeline.__new__(g.GeopoliticalPipeline)
P.anthropic_client = client('SAME')
check('is_same_story reads SAME', P.is_same_story('a', 'b') is True)
check('is_same_story: thinking off', CALLS[-1]['thinking'] == {'type': 'disabled'})
P.anthropic_client = client('UNCHANGED')
P.has_outcome_diverged('x', '', 'y', '')
check('divergence check: thinking off', CALLS[-1]['thinking'] == {'type': 'disabled'})
P.anthropic_client = client('')
check('empty reply is DIFFERENT', P.is_same_story('a', 'b') is False)
check('empty reply is logged', any('unreadable reply' in m and 'max_tokens' in m for m in LOGGED))

CHANGED = (
    ("In a reversal, Trump says he will not sign export control bill", "Trump says he'll sign bill restricting chip exports to China"),
    ("Trump says he won\u2019t sign AI chip export bill", "Trump says he'll sign bill restricting chip exports to China"),
    ("U.S. lifts sanctions on Russian oil", "U.S. imposes sanctions on Russian oil"),
    ("Trump suspends tariffs on China", "Trump imposes tariffs on China"),
    ("Israel and Hamas ceasefire collapses", "Israel and Hamas agree to ceasefire"),
    ("U.S. launches second wave of strikes on Cuba", "U.S. launches military strike on Cuba"),
    ("Cuba retaliates after U.S. strike", "U.S. launches military strike on Cuba"),
)
SAME_STORY = (
    ("Trump extends China trade truce by 6 months as he weighs chip export curbs",
     "U.S. and China extend trade truce by 6 months"),
    ("Russia resumes strikes on Ukraine as holiday truce ends",
     "Russia launches new attack on Ukraine as Christmas ceasefire expires"),
    ("U.S. strikes Cuban drone and missile sites, Trump says", "U.S. launches military strike on Cuba"),
    ("Trump says he will sign chips export control bill", "Trump tells NBC News he won't veto chip export controls bill"),
    ("Trump says he won't sign chip export bill", "In a reversal, Trump says he will not sign export control bill"),
    ("Russia launches fresh strikes on Ukraine after Christmas ceasefire", "Russia launches new attack on Ukraine as Christmas ceasefire"),
    ("Trump extends China trade truce by 6 months", "U.S. and China extend trade truce by 6 months"),
    ("U.S. strikes Cuba, says no further strikes planned", "U.S. launches military strike on Cuba"),
)
P.anthropic_client = client('SAME')
for a, b in CHANGED:
    n = len(CALLS)
    check(f'not merged: {a!r}', P._find_same_story(a, '', [(b, {})]) is None and len(CALLS) == n)
for a, b in SAME_STORY:
    check(f'still asked: {a!r}', P._find_same_story(a, '', [(b, {})]) == b)
a, b = CHANGED[5]
check('skips the changed card, still matches a later one',
      P._find_same_story(a, '', [(b, {}), ('Second wave of U.S. strikes hits Cuba', {})]) == 'Second wave of U.S. strikes hits Cuba')

src = (pathlib.Path(g.__file__)).read_text()
check('pipeline uses the guarded finder', 'duplicate_of = self._find_same_story(' in src)
ec = (pathlib.Path(g.__file__).parent / 'economic_calendar.py').read_text()
check('speech tier call: thinking off', 'max_tokens=8,\n                thinking={"type": "disabled"}' in ec)
print(f'FAILURES: {fail}')
sys.exit(1 if fail else 0)
