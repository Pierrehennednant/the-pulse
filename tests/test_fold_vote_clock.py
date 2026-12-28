"""Geo fold: one event, one vote, at the strongest tier, on the right clock
(Dec 28 Cuba / Hezbollah double votes). Article bodies below are stand-ins:
the logs keep headlines only. The object clash is forced with different body
names so the pair would fail the old object gate.
No /data reads or writes; no network."""
import os, sys, tempfile, pathlib, threading, copy
from datetime import datetime, timedelta, timezone
os.chdir(tempfile.mkdtemp())
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
import pipelines.geopolitical as g

LOGGED = []
g.pulse_logger.log = lambda m, *a, **k: LOGGED.append(m)
g.atomic_write_json = lambda *a, **k: None
now = datetime.now(timezone.utc)
fail = 0
def check(name, ok):
    global fail; fail += not ok; print('PASS' if ok else 'FAIL', name)

CUBA_A = "U.S. military launches strikes against Cuba following weeks of anticipated action, Trump says"
CUBA_B = "U.S. launches military strike on Cuba"
HEZ_A = "Israel targets senior Hezbollah commander in strike on Beirut suburb"
HEZ_B = "Israel Launches Deadly Strikes Against Hezbollah Commander"
TAIWAN = "Trump calls Taiwan part of China in remarks to reporters"
BODY = {CUBA_A: "Trump told Reuters the operation hit targets near Mariel.",
        CUBA_B: "The strike began early Monday, according to Southcom in Doral.",
        HEZ_A: "The strike hit Dahiyeh, the military said.",
        HEZ_B: "Residents of Haret Hreik reported explosions."}

def cls(tier=2, kind='first_print', direction='bearish', conf=0.8, age_h=0, **kw):
    return dict({'relevant': True, 'confidence': conf, 'direction': direction, 'tier': tier, 'kind': kind,
                 'gate_pass': True, 'classified_at': (now - timedelta(hours=age_h)).isoformat(), 'summary': ''}, **kw)

class Board:
    """Classify articles one cycle at a time against a shared cache + memory."""
    def __init__(self):
        self.P = P = g.GeopoliticalPipeline.__new__(g.GeopoliticalPipeline)
        P._event_logged = set(); P._event_memory_lock = threading.Lock()
        self.mem, self.cache = {}, {}
        P._load_event_memory = lambda: (self.mem, 0)
        P._event_scored_disk_records = lambda: [(h, copy.deepcopy(c)) for h, c in self.cache.items()]
        P._load_ec_event_anchors = lambda: []
        P._check_ec_fold = lambda item, anchors: False
    def add(self, h, c):
        ctx = self.P._event_ctx(h, '', BODY.get(h, ''), '', '', 'https://ex.com/%d' % abs(hash(h)),
                                {'published_at': now.isoformat()})
        self.P._apply_event_rules([{'ctx': ctx, 'target': c, 'store': 'fresh'}])
        self.cache[h] = c
        return c
    def score(self):
        items = []
        for h, c in self.cache.items():
            if self.P._clock_expired(c):
                continue
            it = {'headline': h, 'sentiment_score': 0}
            self.P._apply_classification_fields(it, c)
            items.append(it)
        s = self.P.calculate_score(items, [])
        return s, self.P._last_score_stats['voting'], items

def body_clash(a, b):
    I = lambda h: g._event_identity({'headline': h, 'description': BODY.get(h, '')}, now.date())
    return not set(I(a)['objects']) & set(I(b)['objects']) and bool(I(a)['objects'] and I(b)['objects'])

# ---- Dec 28 board: 4 articles, 2 events ----
check('setup: Cuba bodies share no object', body_clash(CUBA_A, CUBA_B))
check('setup: Hezbollah bodies share no object', body_clash(HEZ_A, HEZ_B))
b = Board()
b.add(HEZ_A, cls(age_h=15)); b.add(HEZ_B, cls(conf=0.75))
b.add(CUBA_A, cls(kind='follow_up', age_h=1)); b.add(CUBA_B, cls())
score, votes, items = b.score()
check(f'Dec 28 set: 2 votes (got {votes})', votes == 2)
check('one GEO MERGE line per merge', sum(l.startswith('GEO MERGE |') for l in LOGGED) == 2)
b.add(TAIWAN, cls(tier=3))
check('Cuba + Hezbollah + Taiwan = 3 votes', b.score()[1] == 3)

# ---- clock ----
b = Board(); a = b.add(CUBA_A, cls(kind='follow_up', age_h=1)); n = b.add(CUBA_B, cls())
check('first_print takes the vote from a follow_up', not n.get('event_folded') and n.get('clock_hours') == 48)
check('its clock starts at the first first_print', n.get('clock_anchor') == n['classified_at'])
check('the follow_up is the one not voting',
      [i['headline'] for i in b.score()[2] if i.get('event_superseded')] == [CUBA_A])
b = Board(); a = b.add(CUBA_B, cls(age_h=10)); n = b.add(CUBA_A, cls())
check('later duplicate folds, keeps the ORIGINAL clock',
      n.get('event_folded') and n['clock_anchor'] == a['classified_at'] and n['clock_hours'] == 48)

# ---- tier ----
b = Board(); a = b.add(CUBA_B, cls(tier=3, age_h=10)); n = b.add(CUBA_A, cls(tier=2))
s, v, _ = b.score()
check('T2 takes over T3: one vote at T2', v == 1 and s == round(-0.75 * 0.8, 2))
check('takeover does not extend the 48h window', n['clock_anchor'] == a['classified_at'])
b = Board(); b.add(CUBA_A, cls(tier=2, kind='follow_up')); n = b.add(CUBA_B, cls(tier=3))
check('weaker first_print over T2 follow_up: event stays T2', n['tier'] == 2 and b.score()[1] == 1)
b = Board(); b.add(CUBA_B, cls(tier=2)); n = b.add(CUBA_A, cls(tier=3))
check('weaker duplicate folds', n.get('event_folded') and b.score()[1] == 1)

# ---- safety: never zero votes ----
b = Board(); b.add(CUBA_A, cls(kind='follow_up')); b.add(CUBA_B, cls()); del b.cache[CUBA_B]
check('new voter gone -> old card votes again', b.score()[1] == 1)
b = Board(); b.add(CUBA_A, cls(kind='follow_up')); b.add(CUBA_B, cls()); b.cache[CUBA_B]['direction'] = 'neutral'
check('new voter turns neutral -> old card votes again', b.score()[1] == 1)
for label, bad in (('neutral', {'direction': 'neutral'}), ('gate-failed', {'gate_pass': False}),
                   ('reaction-only', {'reaction_only': True})):
    b = Board(); b.add(CUBA_A, cls(**bad)); n = b.add(CUBA_B, cls())
    check(f'{label} first card cannot host a voter', not n.get('event_folded') and b.score()[1] == 1)
b = Board(); b.add(CUBA_B, cls(tier=3)); n = b.add(CUBA_A, cls(direction='bullish', tier=2))
check('opposite direction never takes the vote over', n.get('event_folded') and b.score()[1] == 1)
b = Board(); b.add(CUBA_B, cls()); n = b.add(CUBA_A, cls(direction='bullish', tier=1))
check('opposite-direction Tier 1 keeps its own vote', not n.get('event_folded') and b.score()[1] == 2)
b = Board(); b.add(CUBA_B, cls()); b.add(CUBA_A, cls(tier=1))
check('T1 takes over a T2 card on the same strike: one T1 vote', b.score()[0] == round(-1.7 * 0.8, 2) and b.score()[1] == 1)

# ---- escalation keeps its own vote ----
for h in ("U.S. launches second wave of strikes on Cuba, hitting Santiago",
          "U.S. launches new round of strikes on Cuba",
          "U.S. strikes Cuba again overnight",
          "Cuba retaliates after U.S. strike, hits naval base",
          "Cuba says it will retaliate after U.S. strike",
          "Cuba fires missiles at U.S. base in retaliation"):
    for first in (CUBA_A, CUBA_B):
        b = Board(); b.add(first, cls()); n = b.add(h, cls())
        check(f'own vote vs {first[:22]!r}: {h}', not n.get('event_folded') and b.score()[1] == 2)
W = "U.S. launches second wave of strikes on Cuba"
b = Board(); b.add(CUBA_B, cls()); b.add(W, cls()); n = b.add("Second wave of U.S. strikes hits Cuba", cls())
check('a rewrite of the second wave folds into the second wave', n.get('event_folded') and b.score()[1] == 2)
n = b.add("U.S. launches third wave of strikes on Cuba", cls())
check('a third wave votes', b.score()[1] == 3)
for h in ("U.S. strikes Cuba, says no further strikes planned", "Trump threatens more strikes on Cuba after attack"):
    check(f'not a new wave: {h}', g._event_wave(h) is None)

# ---- distinct strikes stay apart ----
for x, y in (("U.S. strikes Iran's Qeshm Island", "U.S. strikes Iran's Bushehr airport"),
             ("U.S. launches military strike on Cuba", "U.S. launches military strike on Venezuela"),
             ("Israel strikes Hezbollah in Beirut", "Israel strikes Iran nuclear site")):
    b = Board(); b.add(x, cls()); b.add(y, cls())
    check(f'2 votes: {x} / {y}', b.score()[1] == 2)

print('FAILURES:', fail); sys.exit(1 if fail else 0)
