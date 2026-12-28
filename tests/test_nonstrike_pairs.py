"""Non-strike same-event pairs (sanctions, ceasefire, summit, blockade) fold to
one vote; different acts stay apart. Plus the Dec 9 one-event-one-vote fold and
the Dec 11 replace-only-if-new-data card. All headlines and bodies are
stand-ins (Dec 9 logs are past retention). No /data reads or writes."""
import pathlib, sys, runpy
HERE = pathlib.Path(__file__).resolve().parent
src = (HERE / 'test_fold_vote_clock.py').read_text().split('def body_clash')[0]
exec(compile(src.replace('__file__', repr(str(HERE / 'test_fold_vote_clock.py'))), 'board', 'exec'))

def run(a, b_, **kw):
    b = Board(); b.add(a, cls()); n = b.add(b_, cls(**kw))
    return b.score()[1], n

SAME = (
    ("U.S. imposes sanctions on Russian oil firms", "Trump slaps new sanctions on Russian oil firms"),
    ("U.S. announces sanctions against Iran", "U.S. imposes sweeping sanctions on Iran"),
    ("Israel, Hamas agree to ceasefire", "Israel and Hamas reach ceasefire"),
    ("Trump and Xi meet at summit", "U.S. president meets China's Xi at summit"),
    ("China begins blockade of Taiwan", "China imposes blockade on Taiwan"),
)
APART = (
    ("U.S. imposes sanctions on Russian banks", "U.S. imposes sanctions on Russian oil firms"),
    ("U.S. imposes sanctions on Russia", "U.S. imposes sanctions on Iran"),
    ("U.S. imposes sanctions on Russia", "U.S. lifts sanctions on Russia"),
    ("U.S. imposes sanctions on Russia", "U.S. threatens sanctions on Russia"),
    ("U.S. imposes sanctions on Russia", "U.S. imposes second round of sanctions on Russia"),
    ("Israel and Hamas agree to ceasefire", "Israel and Hamas ceasefire collapses"),
    ("Israel and Hamas agree to ceasefire", "Israel rejects Hamas ceasefire"),
    ("Israel and Hamas agree to ceasefire", "Israel and Hamas extend ceasefire"),
    ("Israel and Hamas agree to ceasefire", "Israel and Hezbollah agree to ceasefire"),
    ("Trump and Xi meet at summit", "Trump cancels summit with Xi"),
    ("China begins blockade of Taiwan", "China lifts blockade of Taiwan"),
)
for a, c in SAME:
    v, n = run(a, c)
    check(f'one vote: {c!r} (got {v})', v == 1)
for a, c in APART:
    I = lambda h: g._event_identity({'headline': h}, now.date())
    check(f'new rule keeps apart: {c!r} vs {a!r}', not g._event_same_family_pair(I(a), I(c), a, c))

# status changes keep their own vote through the whole pipeline
for a, c in APART:
    if g._event_pair_parts(a)[2] != g._event_pair_parts(c)[2]:
        v, n = run(a, c)
        check(f'two votes: {c!r} (got {v})', v == 2)
for c in ("Israel and Hamas agree ceasefire to end war", "Qatar-brokered ceasefire: Israel and Hamas agree"):
    a = "Israel and Hamas agree to ceasefire"
    check(f'status not tripped by: {c!r}', g._event_pair_parts(c)[2] == g._event_pair_parts(a)[2])

# talk stage -> done is still new
v, n = run("U.S. considers sanctions on Iran", "U.S. imposes sanctions on Iran")
check(f'threat then action: two votes (got {v})', v == 2)
for a, c in APART:
    v, n = run(a, c)
    print(f'INFO pipeline {v} vote(s): {c!r} after {a!r}')

# ---- Dec 9 shape: two outlets, one Fed/Trump story -> one vote ----
v, n = run("Trump says he wants Fed to cut rates sharply", "Trump calls on Fed to cut interest rates sharply")
check(f'Dec 9 stand-in pair: one vote (got {v})', v == 1 and n.get('event_folded'))

# ---- Dec 11 display: replace only on new data ----
def item(h, **kw):
    return dict({'headline': h, 'description': h, 'event_key': 'evt|x', 'tier': 2}, **kw)
def cards(items):
    P = Board().P
    P.identify_flags = lambda i: []
    P.calculate_score = lambda i, f: 0.0
    P._log_geo_served = lambda *a, **k: None
    data = {}
    P._commit_served_state(data, items, 'test')
    return [(i['headline'], i['tier']) for i in data['news_items']]
anchor = item('anchor')
check('recap never replaces the card', cards([item('recap', event_folded=True), anchor]) == [('anchor', 2)])
check('new data replaces the headline, anchor keeps the tier',
      cards([item('advance', event_folded=True, geo_advanced=True, tier=1), anchor]) == [('advance', 2)])
check('superseded card is hidden', cards([item('old', event_superseded=True), item('new')]) == [('new', 2)])
print(f'FAILURES: {fail}')
sys.exit(1 if fail else 0)
