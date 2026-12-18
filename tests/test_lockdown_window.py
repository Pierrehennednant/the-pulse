"""Dashboard lockdown window (display-only overlay), checked for every hour
of the week.

Rule (Pierre, Fri Dec 18, 2026): Mon-Thu locked 4:00 PM -> 8:00 AM ET;
Friday locks at 6:00 PM, not 4:00 PM (COT posts Fridays 3:30 PM ET and he
needs the gap to check it against the Pulse); all weekend locked; Monday
unlocks 8:00 AM. Friday before 8:00 AM is still Thursday night's lock.

pulseLockState is lifted out of the template and run under node; nothing
else in the page is executed.  Run: python3 -I tests/test_lockdown_window.py
"""
import json
import os
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.join(HERE, "..", "ui", "templates", "dashboard.html")
text = open(SRC).read()


def segment(start_marker):
    i = text.index(start_marker)
    j = text.index("{", text.index("function", i))
    depth = 0
    for k in range(j, len(text)):
        depth += (text[k] == "{") - (text[k] == "}")
        if depth == 0:
            return text[i:k + 1]


consts = text[text.index("var LOCK_FROM_HOUR"):text.index("function pulseLockState")]
js = consts + segment("function pulseLockState") + """
var out = {};
['Mon','Tue','Wed','Thu','Fri','Sat','Sun'].forEach(function (d) {
  for (var h = 0; h < 24; h++) out[d + ' ' + h] = pulseLockState(d, h);
});
console.log(JSON.stringify(out));
"""
res = subprocess.run(["node", "-e", js], capture_output=True, text=True)
if res.returncode != 0:
    print("node failed:", res.stderr)
    sys.exit(1)
S = json.loads(res.stdout)

results = []


def check(name, ok):
    results.append((name, bool(ok)))
    print(("PASS  " if ok else "FAIL  ") + name)


L = lambda d, h: S[f"{d} {h}"]["locked"]
W = lambda d, h: S[f"{d} {h}"]["weekendLock"]

check("Fri 5:59 PM (hour 17): dashboard visible", not L("Fri", 17))
check("Fri 4:00 PM (hour 16): dashboard visible", not L("Fri", 16))
check("Fri 6:00 PM (hour 18): covered", L("Fri", 18))
check("Fri 6:00 PM cover is the weekend lock", W("Fri", 18))
check("Fri 11 PM: covered, weekend lock", L("Fri", 23) and W("Fri", 23))
for d in ("Mon", "Tue", "Wed", "Thu"):
    check(f"{d} 3:59 PM visible, 4:00 PM covered (night lock)",
          not L(d, 15) and L(d, 16) and not W(d, 16))
check("Mon-Thu 4 PM never uses weekend wording",
      all(not W(d, h) for d in ("Tue", "Wed", "Thu") for h in range(16, 24)))
check("Mon 4:00 PM is a night lock, not weekend", L("Mon", 16) and not W("Mon", 16))
check("Fri 7:59 AM covered (Thursday night's lock), night wording",
      L("Fri", 7) and not W("Fri", 7))
check("Fri 8:00 AM visible", not L("Fri", 8))
check("Sat and Sun covered all 24 hours, weekend wording",
      all(L(d, h) and W(d, h) for d in ("Sat", "Sun") for h in range(24)))
check("Mon 7:59 AM covered, weekend wording", L("Mon", 7) and W("Mon", 7))
check("Mon 8:00 AM visible", not L("Mon", 8))
check("Tue-Thu 8:00 AM visible", all(not L(d, 8) for d in ("Tue", "Wed", "Thu")))
visible = [k for k, v in S.items() if not v["locked"]]
check("Visible hours per week: Mon-Thu 8 each + Fri 10 = 42",
      len(visible) == 4 * 8 + 10)

failed = [n for n, ok in results if not ok]
print(f"\n{len(results) - len(failed)}/{len(results)} passed")
sys.exit(1 if failed else 0)
