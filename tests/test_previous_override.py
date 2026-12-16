"""Previous-override tests (display-only EC Previous correction).

Dec 15, 2026 8:30 AM ET: BLS revised October PPI in the November release
(headline +0.3% -> +0.1%, core +0.3% -> 0.0%). The dashboard kept showing
0.3% and offered no way to correct it. An override changes what the card
shows and nothing that scores: scoring reads event['previous'], which keeps
the feed's value.

Run: python3 tests/test_previous_override.py
"""
import copy
import importlib.util
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.join(HERE, "..")
MODULE_PATH = os.path.join(ROOT, "utils", "previous_override.py")
if not os.path.exists(MODULE_PATH):
    MODULE_PATH = os.path.join(HERE, "previous_override.py")
spec = importlib.util.spec_from_file_location("previous_override_ut", MODULE_PATH)
po = importlib.util.module_from_spec(spec)
spec.loader.exec_module(po)

results = []


def check(name, ok):
    results.append((name, bool(ok)))
    print(("PASS  " if ok else "FAIL  ") + name)


def row(title, forecast, previous, actual, evt_score, date="2026-12-15"):
    return {"title": title, "event_date": date, "forecast": forecast,
            "previous": previous, "actual": actual, "evt_score": evt_score,
            "result": "miss", "market_impact": "bearish"}


def ov(value, feed_previous):
    return {"value": value, "feed_previous": feed_previous,
            "timestamp": "2026-12-15T08:40:00-05:00"}


SCORING_FIELDS = ("forecast", "previous", "actual", "evt_score", "result",
                  "market_impact")


def events():
    return [row("Core PPI m/m", "0.2%", "0.3%", "0.4%", -0.88),
            row("PPI m/m", "-0.1%", "0.3%", "-0.1%", 0.0)]


# --- Replay of Dec 15: Core 0.3 -> 0.0, headline 0.3 -> 0.1 -------------
before = events()
scored = copy.deepcopy(before)
overrides = {"Core PPI m/m::2026-12-15": ov("0.0%", "0.3%"),
             "PPI m/m::2026-12-15": ov("0.1%", "0.3%")}
after, expired = po.merge_previous_overrides(before, overrides)
check("Core PPI card shows 0.0%",
      after[0].get("previous_display") == "0.0%" and after[0]["previous_override"])
check("PPI card shows 0.1%",
      after[1].get("previous_display") == "0.1%" and after[1]["previous_override"])
check("No override expired", expired == [])
for i in range(2):
    check(f"row {i}: every scoring field identical (feed previous kept)",
          all(after[i][f] == scored[i][f] for f in SCORING_FIELDS))
check("Core PPI evt_score still -0.88 and PPI 0.0",
      after[0]["evt_score"] == -0.88 and after[1]["evt_score"] == 0.0)

# --- No override: nothing added ------------------------------------------
plain, expired = po.merge_previous_overrides(events(), {})
check("No overrides -> no display fields",
      all("previous_display" not in e and "previous_override" not in e
          for e in plain) and expired == [])

# --- Self-expiry: feed catches up or revises again -----------------------
caught_up = events()
caught_up[0]["previous"] = "0.0%"          # feed now carries the revision
out, expired = po.merge_previous_overrides(
    caught_up, {"Core PPI m/m::2026-12-15": ov("0.0%", "0.3%")})
check("Feed changed -> override expires",
      expired == ["Core PPI m/m::2026-12-15"]
      and "previous_display" not in out[0])
check("Feed value shown after expiry", out[0]["previous"] == "0.0%")

# --- Stale display fields from a cached row are cleared ------------------
cached = events()
cached[0]["previous_display"] = "9.9%"
cached[0]["previous_override"] = True
out, expired = po.merge_previous_overrides(cached, {})
check("Stale cached display fields removed when no override",
      "previous_display" not in out[0] and "previous_override" not in out[0])

# --- Key discipline -------------------------------------------------------
two_days = [row("Retail Sales m/m", "0.0%", "0.2%", "Pending", None,
                date="2026-12-16"),
            row("Retail Sales m/m", "0.1%", "0.2%", "Pending", None,
                date="2026-12-23")]
out, _ = po.merge_previous_overrides(
    two_days, {"Retail Sales m/m::2026-12-16": ov("0.1%", "0.2%")})
check("Override applies to its own date only",
      out[0].get("previous_display") == "0.1%"
      and "previous_display" not in out[1])
check("override_key with and without date",
      po.override_key("PPI m/m", "2026-12-15") == "PPI m/m::2026-12-15"
      and po.override_key("PPI m/m") == "PPI m/m")

na = [row("Some Event", "N/A", "N/A", "Pending", None)]
out, expired = po.merge_previous_overrides(
    na, {"Some Event::2026-12-15": ov("0.2%", "N/A")})
check("Feed N/A (no previous) can still be overridden",
      out[0].get("previous_display") == "0.2%" and expired == [])

# --- Structural firewall: nothing that scores reads the display fields ---
readers = []
for sub in ("pipelines", "processors"):
    base = os.path.join(ROOT, sub)
    if not os.path.isdir(base):
        continue
    for name in os.listdir(base):
        if name.endswith(".py"):
            text = open(os.path.join(base, name)).read()
            if "previous_display" in text or "previous_override" in text:
                readers.append(f"{sub}/{name}")
check("Only the merge/log plumbing in pipelines/ touches the display fields "
      f"(found: {sorted(readers)})",
      set(readers) <= {"pipelines/economic_calendar.py",
                       "pipelines/manual_input.py"})
ec = os.path.join(ROOT, "pipelines", "economic_calendar.py")
if os.path.exists(ec):
    text = open(ec).read()
    check("calculate_score never mentions previous_display",
          "previous_display" not in text.split("def calculate_score")[1]
          .split("\n    def ")[0])

failed = [n for n, ok in results if not ok]
print(f"\n{len(results) - len(failed)}/{len(results)} passed")
sys.exit(1 if failed else 0)
