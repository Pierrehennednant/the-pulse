"""Fed read tests (display-only expected-vs-surprise read on FOMC Minutes).

The minutes card had Previous / Expected / Actual all N/A and a number box
that could only take a meaningless entry. The read replaces it. It must
change what the card shows and nothing that scores, and an Expected written
before the release must stay as written once the release has passed.

Run: python3 tests/test_fed_read.py
"""
import copy
import importlib.util
import os
import sys
from datetime import datetime
from zoneinfo import ZoneInfo

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.join(HERE, "..")
MODULE_PATH = os.path.join(ROOT, "utils", "fed_read.py")
spec = importlib.util.spec_from_file_location("fed_read_ut", MODULE_PATH)
fr = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fr)

TZ = ZoneInfo("America/New_York")
results = []


def check(name, ok):
    results.append((name, bool(ok)))
    print(("PASS  " if ok else "FAIL  ") + name)


def at(h, m):
    return datetime(2026, 12, 30, h, m, tzinfo=TZ)


def minutes_row():
    return {"title": "FOMC Meeting Minutes", "event_date": "2026-12-30",
            "time_est": "Wed Dec 30, 02:00 PM EST", "forecast": "N/A",
            "previous": "N/A", "actual": "Pending", "result": "pending",
            "market_impact": "unknown"}


def cpi_row():
    return {"title": "CPI m/m", "event_date": "2026-12-30",
            "time_est": "Wed Dec 30, 08:30 AM EST", "forecast": "0.2%",
            "previous": "0.3%", "actual": "0.4%", "evt_score": -0.4,
            "result": "beat", "market_impact": "bearish"}


SCORING_FIELDS = ("forecast", "previous", "actual", "evt_score", "result",
                  "market_impact")

release = fr.release_datetime("Wed Dec 30, 02:00 PM EST", "2026-12-30", TZ)
check("release time read from the card", release == at(14, 0))
check("unreadable time gives None", fr.release_datetime("", "2026-12-30", TZ) is None)

# --- Scope -----------------------------------------------------------------
check("minutes are in scope", fr.is_fed_read_event("FOMC Meeting Minutes"))
check("rate decision is not", not fr.is_fed_read_event("Federal Funds Rate"))
check("FOMC Statement is not", not fr.is_fed_read_event("FOMC Statement"))

# --- Validation ------------------------------------------------------------
check("plain read is valid", fr.validate("Two cuts priced", "", "bearish")[0])
check("unknown tag refused", not fr.validate("x", "", "hawkish")[0])
check("over-long text refused", not fr.validate("x" * 601, "", "")[0])

# --- Writing before the release, then the surprise after -------------------
r1, err = fr.apply_update(None, "Dots: two cuts in 2027", "", "", at(13, 10), release)
check("expected saved before release", err is None and r1["expected_at"] == at(13, 10).isoformat())
r2, err = fr.apply_update(r1, "Dots: two cuts in 2027", "More members see risk of fewer cuts",
                          "bearish", at(14, 20), release)
check("surprise and tag added after release, expected kept",
      err is None and r2["expected"] == r1["expected"]
      and r2["expected_at"] == r1["expected_at"] and r2["tag"] == "bearish")

# --- Pre-commitment lock ---------------------------------------------------
_, err = fr.apply_update(r1, "Actually expected one cut", "", "", at(14, 5), release)
check("expected written before release can't be rewritten after it", err is not None)
r3, err = fr.apply_update(r1, "Dots: two cuts in 2027 (typo fix)", "", "", at(13, 40), release)
check("expected can still change before release", err is None and r3["expected_at"] == at(13, 40).isoformat())
cleared, err = fr.apply_update(r2, "", "", "", at(15, 0), release)
check("all fields empty clears the read", cleared is None and err is None)

late, err = fr.apply_update(None, "Written late", "", "", at(14, 30), release)
merged = fr.merge_fed_reads([minutes_row()], {"FOMC Meeting Minutes::2026-12-30": late}, TZ)
check("expected first written after release is marked", merged[0]["fed_read"]["expected_after_release"])
merged = fr.merge_fed_reads([minutes_row()], {"FOMC Meeting Minutes::2026-12-30": r2}, TZ)
check("expected written before release is not marked", not merged[0]["fed_read"]["expected_after_release"])

# --- Display only: nothing that scores moves -------------------------------
before = [minutes_row(), cpi_row()]
scored = copy.deepcopy(before)
after = fr.merge_fed_reads(before, {"FOMC Meeting Minutes::2026-12-30": r2}, TZ)
check("scoring fields identical with a read attached",
      all(a.get(f) == b.get(f) for a, b in zip(after, scored) for f in SCORING_FIELDS))
check("minutes flagged for the read form", after[0].get("fed_read_event") is True)
check("other events untouched",
      "fed_read" not in after[1] and "fed_read_event" not in after[1])

plain = fr.merge_fed_reads([minutes_row()], {}, TZ)
check("no read: flag only, no read field",
      plain[0].get("fed_read_event") is True and "fed_read" not in plain[0])

stale = minutes_row()
stale["fed_read"] = {"expected": "old"}
out = fr.merge_fed_reads([stale], {}, TZ)
check("a cleared read is dropped from a cached row", "fed_read" not in out[0])

# --- Nothing that scores reads the field -----------------------------------
for rel in ("pipelines/economic_calendar.py", "processors/bias_calculator.py",
            "pipelines/recommendation.py", "pipelines/geopolitical.py"):
    with open(os.path.join(ROOT, rel)) as f:
        text = f.read()
    if rel == "pipelines/economic_calendar.py":
        start = text.index("    def calculate_score(")
        end = text.index("\n    def ", start + 10)
        text = text[start:end]
    check(f"{rel} scoring never reads fed_read", "fed_read" not in text)

failed = [n for n, ok in results if not ok]
print(f"\n{len(results) - len(failed)}/{len(results)} passed")
sys.exit(1 if failed else 0)
