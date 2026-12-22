#!/usr/bin/env python3
"""Turns a moq-interop-runner results directory into a Markdown report.

usage: summarize.py RESULTS_DIR [RESULTS_DIR ...]

It opens with one line per direction: how many runs passed every case,
and how many test cases passed in all. The runner's own "Passed:" count is
the first of these, so one failing case fails a whole run there. Then each
run in a directory's summary.json becomes one row: client, relay, endpoint,
result and the failing test cases with the first line of why.
"""
import json
import re
import sys
from pathlib import Path

PREFIX = re.compile(r"^[A-Za-z0-9_.-]+-\d+\s+\|\s?")  # compose's "test-client-1  | "
RESULT = re.compile(r"^(not )?ok \d+ - (\S+)")
MESSAGE = re.compile(r"^\s+message:\s*(.*)$")


def parse(log: Path):
    """Returns (passed, total, [(test, message)]) from a run's TAP output."""
    passed, total, failed = 0, 0, []
    current = None
    if not log.exists():
        return 0, 0, []
    for raw in log.read_text(errors="replace").splitlines():
        line = PREFIX.sub("", raw, count=1)
        m = RESULT.match(line.strip())
        if m:
            total += 1
            if m.group(1):
                current = [m.group(2), ""]
                failed.append(current)
            else:
                passed += 1
                current = None
            continue
        m = MESSAGE.match(line)
        if m and current is not None and not current[1]:
            current[1] = m.group(1).strip().strip('"')[:160]
    return passed, total, [tuple(f) for f in failed]


def direction(run):
    """Which way a run goes, from moqqy's side."""
    ours_client = run["client"].startswith("moqqy")
    ours_relay = run["relay"].startswith("moqqy")
    if ours_client and ours_relay:
        return "moqqy against itself"
    if ours_client:
        return "moqqy's client against other relays"
    return "Other clients against moqqy-relay"


def headline(rows):
    """One line per direction with run and case counts."""
    order = [
        "moqqy against itself",
        "moqqy's client against other relays",
        "Other clients against moqqy-relay",
    ]
    counts = {}
    for run, _mode, passed, total, _failed in rows:
        c = counts.setdefault(direction(run), [0, 0, 0, 0, 0])
        if run["status"] == "skip":
            c[2] += 1
            continue
        c[1] += 1
        if run["status"] == "pass":
            c[0] += 1
        c[3] += passed
        c[4] += total
    for name in order:
        if name not in counts:
            continue
        full, ran, skipped, passed, total = counts[name]
        line = f"- **{name}:** {full} of {ran} runs passed every case"
        if skipped:
            line += f" ({skipped} skipped)"
        line += f"; {passed} of {total} test cases passed."
        print(line)
    print()
    print("A run is one client against one relay endpoint. It counts as passed")
    print("only when every one of its cases passes.")
    print()


def main():
    rows = []
    for d in map(Path, sys.argv[1:]):
        summary = d / "summary.json"
        if not summary.exists():
            continue
        for run in json.loads(summary.read_text())["runs"]:
            mode = run["mode"].removesuffix("-skip")
            log = d / f"{run['client']}_to_{run['relay']}_{mode}.log"
            passed, total, failed = parse(log)
            rows.append((run, mode, passed, total, failed))
    headline(rows)
    print("| Client | Relay | Endpoint | Result | Failing tests |")
    print("|---|---|---|---|---|")
    for run, mode, passed, total, failed in rows:
        if run["status"] == "skip":
            result = "skipped"
        elif total:
            result = f"{run['status']} {passed}/{total}"
        else:
            result = f"{run['status']} (no TAP output)"
        why = "; ".join(f"`{t}`: {m}" if m else f"`{t}`" for t, m in failed)
        if run["status"] == "skip":
            why = run.get("skip_reason", "")
        target = run["target"] if mode.startswith("remote") else mode
        print(f"| {run['client']} | {run['relay']} | {target} | {result} | {why.replace('|', '/')} |")


if __name__ == "__main__":
    main()
