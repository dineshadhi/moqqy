#!/usr/bin/env python3
"""Turns a moq-interop-runner results directory into a Markdown report.

usage: summarize.py RESULTS_DIR [RESULTS_DIR ...]

Each run in a directory's summary.json becomes one row: client, relay,
endpoint, result and the failing test cases with the first line of why.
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
