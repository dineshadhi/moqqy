#!/usr/bin/env python3
"""Build a data-only interop artifact, or render its non-passing results."""
import argparse
import html
import json
import re
import zipfile
from pathlib import Path
from summarize import PREFIX

LIMIT = 2 * 1024 * 1024
RESULT = re.compile(r"^(not )?ok\s+\d+(?:\s*-\s*|\s+)(.*)$")
SKIP = re.compile(r"\s*#\s*SKIP\b\s*(.*)$", re.I)


def cases_from_log(path):
    cases, current, diagnostic = [], None, ""
    if not path.exists():
        return [], "No TAP log was produced."
    for raw in path.read_text(errors="replace").splitlines():
        line = PREFIX.sub("", raw, count=1).strip()
        match = RESULT.match(line)
        if match:
            name = match[2]
            skip = SKIP.search(name)
            # Media clients append changing measurements to stable case names.
            # Compare the identifier, not frame counts or byte counts.
            identifier = (name[:skip.start()] if skip else name).strip().split(maxsplit=1)[0]
            current = {"name": identifier,
                       "status": "skip" if skip else "fail" if match[1] else "pass",
                       "reason": (skip[1] or "No skip reason supplied by the client.") if skip else ""}
            cases.append(current)
        elif current and line.startswith("message:") and not current["reason"]:
            current["reason"] = line.partition(":")[2].strip().strip('"')[:500]
        elif re.match(r"1\.\.0\s*#\s*SKIP", line, re.I):
            cases.append({"name": "all tests", "status": "skip", "reason": SKIP.search(line)[1] or "No skip reason supplied by the client."})
        if re.search(r"bail out!|timed? ?out|error:|failed", line, re.I):
            diagnostic = line[:500]
    # Some clients run the same assertion for multiple fixtures. Preserve the
    # worst outcome, rather than letting a later pass hide a failure or skip.
    merged = {}
    rank = {"pass": 0, "skip": 1, "fail": 2}
    for case in cases:
        old = merged.get(case["name"])
        if old is None or rank[case["status"]] > rank[old["status"]]:
            merged[case["name"]] = case
        elif case["status"] == old["status"] and case["reason"] and case["reason"] not in old["reason"]:
            old["reason"] = (old["reason"] + "; " + case["reason"]).strip("; ")[:1000]
    return list(merged.values()), diagnostic or "Runner reported failure without a TAP diagnostic; see the run logs."


def build(dirs, runner_ref):
    runs = {}
    for directory in sorted(map(Path, dirs)):
        summary = directory / "summary.json"
        if not summary.exists():
            continue
        for run in json.loads(summary.read_text())["runs"]:
            mode = run["mode"].removesuffix("-skip")
            cases, reason = cases_from_log(directory / f"{run['client']}_to_{run['relay']}_{mode}.log")
            row = {k: str(run.get(k, "")) for k in ("client", "relay", "target", "status")}
            row.update(mode=mode, cases=cases,
                       reason=run.get("skip_reason") or (f"Runner skipped this run without a reason (exit {run.get('exit_code', 'unknown')})." if run["status"] == "skip" else reason))
            runs[key(row)] = row
    return {"schema": 1, "runner_ref": runner_ref, "runs": list(runs.values())}


def key(run):
    return tuple(run[k] for k in ("client", "relay", "mode", "target"))


def validate(report):
    if not isinstance(report, dict) or report.get("schema") != 1 or not isinstance(report.get("runner_ref"), str):
        raise ValueError("Unsupported interop report schema")
    runs = report.get("runs")
    if not isinstance(runs, list) or len(runs) > 2000:
        raise ValueError("Invalid interop runs")
    seen = set()
    for run in runs:
        for field in ("client", "relay", "mode", "target", "reason", "status"):
            if not isinstance(run.get(field), str) or len(run[field]) > 4096:
                raise ValueError("Invalid run field")
        if run["status"] not in ("pass", "fail", "skip") or key(run) in seen:
            raise ValueError("Invalid or duplicate run")
        seen.add(key(run))
        if not isinstance(run.get("cases"), list) or len(run["cases"]) > 2000:
            raise ValueError("Invalid cases")
        names = set()
        for case in run["cases"]:
            if any(not isinstance(case.get(k), str) or len(case[k]) > 4096 for k in ("name", "status", "reason")):
                raise ValueError("Invalid case")
            if case["status"] not in ("pass", "fail", "skip") or case["name"] in names:
                raise ValueError("Invalid or duplicate case")
            names.add(case["name"])
    return report


def read_archive(path):
    # Do not extract files, trust paths, or execute anything from PR artifacts.
    with zipfile.ZipFile(path) as archive:
        info = archive.getinfo("report.json")
        if info.file_size > LIMIT or info.is_dir():
            raise ValueError("Interop report is too large")
        return validate(json.loads(archive.read(info)))


def cell(value):
    text = " ".join(str(value).split())[:500]
    text = html.escape(text).replace("@", "&#64;").replace("|", "&#124;")
    return re.sub(r"([\\`*\[\]_])", r"\\\1", text)


def render(current, baseline=None):
    if current is None or not current["runs"]:
        return "Interop results are unavailable: the workflow did not produce a usable report. See the linked run for the failure or cancellation reason."
    validate(current)
    comparable = baseline is not None and baseline["runner_ref"] == current["runner_ref"]
    before = {key(r): r for r in validate(baseline)["runs"]} if comparable else {}
    rows = []
    for run in current["runs"]:
        old = before.get(key(run))
        old_cases = {c["name"]: c for c in old["cases"]} if old else {}
        def add(status, name, reason):
            rows.append("| " + " | ".join(map(cell, (status, run['client'], run['relay'], f"{run['mode']} {run['target']}", name, reason))) + " |")
        def failure_status(name=None):
            previous = old_cases.get(name) if name else old
            if previous and previous["status"] == "pass":
                return "Regression"
            if previous and previous["status"] == "fail":
                return "Existing failure"
            return "Failure (no comparable baseline)"
        if run["status"] == "skip":
            add("Skipped", "entire run", run["reason"] or "No skip reason supplied by the runner.")
            continue
        failed = False
        for case in run["cases"]:
            if case["status"] == "skip":
                add("Skipped", case["name"], case["reason"] or "No skip reason supplied by the client.")
            elif case["status"] == "fail":
                failed = True
                # A fully passing baseline run also establishes passing cases
                # when its client produced no named TAP results.
                status = failure_status(case["name"])
                if status == "Failure (no comparable baseline)" and old and old["status"] == "pass" and not old["cases"]:
                    status = "Regression"
                add(status, case["name"], case["reason"] or run["reason"])
        if run["status"] == "fail" and not failed:
            add(failure_status(), "entire run", run["reason"])
        present = {c["name"] for c in run["cases"]}
        for name, case in old_cases.items():
            if case["status"] == "pass" and name not in present:
                add("Not run", name, "Previously passing case absent from TAP output; no skip reason supplied.")
    present = {key(r) for r in current["runs"]}
    for old_key, old in before.items():
        if old_key not in present and old["status"] == "pass":
            rows.append("| " + " | ".join(map(cell, ("Not run", old['client'], old['relay'], f"{old['mode']} {old['target']}", "entire run", "Previously passing run absent from this report; no skip reason supplied."))) + " |")
    note = "Compared with the linked main baseline." if comparable else "No comparable main baseline is available; failures are not labelled as regressions."
    if not rows:
        return note + "\n\nNo regressions, failures, or skipped cases were reported. Successful cases are omitted."
    # If GitHub's size limit forces truncation, keep actionable changes and
    # skip reasons ahead of pre-existing failures.
    priority = ("| Regression |", "| Skipped |", "| Not run |", "| Failure", "| Existing failure |")
    rows.sort(key=lambda row: next(i for i, prefix in enumerate(priority) if row.startswith(prefix)))
    lines = [note, "", "| Result | Client | Relay | Endpoint | Case | Reason |", "|---|---|---|---|---|---|"]
    # Stay below GitHub's comment limit even when a client emits many failures.
    used = sum(map(len, lines))
    for i, row in enumerate(rows):
        if used + len(row) > 48000:
            lines.append(f"\n{len(rows) - i} additional non-passing results omitted; see the full results artifact.")
            break
        lines.append(row)
        used += len(row) + 1
    return "\n".join(lines)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("dirs", nargs="*")
    parser.add_argument("--runner-ref")
    parser.add_argument("--read-archive")
    parser.add_argument("--render", action="store_true")
    args = parser.parse_args()
    if args.read_archive:
        print(json.dumps(read_archive(args.read_archive)))
    elif args.render:
        import sys
        data = json.load(sys.stdin)
        print(render(data.get("current"), data.get("baseline")))
    else:
        print(json.dumps(build(args.dirs, args.runner_ref or "unknown")))
