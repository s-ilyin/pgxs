#!/usr/bin/env python3
"""Check total and changed-line statement coverage for a Go coverprofile."""

import argparse
import os
import re
import subprocess
import sys
from collections import defaultdict

ZERO_SHA_RE = re.compile(r"^0+$")
HUNK_RE = re.compile(r"^@@ -\d+(?:,\d+)? \+(\d+)(?:,(\d+))? @@")


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", default="coverage.out", help="path to Go coverprofile")
    parser.add_argument(
        "--min-total",
        default=None,
        help="minimum total coverage in percent (env COVERAGE_MIN_TOTAL, default 90)",
    )
    parser.add_argument(
        "--min-diff",
        default=None,
        help="minimum changed statements coverage in percent (env COVERAGE_MIN_DIFF, default 80)",
    )
    parser.add_argument(
        "--base",
        default=None,
        help="git ref for diff coverage (env COVERAGE_BASE_REF); empty disables diff check",
    )
    return parser.parse_args()


def threshold(value, env_name, default):
    raw = value if value is not None else os.environ.get(env_name, default)
    try:
        result = float(raw)
    except ValueError:
        raise SystemExit(f"invalid {env_name} threshold {raw!r}: expected a number")
    if result < 0 or result > 100:
        raise SystemExit(f"invalid {env_name} threshold {raw!r}: expected 0..100")
    return result


def read_module_path():
    try:
        with open("go.mod", encoding="utf-8") as f:
            for line in f:
                if line.startswith("module "):
                    return line.split()[1].strip()
    except OSError as exc:
        raise SystemExit(f"cannot read go.mod: {exc}")
    raise SystemExit("go.mod does not contain a module line")


def parse_profile(path, module):
    blocks = defaultdict(list)
    total_statements = 0
    covered_statements = 0

    try:
        with open(path, encoding="utf-8") as f:
            for line_number, raw in enumerate(f, 1):
                line = raw.strip()
                if not line or line.startswith("mode:"):
                    continue

                parts = line.rsplit(" ", 2)
                if len(parts) != 3:
                    raise SystemExit(f"{path}:{line_number}: invalid coverprofile line")
                location, statements_raw, count_raw = parts
                if ":" not in location:
                    raise SystemExit(f"{path}:{line_number}: invalid coverprofile location")

                file_path, span = location.rsplit(":", 1)
                if file_path.startswith(module + "/"):
                    rel_path = file_path[len(module) + 1 :]
                else:
                    rel_path = file_path

                try:
                    start_span, end_span = span.split(",", 1)
                    start_line = int(start_span.split(".", 1)[0])
                    end_line = int(end_span.split(".", 1)[0])
                    statements = int(statements_raw)
                    count = int(count_raw)
                except ValueError:
                    raise SystemExit(f"{path}:{line_number}: invalid coverprofile fields")

                covered = count > 0
                blocks[rel_path].append((start_line, end_line, statements, covered))
                total_statements += statements
                if covered:
                    covered_statements += statements
    except OSError as exc:
        raise SystemExit(f"cannot read coverage profile {path}: {exc}")

    if total_statements == 0:
        raise SystemExit(f"coverage profile {path} has no statements")
    return blocks, total_statements, covered_statements


def merge_ranges(ranges):
    merged = []
    for start, end in sorted(ranges):
        if merged and start <= merged[-1][1] + 1:
            merged[-1] = (merged[-1][0], max(merged[-1][1], end))
        else:
            merged.append((start, end))
    return merged


def parse_git_diff(output):
    changes = defaultdict(list)
    current_file = None

    for line in output.splitlines():
        if line.startswith("diff --git "):
            current_file = None
        elif line.startswith("+++ b/"):
            current_file = line[len("+++ b/") :]
        elif line.startswith("+++ "):
            current_file = None
        elif current_file and line.startswith("@@ "):
            match = HUNK_RE.match(line)
            if not match:
                continue
            start = int(match.group(1))
            length = int(match.group(2)) if match.group(2) is not None else 1
            if length > 0:
                changes[current_file].append((start, start + length - 1))

    return {path: merge_ranges(ranges) for path, ranges in changes.items()}


def changed_lines(base):
    proc = subprocess.run(
        [
            "git",
            "diff",
            "--no-renames",
            "--unified=0",
            "--no-color",
            "--diff-filter=AM",
            base,
            "--",
            "*.go",
        ],
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        raise SystemExit(f"git diff against {base!r} failed: {proc.stderr.strip()}")
    return parse_git_diff(proc.stdout)


def intersect(block_start, block_end, ranges):
    for start, end in ranges:
        if block_start <= end and block_end >= start:
            return True
    return False


def diff_coverage(blocks, changes):
    matched_statements = 0
    covered_statements = 0
    matched_files = 0
    uncovered_blocks = []

    for path, ranges in sorted(changes.items()):
        file_blocks = blocks.get(path)
        if not file_blocks:
            continue
        file_matched = False
        for start_line, end_line, statements, covered in file_blocks:
            if not intersect(start_line, end_line, ranges):
                continue
            file_matched = True
            matched_statements += statements
            if covered:
                covered_statements += statements
            else:
                uncovered_blocks.append((path, start_line, end_line))
        if file_matched:
            matched_files += 1

    return matched_statements, covered_statements, matched_files, uncovered_blocks


def resolve_base(base):
    if not base or ZERO_SHA_RE.match(base):
        return None
    proc = subprocess.run(
        ["git", "rev-parse", "--verify", "--quiet", base + "^{commit}"],
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        raise SystemExit(f"cannot resolve coverage base ref {base!r}")
    return base


def main():
    args = parse_args()
    min_total = threshold(args.min_total, "COVERAGE_MIN_TOTAL", "90")
    min_diff = threshold(args.min_diff, "COVERAGE_MIN_DIFF", "80")
    base_raw = args.base if args.base is not None else os.environ.get("COVERAGE_BASE_REF", "")

    module = read_module_path()
    blocks, total_statements, covered_statements = parse_profile(args.profile, module)

    total_pct = covered_statements / total_statements * 100
    total_ok = total_pct >= min_total
    print(
        f"Total coverage: {total_pct:.2f}% "
        f"({covered_statements}/{total_statements} statements, min {min_total:.2f}%) "
        f"[{'OK' if total_ok else 'FAIL'}]"
    )

    diff_ok = True
    base = resolve_base(base_raw.strip())
    if base is None:
        print("Diff coverage: skipped (base ref is not set)")
    else:
        changes = changed_lines(base)
        matched, covered, files, uncovered = diff_coverage(blocks, changes)
        if matched == 0:
            print("Diff coverage: n/a (no executable changed statements)")
        else:
            diff_pct = covered / matched * 100
            diff_ok = diff_pct >= min_diff
            print(
                f"Diff coverage: {diff_pct:.2f}% "
                f"({covered}/{matched} changed statements in {files} files, "
                f"min {min_diff:.2f}%) [{'OK' if diff_ok else 'FAIL'}]"
            )
            if not diff_ok:
                for path, start_line, end_line in uncovered[:20]:
                    print(f"  uncovered changed block: {path}:{start_line}-{end_line}")

    sys.exit(0 if total_ok and diff_ok else 1)


if __name__ == "__main__":
    main()
