#!/usr/bin/env python3
"""fuzz_split.py: split the nightly's fuzz targets into shards (the fuzz-nightly.yml `plan` job).

    scripts/fuzz-smoke.sh --list | python3 scripts/fuzz_split.py [--max-per-shard 6] [--shards N] [--github-output FILE]

Input: one `<package> <FuzzTarget>` line per target (what `scripts/fuzz-smoke.sh --list` prints).
Output: a GitHub Actions matrix, `{"include": [{"shard": 1, "of": N, "count": k, "targets": "<pkg> <T>\\n..."}]}`,
printed on stdout and, with --github-output, appended to that file as `matrix=<json>` and `shards=<N>`.

Why: every target fuzzes for the full FUZZTIME (5m) and `go test -fuzz` takes ONE target per run, so a serial nightly
needs targets x 5m + builds; past ~22 targets that no longer fits a 120-minute job (last-mile-delivery was cancelled at
the timeout). Sharding keeps the 5 minutes per target and runs the shards side by side.

The split is deterministic: targets are sorted by (package, name) and cut into N contiguous, balanced chunks (sizes
differ by at most one), so targets of one package mostly share a shard and reuse its build cache. N is
ceil(targets / max-per-shard) unless --shards fixes it.

Guard: the helper fails LOUDLY (exit 1, `::error::`) when a listed target is not assigned to exactly one shard, when
a shard would exceed --max-per-shard, or when the list is empty or malformed: a silently dropped target would never be
fuzzed again, and nobody would notice from a green nightly.
"""
from __future__ import annotations

import argparse
import json
import math
import sys


def parse(lines: list[str]) -> list[tuple[str, str]]:
    targets: list[tuple[str, str]] = []
    for n, raw in enumerate(lines, 1):
        line = raw.strip()
        if not line:
            continue
        parts = line.split()
        if len(parts) != 2 or not parts[1].startswith("Fuzz"):
            raise ValueError(f"line {n}: want `<package> <FuzzTarget>`, got {line!r}")
        targets.append((parts[0], parts[1]))
    if not targets:
        raise ValueError("no fuzz targets on stdin (fleet rule: every service has at least one)")
    dupes = sorted({t for t in targets if targets.count(t) > 1})
    if dupes:
        raise ValueError(f"target listed twice: {dupes}")
    return targets


def split(targets: list[tuple[str, str]], max_per_shard: int, shards: int | None = None) -> list[list[tuple[str, str]]]:
    if max_per_shard < 1:
        raise ValueError("--max-per-shard must be >= 1")
    ordered = sorted(targets)
    n = shards if shards else math.ceil(len(ordered) / max_per_shard)
    n = max(1, min(n, len(ordered)))
    base, extra = divmod(len(ordered), n)
    out, i = [], 0
    for s in range(n):
        size = base + (1 if s < extra else 0)
        out.append(ordered[i:i + size])
        i += size
    return out


def check(targets: list[tuple[str, str]], shards: list[list[tuple[str, str]]], max_per_shard: int) -> None:
    """The guard: every listed target sits in exactly one shard, no shard is empty or over budget."""
    where: dict[tuple[str, str], list[int]] = {}
    for s, chunk in enumerate(shards, 1):
        for t in chunk:
            where.setdefault(t, []).append(s)
    unassigned = [t for t in targets if t not in where]
    twice = {t: s for t, s in where.items() if len(s) > 1}
    unknown = [t for t in where if t not in set(targets)]
    problems = []
    if unassigned:
        problems.append("not assigned to any shard: " + ", ".join(f"{p} {n}" for p, n in unassigned))
    if twice:
        problems.append("assigned to more than one shard: " + ", ".join(f"{p} {n} -> {s}" for (p, n), s in twice.items()))
    if unknown:
        problems.append("assigned but never listed: " + ", ".join(f"{p} {n}" for p, n in unknown))
    for s, chunk in enumerate(shards, 1):
        if not chunk:
            problems.append(f"shard {s} is empty")
        if len(chunk) > max_per_shard:
            problems.append(f"shard {s} has {len(chunk)} targets, over the budget of {max_per_shard}")
    if problems:
        raise ValueError("; ".join(problems))


def matrix(shards: list[list[tuple[str, str]]]) -> dict:
    return {"include": [{"shard": s, "of": len(shards), "count": len(c), "targets": "\n".join(f"{p} {n}" for p, n in c)}
                        for s, c in enumerate(shards, 1)]}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--max-per-shard", type=int, default=6,
                    help="targets per shard (default 6: 6 x 5m + builds stays near half of a 60-minute shard timeout)")
    ap.add_argument("--shards", type=int, default=None, help="fixed shard count (default: from --max-per-shard)")
    ap.add_argument("--github-output", default=None, help="append matrix=<json> and shards=<N> to this file")
    a = ap.parse_args(argv)
    try:
        targets = parse(sys.stdin.read().splitlines())
        max_per = a.max_per_shard
        if a.shards:
            max_per = max(max_per, math.ceil(len(targets) / a.shards))
        shards = split(targets, a.max_per_shard, a.shards)
        check(targets, shards, max_per)
    except ValueError as e:
        print(f"::error::fuzz_split: {e}", file=sys.stderr)
        return 1
    m = matrix(shards)
    for s in m["include"]:
        print(f"shard {s['shard']}/{s['of']}: {s['count']} target(s)", file=sys.stderr)
        for t in s["targets"].splitlines():
            print(f"  {t}", file=sys.stderr)
    blob = json.dumps(m, separators=(",", ":"))
    print(blob)
    if a.github_output:
        with open(a.github_output, "a", encoding="utf-8") as f:
            f.write(f"matrix={blob}\nshards={len(shards)}\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
