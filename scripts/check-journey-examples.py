#!/usr/bin/env python3
"""check-journey-examples.py -- the producer-contract gate of the scheduling journey.

The journey (features/scheduling_journey.feature) asserts on real Kafka messages: type, source, subject, key,
data schema and version. Those expectations live in internal/schedjourney and are proven offline against the
PRODUCERS' OWN EXAMPLES, recorded in internal/schedjourney/testdata/producer-examples.json. This script keeps
that recording honest:

    python3 scripts/check-journey-examples.py              # fail when a producer's origin/develop differs
    python3 scripts/check-journey-examples.py --write      # re-record from the producers (the refresh)
    python3 scripts/check-journey-examples.py --ref HEAD   # read the producers at another ref (CI clones)

What is compared, per message: the Kafka key binding (the sentence that says the key is the subject) and every
example (name and payload). Nothing else in a producer's AsyncAPI is read, so an unrelated edit of a spec never
turns this red; the whole spec is NOT copied (three specs are about 400 KB), only the slice the journey uses.
The producers are the sibling repos under REPOS_ROOT (default: the parent of this checkout, as env.sh does).

Stdlib plus PyYAML (already needed by check-coverage-manifest.py). Exit status 1 on any difference.
"""
import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
from pathlib import Path

import yaml

HARNESS_ROOT = Path(__file__).resolve().parents[1]
RECORDING = HARNESS_ROOT / "internal" / "schedjourney" / "testdata" / "producer-examples.json"
SPEC = "apis/asyncapi.yaml"

# (producer repo, message name in the producer's spec, name the journey calls it)
JOURNEY_MESSAGES = [
    ("warehouse-planning", "LabourPlanCommitted", "LabourPlanCommitted"),
    ("workforce-scheduling", "ShiftScheduled", "ShiftScheduled"),
    ("workforce-scheduling", "SchedulePublished", "SchedulePublished"),
    ("workforce-scheduling", "AssociateScheduled", "AssociateScheduled"),
    ("workforce-scheduling", "CoverageGapDetected", "CoverageGapDetected"),
    ("workforce-scheduling", "FlexOfferOpened", "FlexOfferOpened"),
    ("workforce-scheduling", "FlexOfferAccepted", "FlexOfferAccepted"),
    ("workforce-scheduling", "FlexOfferClosed", "FlexOfferClosed"),
    ("workforce-scheduling", "ScheduleAdherenceMissed", "ScheduleAdherenceMissed"),
    # workforce-management publishes two messages of this type: the integration one (topic
    # warehouse.workforce.events, carries site_code) is the one workforce-scheduling consumes.
    ("workforce-management", "AssociateShiftStartedIntegration", "AssociateShiftStarted"),
]


def git(repo_dir, *args):
    return subprocess.run(["git", "-C", str(repo_dir), *args], check=True, capture_output=True).stdout


def key_statement(msg):
    """What the producer says the Kafka key is: the key binding's description, or, for a producer that says it in
    the message description (warehouse-planning, workforce-management), the sentences naming the Kafka key."""
    binding = (((msg.get("bindings") or {}).get("kafka") or {}).get("key") or {}).get("description", "")
    if binding:
        return binding
    flat = " ".join(str(msg.get("description", "")).split())
    return " ".join(s for s in re.split(r"(?<=[.])\s+", flat) if "Kafka key" in s)


def slice_spec(spec_text, repo, spec_message, name):
    """The part of one producer's spec the journey depends on."""
    spec = yaml.safe_load(spec_text)
    msg = spec["components"]["messages"].get(spec_message)
    if msg is None:
        raise KeyError(f"{repo}: no message {spec_message} in {SPEC}")
    key = key_statement(msg)
    examples = [{"name": ex["name"], "payload": ex["payload"]} for ex in msg.get("examples", [])]
    return {"repo": repo, "message": name, "spec_message": spec_message, "key_binding": key, "examples": examples}


def record(repos_root, ref):
    messages, sources = [], {}
    for repo, spec_message, name in JOURNEY_MESSAGES:
        repo_dir = Path(repos_root) / repo
        text = git(repo_dir, "show", f"{ref}:{SPEC}")
        if repo not in sources:
            sources[repo] = {"ref": ref, "commit": git(repo_dir, "rev-parse", ref).decode().strip(),
                             "spec": SPEC, "spec_sha256": hashlib.sha256(text).hexdigest()}
        messages.append(slice_spec(text, repo, spec_message, name))
    return {"recorded_from": sources, "messages": messages}


def differences(recorded, current):
    """Human-readable differences between the recording and the producers now (empty = equal)."""
    out = []
    have = {(m["repo"], m["message"]): m for m in recorded.get("messages", [])}
    for m in current["messages"]:
        old = have.pop((m["repo"], m["message"]), None)
        if old is None:
            out.append(f"{m['repo']}/{m['message']} is used by the journey but not recorded")
            continue
        if old["key_binding"] != m["key_binding"]:
            out.append(f"{m['repo']}/{m['message']}: the Kafka key binding changed")
        old_ex = {e["name"]: e["payload"] for e in old["examples"]}
        new_ex = {e["name"]: e["payload"] for e in m["examples"]}
        for n in sorted(set(old_ex) | set(new_ex)):
            if n not in new_ex:
                out.append(f"{m['repo']}/{m['message']}: example {n!r} was removed")
            elif n not in old_ex:
                out.append(f"{m['repo']}/{m['message']}: example {n!r} was added")
            elif old_ex[n] != new_ex[n]:
                out.append(f"{m['repo']}/{m['message']}: example {n!r} changed")
    for repo, name in sorted(have):
        out.append(f"{repo}/{name} is recorded but the journey no longer uses it")
    return out


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    ap.add_argument("--write", action="store_true", help="re-record from the producers instead of comparing")
    ap.add_argument("--ref", default="origin/develop", help="the producers' ref to read (default origin/develop)")
    ap.add_argument("--repos-root", default=os.environ.get("REPOS_ROOT") or str(HARNESS_ROOT.parent))
    ap.add_argument("--list-repos", action="store_true", help="print the producer repos this gate reads")
    args = ap.parse_args(argv)
    if args.list_repos:
        print("\n".join(sorted({r for r, _, _ in JOURNEY_MESSAGES})))
        return 0
    current = record(args.repos_root, args.ref)
    if args.write:
        RECORDING.parent.mkdir(parents=True, exist_ok=True)
        RECORDING.write_text(json.dumps(current, indent=1, sort_keys=True, ensure_ascii=False) + "\n")
        print(f"recorded {len(current['messages'])} messages from {', '.join(sorted(current['recorded_from']))} at {args.ref} -> {RECORDING.relative_to(HARNESS_ROOT)}")
        return 0
    recorded = json.loads(RECORDING.read_text())
    diffs = differences(recorded, current)
    for d in diffs:
        print(f"STALE {d}", file=sys.stderr)
    if diffs:
        print(f"{len(diffs)} difference(s): the producers moved; re-record with `python3 scripts/check-journey-examples.py --write` and read the diff", file=sys.stderr)
        return 1
    print(f"journey examples equal the producers' {args.ref} ({len(current['messages'])} messages)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
