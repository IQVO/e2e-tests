#!/usr/bin/env python3
"""Unit tests for scripts/check-journey-examples.py (offline, stdlib + PyYAML; no sibling is read, the specs are
synthetic strings and a throwaway git repository)."""
import importlib.util
import json
import subprocess
import tempfile
import unittest
from pathlib import Path

spec = importlib.util.spec_from_file_location("journey_examples", Path(__file__).with_name("check-journey-examples.py"))
cje = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cje)

ROOT = Path(__file__).resolve().parents[1]

SPEC = """
asyncapi: 3.0.0
components:
  messages:
    CoverageGapDetected:
      bindings:
        kafka:
          key:
            description: The coverage key, site/shift/path (the CloudEvents subject).
      examples:
        - name: opened
          payload: {type: t.CoverageGapDetected, subject: WH1/S/PICK, data: {gap_heads: 3, version: 2}}
    AssociateShiftStartedIntegration:
      description: |
        Published to the topic.
        Kafka key and `subject` are the associate id. One message per occurrence.
      examples:
        - name: clockedIn
          payload: {type: t.AssociateShiftStarted, subject: A-1, data: {associate_id: A-1}}
"""


class Slice(unittest.TestCase):
    def test_a_key_binding_is_read_from_the_binding(self):
        got = cje.slice_spec(SPEC, "workforce-scheduling", "CoverageGapDetected", "CoverageGapDetected")
        self.assertIn("CloudEvents subject", got["key_binding"])
        self.assertEqual([e["name"] for e in got["examples"]], ["opened"])

    def test_a_key_said_in_the_description_is_read_from_the_sentence(self):
        got = cje.slice_spec(SPEC, "workforce-management", "AssociateShiftStartedIntegration", "AssociateShiftStarted")
        self.assertEqual(got["key_binding"], "Kafka key and `subject` are the associate id.")
        self.assertEqual(got["message"], "AssociateShiftStarted")

    def test_a_message_the_producer_dropped_is_an_error(self):
        with self.assertRaises(KeyError):
            cje.slice_spec(SPEC, "workforce-scheduling", "NoSuchMessage", "NoSuchMessage")


def recorded_of(*messages):
    return {"messages": list(messages)}


def msg(name="CoverageGapDetected", key="k", examples=None):
    return {"repo": "r", "message": name, "key_binding": key, "examples": examples if examples is not None else [{"name": "a", "payload": {"x": 1}}]}


class Differences(unittest.TestCase):
    def test_equal_is_silent(self):
        self.assertEqual(cje.differences(recorded_of(msg()), recorded_of(msg())), [])

    def test_a_changed_example_is_named(self):
        new = msg(examples=[{"name": "a", "payload": {"x": 2}}])
        self.assertEqual(cje.differences(recorded_of(msg()), recorded_of(new)), ["r/CoverageGapDetected: example 'a' changed"])

    def test_a_changed_key_binding_is_named(self):
        self.assertEqual(cje.differences(recorded_of(msg()), recorded_of(msg(key="other"))), ["r/CoverageGapDetected: the Kafka key binding changed"])

    def test_a_removed_and_an_added_example(self):
        new = msg(examples=[{"name": "b", "payload": {}}])
        self.assertEqual(sorted(cje.differences(recorded_of(msg()), recorded_of(new))),
                         ["r/CoverageGapDetected: example 'a' was removed", "r/CoverageGapDetected: example 'b' was added"])

    def test_a_message_used_but_not_recorded_and_the_reverse(self):
        self.assertEqual(cje.differences(recorded_of(), recorded_of(msg())), ["r/CoverageGapDetected is used by the journey but not recorded"])
        self.assertEqual(cje.differences(recorded_of(msg()), recorded_of()), ["r/CoverageGapDetected is recorded but the journey no longer uses it"])


class RecordFromGit(unittest.TestCase):
    """The recording reads the producer's origin/develop (a ref), not its working tree."""

    def test_the_ref_is_read_not_the_working_tree(self):
        with tempfile.TemporaryDirectory() as tmp:
            for repo, spec_message in (("warehouse-planning", "LabourPlanCommitted"), ("workforce-scheduling", None), ("workforce-management", None)):
                d = Path(tmp) / repo
                d.mkdir()
                run = lambda *a: subprocess.run(["git", "-C", str(d), *a], check=True, capture_output=True)
                run("init", "-q", "-b", "develop")
                run("config", "user.email", "t@t")
                run("config", "user.name", "t")
                (d / "apis").mkdir()
                names = [m for r, m, _ in cje.JOURNEY_MESSAGES if r == repo]
                body = "components:\n  messages:\n" + "".join(
                    f"    {n}:\n      description: Kafka key is the subject.\n      examples:\n        - name: e\n          payload: {{subject: s, data: {{version: 1}}}}\n" for n in names)
                (d / "apis" / "asyncapi.yaml").write_text(body)
                run("add", "-A")
                run("commit", "-q", "-m", "x")
                run("update-ref", "refs/remotes/origin/develop", "HEAD")
                (d / "apis" / "asyncapi.yaml").write_text("components: {messages: {}}")  # an uncommitted edit must not be read
            got = cje.record(tmp, "origin/develop")
            self.assertEqual(len(got["messages"]), len(cje.JOURNEY_MESSAGES))
            self.assertEqual(sorted(got["recorded_from"]), ["warehouse-planning", "workforce-management", "workforce-scheduling"])


class TheRecordingInTheTree(unittest.TestCase):
    """The committed recording is well formed and covers exactly the messages the journey names."""

    def test_the_recording_covers_the_journey_messages(self):
        recorded = json.loads(cje.RECORDING.read_text())
        have = {(m["repo"], m["message"]) for m in recorded["messages"]}
        want = {(r, name) for r, _, name in cje.JOURNEY_MESSAGES}
        self.assertEqual(have, want)
        for m in recorded["messages"]:
            self.assertTrue(m["examples"], m["message"])
            self.assertIn("subject", m["key_binding"], m["message"])


if __name__ == "__main__":
    unittest.main()
