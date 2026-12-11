"""Recovery against the checked-in sample data directories.

Samples are produced by samples/make_samples.py and committed to the repo, so
these tests also cover the "same recovery twice yields the same state" and
"process keeps running" requirements on real crash artefacts.
"""

import json
import os
import shutil
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))
sys.path.insert(0, os.path.join(ROOT, "samples"))

from san.engine import Engine  # noqa: E402
import make_samples  # noqa: E402

SAMPLES = os.path.join(ROOT, "samples")


class SampleRecoveryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp(prefix="san-samples-")
        make_samples.build_cross_volume(os.path.join(cls.tmp, "cross_volume_interleaved"))
        make_samples.build_torn_tail(os.path.join(cls.tmp, "torn_tail"))
        make_samples.build_merge_residue(os.path.join(cls.tmp, "merge_residue"))

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def _load(self, name):
        path = tempfile.mkdtemp(prefix="san-sample-")
        shutil.rmtree(path)
        shutil.copytree(os.path.join(self.tmp, name), path)
        with open(os.path.join(path, "EXPECTED.json")) as fh:
            expected = json.load(fh)
        engine = Engine(path, fsync=False, checkpoint_on_recover=False)
        report = engine.start()
        return engine, report, expected

    def test_cross_volume_interleaved_out_of_order_commit(self):
        engine, report, expected = self._load("cross_volume_interleaved")
        self.assertEqual(report["commit_order"], expected["commit_order"])
        self.assertEqual(engine.get_volume("v1")["data"]["x"], expected["v1.x"])
        self.assertEqual(engine.get_volume("v2")["data"]["y"], expected["v2.y"])
        self.assertEqual(engine.commit, expected["commit"])
        self.assertEqual(report["invalidated_txns"], [])

    def test_torn_tail_reports_offset_and_invalid_txn(self):
        engine, report, expected = self._load("torn_tail")
        self.assertEqual(report["invalidated_txns"], expected["invalidated_txns"])
        self.assertIsNotNone(report["truncated_offset"])
        self.assertEqual(report["truncated"][0]["offset"], report["truncated_offset"])
        self.assertEqual(engine.get_volume("v1")["data"], expected["data"])
        self.assertEqual(engine.commit, expected["commit"])

    def test_merge_residue_cleanup_and_dedup(self):
        engine, report, expected = self._load("merge_residue")
        self.assertEqual(report["cleaned_residue"], expected["cleaned_residue"])
        self.assertEqual(engine.get_volume("v1")["data"], expected["data"])
        self.assertEqual(engine.commit, expected["commit"])
        self.assertEqual(report["replayed_txns"], expected["replayed_txns"])

    def test_repeated_recovery_is_identical_and_process_survives(self):
        for name in ("cross_volume_interleaved", "torn_tail", "merge_residue"):
            with self.subTest(name=name):
                path = tempfile.mkdtemp(prefix="san-sample-")
                shutil.rmtree(path)
                shutil.copytree(os.path.join(self.tmp, name), path)
                first = Engine(path, fsync=False, checkpoint_on_recover=False)
                first.start()
                snapshot_state = json.loads(json.dumps(first.state))
                first.close()
                # Recover three more times in-process; state must not drift.
                for _ in range(3):
                    again = Engine(path, fsync=False, checkpoint_on_recover=False)
                    report = again.start()
                    self.assertTrue(report["ok"])
                    self.assertEqual(again.state, snapshot_state)
                    self.assertEqual(report["invalidated_txns"],
                                     first.last_recovery["invalidated_txns"])
                    again.close()

    def test_committed_after_recovery_still_works(self):
        path = tempfile.mkdtemp(prefix="san-sample-")
        shutil.rmtree(path)
        shutil.copytree(os.path.join(self.tmp, "torn_tail"), path)
        engine = Engine(path, fsync=False, checkpoint_on_recover=False)
        engine.start()
        engine.register("v1", "p2", "k2")
        engine.write("v1", "p2", "k2", {"after": True})
        engine.close()
        reopened = Engine(path, fsync=False, checkpoint_on_recover=False)
        reopened.start()
        self.assertEqual(reopened.get_volume("v1")["data"], {"kept": True, "after": True})
        reopened.close()


if __name__ == "__main__":
    unittest.main()
