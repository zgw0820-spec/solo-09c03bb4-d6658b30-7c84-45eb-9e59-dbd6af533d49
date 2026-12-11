"""Tests for the checked-in SANB block-stream fixtures and their generator.

The bad-stream samples must report the exact byte offset and reason recorded
in EXPECTED.json, and regenerating them with samples/make_block_samples.py
must reproduce the committed fixtures byte-for-byte.
"""

import hashlib
import json
import os
import shutil
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))
sys.path.insert(0, os.path.join(ROOT, "samples"))

from san.blockstream import parse_stream, BlockStreamError, BLOCK_SIZE  # noqa: E402
import make_block_samples  # noqa: E402

SAMPLES = os.path.join(ROOT, "samples", "block_streams")


class BlockSampleTests(unittest.TestCase):
    def test_committed_fixtures_match_expected(self):
        with open(os.path.join(SAMPLES, "EXPECTED.json")) as fh:
            expected = json.load(fh)
        self.assertEqual(expected["block_limit"], 64)
        for name, meta in expected["cases"].items():
            path = os.path.join(SAMPLES, name)
            self.assertTrue(os.path.exists(path), name)
            with open(path, "rb") as fh:
                data = fh.read()
            self.assertEqual(len(data), meta["size"], name)
            if meta.get("ok"):
                plan = parse_stream(__import__("io").BytesIO(data),
                                    block_limit=expected["block_limit"])
                self.assertEqual(len(plan.segments), meta["segments"])
                self.assertEqual([s.instr for s in plan.segments], meta["instructions"])
                continue
            with self.assertRaises(BlockStreamError) as ctx:
                parse_stream(__import__("io").BytesIO(data),
                             block_limit=expected["block_limit"])
            self.assertEqual(ctx.exception.offset, meta["offset"], name)
            self.assertEqual(ctx.exception.reason, meta["reason"], name)

    def test_generator_reproduces_fixtures(self):
        out = tempfile.mkdtemp(prefix="san-block-samples-")
        try:
            expected = make_block_samples.build_block_samples(out)
            for name, meta in expected["cases"].items():
                committed = os.path.join(SAMPLES, name)
                generated = os.path.join(out, name)
                if not os.path.exists(committed):
                    continue
                with open(committed, "rb") as a, open(generated, "rb") as b:
                    self.assertEqual(
                        hashlib.sha256(a.read()).hexdigest(),
                        hashlib.sha256(b.read()).hexdigest(),
                        "%s differs from regenerated output" % name,
                    )
        finally:
            shutil.rmtree(out, ignore_errors=True)

    def test_legal_sample_commits_after_seeding_compare_current(self):
        from san.engine import Engine
        from san.blockstream import INSTR_WRITE, build_stream
        tmp = tempfile.mkdtemp(prefix="san-block-sample-engine-")
        engine = None
        try:
            engine = Engine(tmp, fsync=False)
            engine.start()
            engine.create_volume("v1", block_count=64)
            engine.register("v1", "p1", "k1")
            # The legal fixture's compare-write expects pattern seed 2 at b16.
            current16 = make_block_samples._pattern(2, BLOCK_SIZE)
            engine.commit_block_stream(
                "v1", "p1", "k1",
                build_stream([(INSTR_WRITE, 16, 1, current16)], block_limit=64))
            with open(os.path.join(SAMPLES, "legal.sanb"), "rb") as fh:
                report = engine.commit_block_stream("v1", "p1", "k1", fh)
            self.assertEqual(report["segments"], 3)
            self.assertEqual(
                engine.read_blocks("v1", 0, 2),
                make_block_samples._pattern(1, 2 * BLOCK_SIZE),
            )
            self.assertEqual(engine.read_blocks("v1", 8, 1), b"\x00" * BLOCK_SIZE)
            self.assertEqual(
                engine.read_blocks("v1", 16, 1),
                make_block_samples._pattern(3, BLOCK_SIZE),
            )
        finally:
            if engine is not None:
                engine.close()
            shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
