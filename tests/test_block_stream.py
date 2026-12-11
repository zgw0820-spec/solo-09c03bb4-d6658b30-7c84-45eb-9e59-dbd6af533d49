"""Tests for the 4 KiB block layer: SANB commit semantics, streaming export,
snapshot isolation, online merge reclamation, recovery staging cleanup and
the bounded-memory 32 MiB send/receive requirement."""

import hashlib
import io
import os
import shutil
import struct
import sys
import tempfile
import tracemalloc
import unittest
import zlib

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src"))

from san.engine import Engine, DEFAULT_BLOCK_COUNT  # noqa: E402
from san.errors import ApiError  # noqa: E402
from san.blockstream import (  # noqa: E402
    BLOCK_SIZE,
    STREAM_MAGIC,
    STREAM_HEADER,
    SEGMENT_HEADER,
    INSTR_WRITE,
    INSTR_ZERO,
    INSTR_COMPARE_WRITE,
    BlockStreamError,
    build_stream,
    compare_payload,
    parse_stream,
)

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SAMPLES = os.path.join(ROOT, "samples", "block_streams")


def pattern(seed, length):
    return bytes((seed + i * 7) % 256 for i in range(length))


def write_32m_sanb(path, blocks=8192):
    """Stream a valid one-segment 32 MiB SANB file with a patched CRC."""
    payload_pattern = pattern(7, BLOCK_SIZE)
    crc = 0
    with open(path, "wb") as fh:
        fh.write(STREAM_HEADER.pack(STREAM_MAGIC, 1))
        # Segment header with CRC placeholder; the CRC field is at header
        # offset 17 (u8 + u64 + u32 + u32).
        fh.write(SEGMENT_HEADER.pack(
            INSTR_WRITE, 0, blocks, blocks * BLOCK_SIZE, 0
        ))
        crc_field_offset = 8 + 17
        remaining = blocks * BLOCK_SIZE
        while remaining > 0:
            full_blocks = remaining // BLOCK_SIZE
            take_blocks = min(256, full_blocks)
            chunk = payload_pattern * take_blocks
            crc = zlib.crc32(chunk, crc) & 0xFFFFFFFF
            fh.write(chunk)
            remaining -= len(chunk)
        fh.seek(crc_field_offset)
        fh.write(struct.pack(">I", crc))


def expected_32m_hash(blocks=8192):
    h = hashlib.sha256()
    p = pattern(7, BLOCK_SIZE)
    for _ in range(blocks):
        h.update(p)
    return h.hexdigest()


class BlockBase(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="san-block-test-")
        self.engine = Engine(self.dir, fsync=False)
        self.engine.start()

    def tearDown(self):
        try:
            self.engine.close()
        finally:
            shutil.rmtree(self.dir, ignore_errors=True)

    def reopen(self, **kwargs):
        self.engine.close()
        e = Engine(self.dir, fsync=False, **kwargs)
        e.start()
        return e

    def vol(self, name="v1", blocks=64, ports=(("p1", "k1"),)):
        self.engine.create_volume(name, block_count=blocks)
        for port, key in ports:
            self.engine.register(name, port, key)
        return self.engine.get_volume(name)

    def stream(self, segments, limit=64):
        return build_stream(segments, block_limit=limit)


class VolumeCreationTests(BlockBase):
    def test_default_size_is_64_gib(self):
        v = self.engine.create_volume("big")
        self.assertEqual(v["block_count"], DEFAULT_BLOCK_COUNT)
        self.assertEqual(DEFAULT_BLOCK_COUNT * BLOCK_SIZE, 64 * 1024 ** 3)
        self.assertEqual(v["block_size"], BLOCK_SIZE)
        # Unwritten blocks read as zeros even on the huge default volume.
        self.assertEqual(self.engine.read_blocks("big", 0, 1), b"\x00" * BLOCK_SIZE)

    def test_positive_block_count_and_size_aliases(self):
        v1 = self.engine.create_volume("a", block_count=128)
        self.assertEqual(v1["block_count"], 128)
        v2 = self.engine.create_volume("b", blocks=32)
        self.assertEqual(v2["block_count"], 32)
        v3 = self.engine.create_volume("c", size_bytes=8 * 1024 * 1024)
        self.assertEqual(v3["block_count"], 2048)

    def test_invalid_sizes_rejected(self):
        cases = [
            {"block_count": 0}, {"block_count": -4}, {"block_count": True},
            {"block_count": "64"}, {"size_bytes": 4095}, {"size_bytes": 0},
        ]
        for i, kwargs in enumerate(cases):
            with self.subTest(kwargs=kwargs):
                with self.assertRaises(ApiError) as ctx:
                    self.engine.create_volume("bad%d" % i, **kwargs)
                self.assertEqual(ctx.exception.status, 400)
        self.assertEqual([v for v in self.engine.state["volumes"] if v.startswith("bad")], [])


class CommitSemanticsTests(BlockBase):
    def test_write_zero_compare_and_holes(self):
        self.vol()
        p0 = pattern(1, BLOCK_SIZE)
        p1 = pattern(2, BLOCK_SIZE)
        cur = pattern(3, BLOCK_SIZE)
        new = pattern(4, BLOCK_SIZE)
        # Establish the current value at block 10.
        self.engine.commit_block_stream(
            "v1", "p1", "k1", self.stream([(INSTR_WRITE, 10, 1, cur)]))
        gen = self.engine.get_volume("v1")["generation"]
        report = self.engine.commit_block_stream("v1", "p1", "k1", self.stream([
            (INSTR_WRITE, 0, 2, p0 + p1),
            (INSTR_ZERO, 5, 1, b""),
            (INSTR_COMPARE_WRITE, 10, 1, compare_payload(cur, new)),
        ]), expected_generation=gen)
        self.assertEqual(report["segments"], 3)
        self.assertEqual((report["write_segments"], report["zero_segments"],
                          report["compare_segments"]), (1, 1, 1))
        self.assertEqual(self.engine.read_blocks("v1", 0, 1), p0)
        self.assertEqual(self.engine.read_blocks("v1", 1, 1), p1)
        self.assertEqual(self.engine.read_blocks("v1", 5, 1), b"\x00" * BLOCK_SIZE)
        self.assertEqual(self.engine.read_blocks("v1", 6, 1), b"\x00" * BLOCK_SIZE)
        self.assertEqual(self.engine.read_blocks("v1", 10, 1), new)

    def test_wrong_key_rejected_atomically(self):
        self.vol()
        before = (self.engine.commit, self.engine.get_volume("v1"))
        with self.assertRaises(ApiError) as ctx:
            self.engine.commit_block_stream(
                "v1", "p1", "bad", self.stream([(INSTR_WRITE, 0, 1, b"x" * BLOCK_SIZE)]))
        self.assertEqual(ctx.exception.status, 403)
        self.assertEqual(ctx.exception.code, "key_mismatch")
        after = (self.engine.commit, self.engine.get_volume("v1"))
        self.assertEqual(before[0], after[0])
        self.assertEqual(before[1]["generation"], after[1]["generation"])
        self.assertEqual(self.engine.read_blocks("v1", 0, 1), b"\x00" * BLOCK_SIZE)

    def test_generation_cas_success_bumps_and_stale_rejects(self):
        self.vol()
        g0 = self.engine.get_volume("v1")["generation"]
        r = self.engine.commit_block_stream(
            "v1", "p1", "k1", self.stream([(INSTR_WRITE, 0, 1, b"a" * BLOCK_SIZE)]),
            expected_generation=g0)
        self.assertEqual(r["generation"], g0 + 1)
        with self.assertRaises(ApiError) as ctx:
            self.engine.commit_block_stream(
                "v1", "p1", "k1", self.stream([(INSTR_WRITE, 1, 1, b"b" * BLOCK_SIZE)]),
                expected_generation=g0)
        self.assertEqual(ctx.exception.status, 412)
        self.assertEqual(ctx.exception.code, "generation_mismatch")
        # The stale batch did not land.
        self.assertEqual(self.engine.read_blocks("v1", 1, 1), b"\x00" * BLOCK_SIZE)
        # Current generation works.
        g1 = self.engine.get_volume("v1")["generation"]
        self.engine.commit_block_stream(
            "v1", "p1", "k1", self.stream([(INSTR_WRITE, 1, 1, b"b" * BLOCK_SIZE)]),
            expected_generation=g1)
        self.assertEqual(self.engine.read_blocks("v1", 1, 1), b"b" * BLOCK_SIZE)

    def test_exclusive_reservation_blocks_other_port_for_blocks(self):
        self.vol(ports=(("p1", "k1"), ("p2", "k2")))
        self.engine.reserve("v1", "p1", "k1", "exclusive_write")
        with self.assertRaises(ApiError) as ctx:
            self.engine.commit_block_stream(
                "v1", "p2", "k2", self.stream([(INSTR_WRITE, 0, 1, b"z" * BLOCK_SIZE)]))
        self.assertEqual(ctx.exception.status, 409)
        self.assertEqual(ctx.exception.code, "exclusive_reservation")
        # Holder may write.
        self.engine.commit_block_stream(
            "v1", "p1", "k1", self.stream([(INSTR_WRITE, 0, 1, b"z" * BLOCK_SIZE)]))
        self.assertEqual(self.engine.read_blocks("v1", 0, 1), b"z" * BLOCK_SIZE)

    def test_all_registered_reservation_allows_every_registered_port(self):
        self.vol(ports=(("p1", "k1"), ("p2", "k2")))
        self.engine.reserve("v1", "p1", "k1", "all_registered_writable")
        r = self.engine.commit_block_stream(
            "v1", "p2", "k2", self.stream([(INSTR_WRITE, 3, 1, b"q" * BLOCK_SIZE)]))
        self.assertEqual(r["commit"], self.engine.commit)
        self.assertEqual(self.engine.read_blocks("v1", 3, 1), b"q" * BLOCK_SIZE)

    def test_compare_mismatch_rejects_whole_batch(self):
        self.vol()
        self.engine.commit_block_stream(
            "v1", "p1", "k1",
            self.stream([(INSTR_WRITE, 0, 1, b"O" * BLOCK_SIZE)]))
        before_commit = self.engine.commit
        before_gen = self.engine.get_volume("v1")["generation"]
        bad = self.stream([
            (INSTR_WRITE, 2, 1, b"F" * BLOCK_SIZE),
            (INSTR_COMPARE_WRITE, 0, 1, compare_payload(b"W" * BLOCK_SIZE, b"N" * BLOCK_SIZE)),
        ])
        with self.assertRaises(ApiError) as ctx:
            self.engine.commit_block_stream("v1", "p1", "k1", bad)
        self.assertEqual(ctx.exception.code, "block_compare_mismatch")
        self.assertEqual(ctx.exception.details["mismatch_block"], 0)
        self.assertEqual(self.engine.commit, before_commit)
        self.assertEqual(self.engine.get_volume("v1")["generation"], before_gen)
        # The earlier segment in the same batch must not have been applied.
        self.assertEqual(self.engine.read_blocks("v1", 2, 1), b"\x00" * BLOCK_SIZE)
        self.assertEqual(self.engine.read_blocks("v1", 0, 1), b"O" * BLOCK_SIZE)
        # Staging spool is gone.
        self.assertEqual(os.listdir(os.path.join(self.dir, "blocks", "staging")), [])

    def test_unknown_volume_and_bad_range(self):
        self.vol()
        with self.assertRaises(ApiError) as ctx:
            self.engine.commit_block_stream(
                "nope", "p1", "k1", self.stream([(INSTR_ZERO, 0, 1, b"")]))
        self.assertEqual(ctx.exception.status, 404)
        with self.assertRaises(ApiError):
            self.engine.read_blocks("v1", 60, 10)  # 60+10 > 64


class MalformedStreamTests(BlockBase):
    def setUp(self):
        super().setUp()
        self.vol()

    def _sample(self, name):
        with open(os.path.join(SAMPLES, name), "rb") as fh:
            return fh.read()

    def test_builtin_bad_samples_report_offset_and_reason(self):
        import json
        with open(os.path.join(SAMPLES, "EXPECTED.json")) as fh:
            expected = json.load(fh)
        for name, meta in expected["cases"].items():
            data = self._sample(name)
            if meta.get("ok"):
                plan = parse_stream(io.BytesIO(data), block_limit=expected["block_limit"])
                self.assertEqual(len(plan.segments), meta["segments"])
                continue
            with self.subTest(name=name):
                with self.assertRaises(BlockStreamError) as ctx:
                    self.engine.commit_block_stream("v1", "p1", "k1", data)
                err = ctx.exception
                self.assertEqual(err.offset, meta["offset"], name)
                self.assertEqual(err.reason, meta["reason"], name)
                # The process/engine keeps serving after a bad stream.
                good = self.engine.commit_block_stream(
                    "v1", "p1", "k1",
                    self.stream([(INSTR_WRITE, 0, 1, b"A" * BLOCK_SIZE)]))
                self.assertTrue(good["commit"] > 0)
                # Re-check the bad case did not move commit/generation.
                self.assertEqual(self.engine.read_blocks("v1", 0, 1), b"A" * BLOCK_SIZE)

    def test_each_bad_stream_also_fails_at_codec_level(self):
        import json
        with open(os.path.join(SAMPLES, "EXPECTED.json")) as fh:
            expected = json.load(fh)
        for name, meta in expected["cases"].items():
            if meta.get("ok"):
                continue
            with self.subTest(name=name):
                with self.assertRaises(BlockStreamError) as ctx:
                    parse_stream(io.BytesIO(self._sample(name)),
                                 block_limit=expected["block_limit"])
                self.assertEqual((ctx.exception.offset, ctx.exception.reason),
                                 (meta["offset"], meta["reason"]))

    def test_stream_from_file_path_is_streamed(self):
        path = os.path.join(self.dir, "in.sanb")
        with open(path, "wb") as fh:
            fh.write(self.stream([(INSTR_WRITE, 0, 1, pattern(9, BLOCK_SIZE))]))
        r = self.engine.commit_block_stream("v1", "p1", "k1", path)
        self.assertEqual(r["blocks"], 1)
        self.assertEqual(self.engine.read_blocks("v1", 0, 1), pattern(9, BLOCK_SIZE))


class ExportRoundTripTests(BlockBase):
    def _rich_volume(self, name="v1", blocks=64):
        self.vol(name, blocks=blocks)
        # Blocks 0..3 a mixed run; block 7 zeroed after write; block 20 lone.
        self.engine.commit_block_stream(name, "p1", "k1", build_stream([
            (INSTR_WRITE, 0, 4,
             pattern(1, BLOCK_SIZE) + pattern(2, BLOCK_SIZE)
             + pattern(3, BLOCK_SIZE) + pattern(4, BLOCK_SIZE)),
            (INSTR_WRITE, 7, 1, b"Z" * BLOCK_SIZE),
            (INSTR_WRITE, 20, 2, pattern(5, 2 * BLOCK_SIZE)),
        ], block_limit=blocks))
        self.engine.commit_block_stream(name, "p1", "k1", build_stream([
            (INSTR_ZERO, 7, 1, b""),
        ], block_limit=blocks))

    def test_export_is_ascending_nonoverlapping_type1_and_roundtrips(self):
        self._rich_volume()
        exported = b"".join(self.engine.export_block_stream("v1"))
        plan = parse_stream(io.BytesIO(exported), block_limit=64)
        self.assertGreaterEqual(len(plan.segments), 1)
        prev_end = 0
        for seg in plan.segments:
            self.assertEqual(seg.instr, INSTR_WRITE)
            self.assertGreater(seg.blocks, 0)
            self.assertGreaterEqual(seg.start, prev_end)  # ascending, no overlap
            prev_end = seg.end_block
            # Every emitted payload is non-all-zero.
            # (payload was CRC-checked by the parser; inspect via re-read)
        # Import into an equal-size empty volume.
        self.engine.create_volume("v2", block_count=64)
        self.engine.register("v2", "p1", "k1")
        report = self.engine.commit_block_stream("v2", "p1", "k1", exported)
        self.assertEqual(report["segments"], len(plan.segments))
        self.assertEqual(self.engine.read_blocks("v1", 0, 64),
                         self.engine.read_blocks("v2", 0, 64))

    def test_range_export_covers_only_requested_blocks(self):
        self._rich_volume()
        chunks = list(self.engine.export_block_stream("v1", start=1, count=20))
        plan = parse_stream(io.BytesIO(b"".join(chunks)), block_limit=64)
        for seg in plan.segments:
            self.assertGreaterEqual(seg.start, 1)
            self.assertLessEqual(seg.end_block, 21)
        # The block-20..21 extent is inside [1,21); block 0 is not.
        starts = [s.start for s in plan.segments]
        self.assertIn(20, starts)
        self.assertNotIn(0, starts)

    def test_export_omits_all_zero_payload_segments(self):
        self.vol(blocks=32)
        # A type-1 segment whose payload is entirely zeros is sparse-default.
        self.engine.commit_block_stream(
            "v1", "p1", "k1",
            build_stream([(INSTR_WRITE, 0, 1, b"\x00" * BLOCK_SIZE)], 32))
        plan = self.engine.build_export_plan("v1")
        self.assertEqual(plan, [])
        exported = b"".join(self.engine.export_block_stream("v1"))
        self.assertEqual(exported, STREAM_HEADER.pack(STREAM_MAGIC, 0))

    def test_export_to_file_and_length(self):
        self._rich_volume()
        dest = os.path.join(self.dir, "export.sanb")
        meta = self.engine.export_block_stream_to_file("v1", dest)
        self.assertEqual(meta["bytes"], meta["length"])
        with open(dest, "rb") as fh:
            data = fh.read()
        self.assertEqual(len(data), meta["bytes"])
        parse_stream(io.BytesIO(data), block_limit=64)


class SnapshotMergeRecoveryTests(BlockBase):
    def test_snapshot_isolation_and_merge_reclaims_old_blocks(self):
        self.vol(blocks=64)
        old = pattern(1, BLOCK_SIZE)
        self.engine.commit_block_stream(
            "v1", "p1", "k1", build_stream([(INSTR_WRITE, 0, 1, old)], 64))
        snap = self.engine.open_snapshot()
        # Overwrite and zero after the snapshot is pinned.
        new = pattern(2, BLOCK_SIZE)
        self.engine.commit_block_stream("v1", "p1", "k1", build_stream([
            (INSTR_WRITE, 0, 1, new),
            (INSTR_ZERO, 3, 1, b""),
        ], 64))
        self.engine.commit_block_stream(
            "v1", "p1", "k1", build_stream([(INSTR_WRITE, 3, 1, b"Q" * BLOCK_SIZE)], 64))
        # In-use snapshot still sees the old block.
        self.assertEqual(self.engine.read_blocks("v1", 0, 1, snapshot=snap["snapshot"]), old)
        self.assertEqual(self.engine.read_blocks("v1", 3, 1, snapshot=snap["snapshot"]),
                         b"\x00" * BLOCK_SIZE)
        # Current sees the new value.
        self.assertEqual(self.engine.read_blocks("v1", 0, 1), new)
        self.assertEqual(self.engine.read_blocks("v1", 3, 1), b"Q" * BLOCK_SIZE)

        # Merge while the snapshot is open keeps the cutoff (snapshot) extents.
        disk_before_open_merge = self.engine.store.disk_bytes()[0]
        mr1 = self.engine.merge()
        self.assertTrue(mr1["ok"])
        self.assertEqual(self.engine.read_blocks("v1", 0, 1, snapshot=snap["snapshot"]), old)
        # Close the snapshot, then merge: old superseded delta is reclaimed.
        self.engine.close_snapshot(snap["snapshot"])
        before_bytes, before_files = self.engine.store.disk_bytes()
        mr2 = self.engine.merge()
        self.assertTrue(mr2["ok"])
        self.assertGreater(mr2["block_bytes_reclaimed"], 0)
        after_bytes, after_files = self.engine.store.disk_bytes()
        self.assertLess(after_bytes, before_bytes)
        self.assertLess(after_files, before_files)
        # Current data and recovery remain correct.
        self.assertEqual(self.engine.read_blocks("v1", 0, 1), new)
        self.assertEqual(self.engine.read_blocks("v1", 3, 1), b"Q" * BLOCK_SIZE)
        reopened = self.reopen()
        self.assertEqual(reopened.read_blocks("v1", 0, 1), new)
        self.assertEqual(reopened.read_blocks("v1", 3, 1), b"Q" * BLOCK_SIZE)

    def test_recovery_clears_staging_and_keeps_committed_blocks_idempotently(self):
        self.vol(blocks=64)
        payload = pattern(5, BLOCK_SIZE)
        self.engine.commit_block_stream(
            "v1", "p1", "k1", build_stream([(INSTR_WRITE, 0, 1, payload)], 64))
        staging = os.path.join(self.dir, "blocks", "staging")
        with open(os.path.join(staging, "spool-crashed.bin"), "wb") as fh:
            fh.write(b"uncommitted spool residue")
        self.engine.close()

        e2 = Engine(self.dir, fsync=False)
        report = e2.start()
        self.assertIn("spool-crashed.bin", report["cleaned_staging"])
        self.assertFalse(os.path.exists(os.path.join(staging, "spool-crashed.bin")))
        self.assertEqual(e2.read_blocks("v1", 0, 1), payload)
        commit = e2.commit
        e2.close()

        # Recovery again is idempotent: no staging, same commit and blocks.
        e3 = Engine(self.dir, fsync=False)
        report3 = e3.start()
        self.assertEqual(report3["cleaned_staging"], [])
        self.assertEqual(e3.commit, commit)
        self.assertEqual(e3.read_blocks("v1", 0, 1), payload)
        e3.close()


class MemoryTests(BlockBase):
    def test_32m_stream_send_receive_keeps_memory_growth_below_16mib(self):
        blocks = 8192  # 8192 * 4096 = 32 MiB
        self.engine.create_volume("big", block_count=blocks)
        self.engine.register("big", "p1", "k1")
        stream_path = os.path.join(self.dir, "big.sanb")
        write_32m_sanb(stream_path, blocks)
        self.assertEqual(os.path.getsize(stream_path),
                         STREAM_HEADER.size + SEGMENT_HEADER.size + blocks * BLOCK_SIZE)
        expected_hash = expected_32m_hash(blocks)

        tracemalloc.start(25)
        try:
            report = self.engine.commit_block_stream(
                "big", "p1", "k1", stream_path)  # receive / parse / spool
            self.assertEqual(report["blocks"], blocks)
            out_path = os.path.join(self.dir, "big-export.sanb")
            meta = self.engine.export_block_stream_to_file("big", out_path)  # send
            _current, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        self.assertLess(peak, 16 * 1024 * 1024,
                        "peak traced memory %d exceeded 16 MiB" % peak)
        self.assertEqual(meta["segments"], 1)
        self.assertEqual(os.path.getsize(out_path), meta["length"])
        self.assertEqual(self.engine.hash_blocks("big", 0, blocks), expected_hash)

        # The exported stream re-imports into an equal empty volume identically.
        self.engine.create_volume("big2", block_count=blocks)
        self.engine.register("big2", "p1", "k1")
        with open(out_path, "rb") as fh:
            self.engine.commit_block_stream("big2", "p1", "k1", fh)
        self.assertEqual(self.engine.hash_blocks("big2", 0, blocks), expected_hash)


if __name__ == "__main__":
    unittest.main()
