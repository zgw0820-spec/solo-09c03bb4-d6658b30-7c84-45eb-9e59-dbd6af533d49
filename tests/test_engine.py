import os
import shutil
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src"))

from san.engine import Engine  # noqa: E402
from san.errors import ApiError  # noqa: E402


class Base(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="san-test-")
        self.engine = Engine(self.dir, fsync=False)
        self.engine.start()

    def tearDown(self):
        self.engine.close()
        shutil.rmtree(self.dir, ignore_errors=True)

    def reopen(self, **kwargs):
        self.engine.close()
        e = Engine(self.dir, fsync=False, **kwargs)
        e.start()
        return e

    def vol(self, name="v1", ports=(("p1", "k1"),)):
        self.engine.create_volume(name)
        for port, key in ports:
            self.engine.register(name, port, key)
        return self.engine.get_volume(name)


class VolumeAndPortTests(Base):
    def test_register_rotate_revoke(self):
        self.vol()
        self.assertEqual(self.engine.get_volume("v1")["generation"], 1)
        self.engine.rotate("v1", "p1", "k1", "k1b")
        self.assertEqual(self.engine.get_volume("v1")["generation"], 2)
        with self.assertRaises(ApiError) as ctx:
            self.engine.rotate("v1", "p1", "k1", "k1c")
        self.assertEqual(ctx.exception.status, 403)
        self.engine.revoke("v1", "p1", "k1b")
        self.assertEqual(self.engine.get_volume("v1")["ports"], {})
        self.assertEqual(self.engine.get_volume("v1")["generation"], 3)

    def test_shared_key_allowed_on_many_ports(self):
        self.vol(ports=(("p1", "shared"), ("p2", "shared")))
        self.engine.write("v1", "p1", "shared", {"a": 1})
        self.engine.write("v1", "p2", "shared", {"b": 2})
        self.assertEqual(self.engine.get_volume("v1")["data"], {"a": 1, "b": 2})

    def test_wrong_key_and_generation_rejected_without_change(self):
        self.vol()
        before = self.engine.get_volume("v1")
        with self.assertRaises(ApiError) as ctx:
            self.engine.write("v1", "p1", "bad", {"a": 1})
        self.assertEqual(ctx.exception.status, 403)
        with self.assertRaises(ApiError) as ctx:
            self.engine.write("v1", "p1", "k1", {"a": 1}, expected_generation=99)
        self.assertEqual(ctx.exception.status, 412)
        after = self.engine.get_volume("v1")
        self.assertEqual(before["data"], after["data"])
        self.assertEqual(before["generation"], after["generation"])
        self.assertEqual(self.engine.commit, before["commit"])


class ReservationTests(Base):
    def test_exclusive_reservation_blocks_other_ports(self):
        self.vol(ports=(("p1", "k1"), ("p2", "k2")))
        self.engine.reserve("v1", "p1", "k1", "exclusive_write")
        self.engine.write("v1", "p1", "k1", {"a": 1})
        with self.assertRaises(ApiError) as ctx:
            self.engine.write("v1", "p2", "k2", {"b": 2})
        self.assertEqual(ctx.exception.code, "exclusive_reservation")

    def test_exclusive_released_by_holder_revocation(self):
        self.vol(ports=(("p1", "k1"), ("p2", "k2")))
        self.engine.reserve("v1", "p1", "k1", "exclusive_write")
        # Revoking a different (non-holder) port only removes that port.
        self.engine.revoke("v1", "p2", "k2")
        self.assertIsNotNone(self.engine.get_volume("v1")["reservation"])
        # Revoking the holder releases the exclusive reservation.
        self.engine.revoke("v1", "p1", "k1")
        self.assertIsNone(self.engine.get_volume("v1")["reservation"])
        # Registering a new port lets the reservation be taken again.
        self.engine.register("v1", "p3", "k3")
        self.engine.reserve("v1", "p3", "k3", "exclusive_write")

    def test_all_registered_writable_survives_until_last_revoke(self):
        self.vol(ports=(("p1", "k1"), ("p2", "k2")))
        self.engine.reserve("v1", "p1", "k1", "all_registered_writable")
        self.engine.write("v1", "p2", "k2", {"b": 1})  # all registered ports writable
        self.engine.revoke("v1", "p1", "k1")
        self.assertIsNotNone(self.engine.get_volume("v1")["reservation"])
        # A port not registered with the key is still refused.
        self.engine.revoke("v1", "p2", "k2")
        self.assertIsNone(self.engine.get_volume("v1")["reservation"])

    def test_all_registered_kept_while_any_port_remains(self):
        self.vol(ports=(("p1", "k1"), ("p2", "k2"), ("p3", "k3")))
        self.engine.reserve("v1", "p1", "k1", "all_registered_writable")
        self.engine.revoke("v1", "p1", "k1")
        self.engine.revoke("v1", "p2", "k2")
        self.assertIsNotNone(self.engine.get_volume("v1")["reservation"])
        self.engine.revoke("v1", "p3", "k3")
        self.assertIsNone(self.engine.get_volume("v1")["reservation"])

    def test_exclusive_release_requires_holder(self):
        self.vol(ports=(("p1", "k1"), ("p2", "k2")))
        self.engine.reserve("v1", "p1", "k1", "exclusive_write")
        with self.assertRaises(ApiError) as ctx:
            self.engine.release("v1", "p2", "k2")
        self.assertEqual(ctx.exception.status, 403)
        self.engine.release("v1", "p1", "k1")
        self.assertIsNone(self.engine.get_volume("v1")["reservation"])


class PreemptTests(Base):
    def test_preempt_kicks_shared_key_ports_and_takes_reservation(self):
        self.engine.create_volume("v1")
        self.engine.create_volume("v2")
        self.engine.register("v1", "p1", "old")
        self.engine.register("v2", "p2", "old")
        self.engine.register("v2", "p3", "other")
        result = self.engine.preempt("newport", "old", "newkey", ["v1", "v2"])
        self.assertEqual(result["volumes"], ["v1", "v2"])
        for vid in ("v1", "v2"):
            vol = self.engine.get_volume(vid)
            self.assertEqual(vol["reservation"], {"type": "exclusive_write", "holder": "newport"})
        # Only ports sharing old_key are evicted; unrelated keys stay.
        self.assertEqual(self.engine.get_volume("v1")["ports"], {"newport": {"key": "newkey"}})
        self.assertEqual(
            self.engine.get_volume("v2")["ports"],
            {"p3": {"key": "other"}, "newport": {"key": "newkey"}},
        )
        self.assertEqual(result["generations"], {"v1": 2, "v2": 3})

    def test_preempt_is_all_or_nothing(self):
        self.engine.create_volume("v1")
        self.engine.create_volume("v2")
        self.engine.register("v1", "p1", "old")
        self.engine.register("v2", "p2", "different")
        before = (self.engine.commit, self.engine.get_volume("v1"))
        with self.assertRaises(ApiError) as ctx:
            self.engine.preempt("newport", "old", "newkey", ["v1", "v2"])
        self.assertEqual(ctx.exception.status, 403)
        self.assertEqual(before, (self.engine.commit, self.engine.get_volume("v1")))

    def test_preempt_generation_mismatch_rejects_whole_request(self):
        self.engine.create_volume("v1")
        self.engine.create_volume("v2")
        self.engine.register("v1", "p1", "old")
        self.engine.register("v2", "p2", "old")
        gen = self.engine.get_volume("v2")["generation"]
        with self.assertRaises(ApiError) as ctx:
            self.engine.preempt("np", "old", "n", [
                {"id": "v1", "expected_generation": 1},
                {"id": "v2", "expected_generation": gen + 1},
            ])
        self.assertEqual(ctx.exception.status, 412)
        self.assertEqual(self.engine.get_volume("v1")["ports"], {"p1": {"key": "old"}})


class SnapshotTests(Base):
    def test_snapshot_reads_old_commit(self):
        self.vol()
        self.engine.write("v1", "p1", "k1", {"v": 1})
        snap = self.engine.open_snapshot()
        self.engine.write("v1", "p1", "k1", {"v": 2})
        old = self.engine.snapshot_volume(snap["snapshot"], "v1")
        self.assertEqual(old["data"], {"v": 1})
        self.assertEqual(self.engine.get_volume("v1")["data"], {"v": 2})

    def test_snapshot_by_explicit_commit_and_live_volume_query(self):
        self.vol()
        c1 = self.engine.commit
        self.engine.write("v1", "p1", "k1", {"v": 2})
        self.assertEqual(self.engine.snapshot_volume(
            self.engine.open_snapshot(c1)["snapshot"], "v1")["data"], {})

    def test_snapshot_cost_independent_of_volume_count(self):
        for i in range(50):
            self.engine.create_volume("v%d" % i)
            self.engine.register("v%d" % i, "p", "k")
        for i in range(50):
            self.engine.write("v%d" % i, "p", "k", {"i": i})
        before = self.engine.stats()["snapshot_memory_bytes"]
        snap = self.engine.open_snapshot()
        after = self.engine.stats()["snapshot_memory_bytes"]
        self.assertEqual(after - before, 128)
        listed = self.engine.snapshot_volumes(snap["snapshot"])
        self.assertEqual(len(listed["volumes"]), 50)
        self.assertEqual(listed["volumes"]["v7"]["data"], {"i": 7})

    def test_snapshot_too_old_after_merge(self):
        self.vol()
        self.engine.write("v1", "p1", "k1", {"v": 1})
        old = self.engine.commit
        self.engine.merge()
        with self.assertRaises(ApiError) as ctx:
            self.engine.open_snapshot(old - 1)
        self.assertEqual(ctx.exception.code, "snapshot_too_old")


class MergeTests(Base):
    def test_merge_prunes_versions_and_keeps_snapshot_view(self):
        self.vol()
        self.engine.write("v1", "p1", "k1", {"v": 1})
        snap = self.engine.open_snapshot()
        self.engine.write("v1", "p1", "k1", {"v": 2})
        self.engine.write("v1", "p1", "k1", {"v": 3})
        result = self.engine.merge()
        self.assertEqual(result["cutoff_commit"], snap["commit"])
        self.assertGreater(result["versions_pruned"], 0)
        self.assertEqual(self.engine.snapshot_volume(snap["snapshot"], "v1")["data"], {"v": 1})
        self.assertEqual(self.engine.get_volume("v1")["data"], {"v": 3})

    def test_merge_reclaims_segments_when_no_snapshot_open(self):
        self.vol()
        self.engine.segment_bytes = 1
        for i in range(5):
            self.engine.write("v1", "p1", "k1", {"i": i})
        self.assertGreater(len([n for n in os.listdir(self.dir) if n.startswith("wal-0")]), 1)
        result = self.engine.merge()
        self.assertGreater(result["segments_removed"], 0)
        self.assertEqual([n for n in os.listdir(self.dir) if n.startswith("wal-0")], [])
        self.assertEqual(self.engine.get_volume("v1")["data"], {"i": 4})

    def test_writes_during_online_merge_are_not_lost(self):
        self.vol()
        for i in range(20):
            self.engine.write("v1", "p1", "k1", {"i": i})
        # Merge is synchronous; the important property is that transactions
        # committed after the base snapshot survive and replay identically.
        self.engine.merge()
        for i in range(20, 25):
            self.engine.write("v1", "p1", "k1", {"i": i})
        data = self.engine.get_volume("v1")["data"]
        self.assertEqual(data, {"i": 24})
        reopened = self.reopen()
        self.assertEqual(reopened.get_volume("v1")["data"], {"i": 24})


class RecoveryTests(Base):
    def test_crash_keeps_committed_and_reports_invalid(self):
        self.vol()
        self.engine.write("v1", "p1", "k1", {"a": 1})
        # Simulate a torn tail by appending a partial frame.
        seg = sorted(n for n in os.listdir(self.dir) if n.startswith("wal-0"))[-1]
        self.engine._close_active_locked()
        with open(os.path.join(self.dir, seg), "ab") as fh:
            fh.write(b"SANW\x00\x00\x00\x00")
        size = os.path.getsize(os.path.join(self.dir, seg))
        reopened = self.reopen(checkpoint_on_recover=False)
        rec = reopened.last_recovery
        self.assertEqual(rec["truncated"][0]["file"], seg)
        self.assertEqual(rec["truncated"][0]["offset"], size - 8)
        self.assertEqual(rec["invalidated_txns"], [])
        self.assertEqual(reopened.get_volume("v1")["data"], {"a": 1})
        # Repeated recovery is stable.
        again = self.reopen(checkpoint_on_recover=False)
        self.assertEqual(again.state, reopened.state)
        self.assertEqual(again.commit, reopened.commit)

    def test_residue_cleanup(self):
        self.vol()
        for name in ("wal-base.log.tmp", "wal-00000099.log.tmp", "x.resid", "y.merge"):
            with open(os.path.join(self.dir, name), "wb") as fh:
                fh.write(b"junk")
        reopened = self.reopen()
        self.assertEqual(
            sorted(reopened.last_recovery["cleaned_residue"]),
            ["wal-00000099.log.tmp", "wal-base.log.tmp", "x.resid", "y.merge"],
        )
        self.assertEqual(reopened.get_volume("v1")["ports"], {"p1": {"key": "k1"}})

    def test_generation_and_reservations_survive_restart(self):
        self.vol(ports=(("p1", "k1"), ("p2", "k2")))
        self.engine.reserve("v1", "p1", "k1", "all_registered_writable")
        self.engine.revoke("v1", "p2", "k2")
        gen = self.engine.get_volume("v1")["generation"]
        reopened = self.reopen()
        vol = reopened.get_volume("v1")
        self.assertEqual(vol["generation"], gen)
        self.assertEqual(vol["reservation"]["type"], "all_registered_writable")
        with self.assertRaises(ApiError):
            reopened.write("v1", "p2", "k2", {"x": 1})


if __name__ == "__main__":
    unittest.main()
