import os
import shutil
import sys
import tempfile
import threading
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))

from san.engine import Engine  # noqa: E402


class OnlineMergeTests(unittest.TestCase):
    """Writes that race a merge must survive restart with identical data."""

    def test_concurrent_writes_during_merge(self):
        d = tempfile.mkdtemp(prefix="san-merge-")
        engine = Engine(d, fsync=False)
        engine.start()
        engine.create_volume("v1")
        engine.register("v1", "p", "k")
        stop = threading.Event()
        errors = []

        def writer(n):
            i = 0
            while not stop.is_set():
                try:
                    engine.write("v1", "p", "k", {"w%d" % n: i})
                    i += 1
                except Exception as exc:  # pragma: no cover
                    errors.append(exc)
                    return

        threads = [threading.Thread(target=writer, args=(n,)) for n in range(4)]
        for t in threads:
            t.start()
        for _ in range(5):
            engine.merge()
            engine.open_snapshot()
            engine.close_snapshot(next(iter(engine.snapshots)))
        stop.set()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])
        data = engine.get_volume("v1")["data"]
        self.assertEqual(len(data), 4)
        final = dict(data)
        engine.close()
        reopened = Engine(d, fsync=False)
        reopened.start()
        self.assertEqual(reopened.get_volume("v1")["data"], final)
        reopened.close()
        shutil.rmtree(d, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
