import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))

from san.engine import Engine  # noqa: E402

HOST = "127.0.0.1"
PORT = int(os.environ.get("SAN_TEST_PORT", "8765"))
BASE = "http://%s:%d" % (HOST, PORT)


def call(method, path, body=None, expect=None):
    data = None
    headers = {}
    if body is not None:
        data = json.dumps(body).encode()
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(BASE + path, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            payload = json.loads(resp.read())
            status = resp.status
    except urllib.error.HTTPError as err:
        payload = json.loads(err.read())
        status = err.code
    if expect is not None:
        assert status == expect, (method, path, status, payload)
    return status, payload


class ServerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dir = tempfile.mkdtemp(prefix="san-server-")
        env = dict(os.environ, SAN_DATA_DIR=cls.dir, SAN_PORT=str(PORT), SAN_FSYNC="0")
        cls.proc = subprocess.Popen(
            [sys.executable, os.path.join(ROOT, "server.py")],
            env=env, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
        )
        for _ in range(100):
            try:
                call("GET", "/health", expect=200)
                break
            except Exception:
                time.sleep(0.05)
        else:
            raise RuntimeError("server did not start")

    @classmethod
    def tearDownClass(cls):
        cls.proc.terminate()
        cls.proc.wait(timeout=5)
        shutil.rmtree(cls.dir, ignore_errors=True)

    def test_end_to_end(self):
        call("POST", "/volumes", {"id": "v1"}, expect=201)
        call("POST", "/volumes/v1/ports", {"port": "p1", "key": "k1"}, expect=201)
        call("POST", "/volumes/v1/ports", {"port": "p2", "key": "k2"}, expect=201)
        _, w = call("POST", "/volumes/v1/data", {"port": "p1", "key": "k1", "data": {"a": 1}}, expect=200)
        self.assertEqual(w["data"], {"a": 1})
        call("POST", "/volumes/v1/data", {"port": "p1", "key": "bad", "data": {"a": 2}}, expect=403)
        call("POST", "/volumes/v1/reserve", {"port": "p1", "key": "k1", "type": "exclusive_write"}, expect=201)
        call("POST", "/volumes/v1/p2/writes", {"key": "k2", "data": {"b": 1}}, expect=409)
        call("POST", "/volumes/v1/rotate", {"port": "p2", "old_key": "k2", "new_key": "k2b"}, expect=200)
        call("DELETE", "/volumes/v1/p1/reservation", {"key": "k1"}, expect=200)
        _, snap = call("POST", "/snapshots", {}, expect=201)
        call("POST", "/volumes/v1/data", {"port": "p2", "key": "k2b", "data": {"a": 9}}, expect=200)
        _, old = call("GET", "/snapshots/%s/volumes/v1" % snap["snapshot"], expect=200)
        self.assertEqual(old["data"], {"a": 1})
        _, now = call("GET", "/volumes/v1", expect=200)
        self.assertEqual(now["data"], {"a": 9})
        _, merged = call("POST", "/merge", {}, expect=200)
        self.assertTrue(merged["ok"])
        _, again = call("GET", "/snapshots/%s/volumes/v1" % snap["snapshot"], expect=200)
        self.assertEqual(again["data"], {"a": 1})
        call("DELETE", "/snapshots/%s" % snap["snapshot"], expect=200)
        call("POST", "/merge", {}, expect=200)
        call("POST", "/recover", {}, expect=200)
        _, vol = call("GET", "/volumes/v1", expect=200)
        self.assertEqual(vol["data"], {"a": 9})

    def test_preempt_over_http(self):
        call("POST", "/volumes", {"id": "p1v"}, expect=201)
        call("POST", "/volumes", {"id": "p2v"}, expect=201)
        call("POST", "/volumes/p1v/ports", {"port": "a", "key": "old"}, expect=201)
        call("POST", "/volumes/p2v/ports", {"port": "b", "key": "old"}, expect=201)
        _, res = call("POST", "/preempt", {
            "port": "taker", "old_key": "old", "new_key": "fresh",
            "volumes": ["p1v", "p2v"],
        }, expect=200)
        self.assertEqual(res["volumes"], ["p1v", "p2v"])
        _, bad = call("POST", "/preempt", {
            "port": "taker2", "old_key": "nope", "new_key": "x", "volumes": ["p1v"],
        }, expect=403)


if __name__ == "__main__":
    unittest.main()
