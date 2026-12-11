"""End-to-end HTTP tests for the SANB block endpoints and the streaming client."""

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

from san.blockstream import (  # noqa: E402
    BLOCK_SIZE,
    INSTR_WRITE,
    INSTR_ZERO,
    build_stream,
    parse_stream,
)
from san.client import BlockClient, BlockClientError  # noqa: E402

HOST = "127.0.0.1"
PORT = int(os.environ.get("SAN_BLOCK_TEST_PORT", "8767"))
BASE = "http://%s:%d" % (HOST, PORT)


def raw_request(method, path, body=None, headers=None):
    data = body if isinstance(body, (bytes, type(None))) else None
    req = urllib.request.Request(
        BASE + path, data=data, method=method, headers=headers or {}
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, resp.read(), dict(resp.headers)
    except urllib.error.HTTPError as err:
        return err.code, err.read(), dict(err.headers)


def json_call(method, path, payload=None, expect=None):
    data = json.dumps(payload).encode() if payload is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    status, raw, _ = raw_request(method, path, data, headers)
    body = json.loads(raw.decode()) if raw else {}
    if expect is not None:
        assert status == expect, (method, path, status, body)
    return status, body


class BlockHttpTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dir = tempfile.mkdtemp(prefix="san-block-server-")
        env = dict(os.environ, SAN_DATA_DIR=cls.dir, SAN_PORT=str(PORT), SAN_FSYNC="0")
        cls.proc = subprocess.Popen(
            [sys.executable, os.path.join(ROOT, "server.py")],
            env=env, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
        )
        try:
            for _ in range(100):
                try:
                    status, _raw, _h = raw_request("GET", "/health")
                    if status == 200:
                        break
                except Exception:
                    time.sleep(0.05)
            else:
                err = cls.proc.stderr.read().decode() if cls.proc.stderr else ""
                raise RuntimeError("block server did not start:\n" + err)
        except Exception:
            cls.proc.terminate()
            try:
                cls.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                cls.proc.kill()
            raise

    @classmethod
    def tearDownClass(cls):
        cls.proc.terminate()
        try:
            cls.proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            cls.proc.kill()
        if cls.proc.stderr is not None:
            cls.proc.stderr.close()
        shutil.rmtree(cls.dir, ignore_errors=True)

    def _setup_volume(self, vid="hv1", blocks=256):
        json_call("POST", "/volumes", {"id": vid, "block_count": blocks}, expect=201)
        json_call("POST", "/volumes/%s/ports" % vid,
                  {"port": "p1", "key": "k1"}, expect=201)

    def test_create_reports_block_count_and_default_compatible_view(self):
        _status, vol = json_call("POST", "/volumes", {"id": "default-size"}, expect=201)
        self.assertEqual(vol["block_count"], 64 * 1024 ** 3 // BLOCK_SIZE)
        self.assertIn("data", vol)  # original JSON interface still present
        _status, listed = json_call("GET", "/volumes", expect=200)
        self.assertTrue(any(v["id"] == "default-size" for v in listed["volumes"]))

    def test_binary_commit_export_roundtrip_over_http(self):
        self._setup_volume("rt", blocks=128)
        payload0 = bytes((i * 13) % 256 for i in range(BLOCK_SIZE))
        stream = build_stream([
            (INSTR_WRITE, 0, 2, payload0 + b"B" * BLOCK_SIZE),
            (2, 9, 1, b""),
            (INSTR_WRITE, 40, 1, b"C" * BLOCK_SIZE),
        ], block_limit=128)

        status, raw, _h = raw_request(
            "POST", "/volumes/rt/blocks/stream?port=p1&key=k1",
            stream, {"Content-Type": "application/octet-stream"},
        )
        self.assertEqual(status, 200, raw)
        report = json.loads(raw)
        self.assertEqual(report["segments"], 3)
        self.assertEqual(report["blocks"], 4)
        self.assertGreater(report["generation"], 0)

        status, exported, headers = raw_request(
            "GET", "/volumes/rt/blocks/stream", None, {}
        )
        self.assertEqual(status, 200)
        self.assertEqual(headers.get("Content-Type"), "application/octet-stream")
        plan = parse_stream(__import__("io").BytesIO(exported), block_limit=128)
        # Block 9 was zeroed (no extent); export has the two data extents.
        self.assertEqual([(s.start, s.blocks) for s in plan.segments],
                         [(0, 2), (40, 1)])
        self.assertEqual(int(headers["Content-Length"]), len(exported))

        # Import into an equal-size empty volume and compare full ranges via
        # the JSON-free block read endpoint path through a second export.
        json_call("POST", "/volumes", {"id": "rt2", "block_count": 128}, expect=201)
        json_call("POST", "/volumes/rt2/ports", {"port": "p1", "key": "k1"}, expect=201)
        status, raw, _ = raw_request(
            "POST", "/volumes/rt2/blocks/stream?port=p1&key=k1",
            exported, {"Content-Type": "application/octet-stream"},
        )
        self.assertEqual(status, 200, raw)
        s1, exp1, _ = raw_request("GET", "/volumes/rt/blocks/stream?start=0&count=128")
        s2, exp2, _ = raw_request("GET", "/volumes/rt2/blocks/stream?start=0&count=128")
        self.assertEqual((s1, s2), (200, 200))
        self.assertEqual(exp1, exp2)

    def test_range_export_query_params(self):
        self._setup_volume("rg", blocks=64)
        stream = build_stream([
            (INSTR_WRITE, 0, 1, b"0" * BLOCK_SIZE),
            (INSTR_WRITE, 10, 1, b"T" * BLOCK_SIZE),
            (INSTR_WRITE, 20, 1, b"U" * BLOCK_SIZE),
        ], block_limit=64)
        raw_request("POST", "/volumes/rg/blocks/stream?port=p1&key=k1",
                    stream, {"Content-Type": "application/octet-stream"})
        status, body, _ = raw_request("GET", "/volumes/rg/blocks/stream?start=10&count=10")
        self.assertEqual(status, 200)
        plan = parse_stream(__import__("io").BytesIO(body), block_limit=64)
        self.assertEqual([s.start for s in plan.segments], [10])

    def test_bad_stream_returns_offset_reason_and_server_survives(self):
        self._setup_volume("bad", blocks=64)
        bad = b"XXXX" + (0).to_bytes(4, "big")
        status, raw, _ = raw_request(
            "POST", "/volumes/bad/blocks/stream?port=p1&key=k1",
            bad, {"Content-Type": "application/octet-stream"},
        )
        self.assertEqual(status, 400)
        err = json.loads(raw)["error"]
        self.assertEqual(err["reason"], "bad_magic")
        self.assertEqual(err["offset"], 0)

        # Unknown instruction sample with exact offset/reason.
        sample = os.path.join(ROOT, "samples", "block_streams", "unknown_instruction.bin")
        with open(sample, "rb") as fh:
            data = fh.read()
        status, raw, _ = raw_request(
            "POST", "/volumes/bad/block-stream?port=p1&key=k1",
            data, {"Content-Type": "application/octet-stream"},
        )
        self.assertEqual(status, 400)
        err = json.loads(raw)["error"]
        self.assertEqual((err["offset"], err["reason"]), (8, "unknown_instruction"))

        # Liveness and a subsequent valid commit on the alias route.
        status, _raw, _ = raw_request("GET", "/health")
        self.assertEqual(status, 200)
        good = build_stream([(INSTR_WRITE, 0, 1, b"ok" * (BLOCK_SIZE // 2))], 64)
        status, raw, _ = raw_request(
            "POST", "/volumes/bad/blocks",
            good, {"Content-Type": "application/octet-stream",
                   "X-SAN-Port": "p1", "X-SAN-Key": "k1"},
        )
        self.assertEqual(status, 200, raw)

    def test_singular_block_alias_routes(self):
        self._setup_volume("alias", blocks=32)
        stream = build_stream([(INSTR_ZERO, 0, 1, b"")], 32)
        status, raw, _ = raw_request(
            "POST", "/volumes/alias/block?port=p1&key=k1",
            stream, {"Content-Type": "application/octet-stream"},
        )
        self.assertEqual(status, 200, raw)
        status, body, headers = raw_request("GET", "/volumes/alias/block")
        self.assertEqual(status, 200)
        self.assertEqual(headers["Content-Type"], "application/octet-stream")
        plan = parse_stream(__import__("io").BytesIO(body), block_limit=32)
        self.assertEqual(plan.segments, [])  # zero segment exports as empty stream

    def test_auth_failures(self):
        self._setup_volume("auth", blocks=64)
        good = build_stream([(INSTR_ZERO, 0, 1, b"")], 64)
        status, _raw, _ = raw_request(
            "POST", "/volumes/auth/blocks/stream?port=p1&key=wrong",
            good, {"Content-Type": "application/octet-stream"},
        )
        self.assertEqual(status, 403)
        # Basic auth fallback.
        import base64
        token = base64.b64encode(b"p1:k1").decode()
        status, raw, _ = raw_request(
            "POST", "/volumes/auth/blocks/stream",
            good, {"Content-Type": "application/octet-stream",
                   "Authorization": "Basic " + token},
        )
        self.assertEqual(status, 200, raw)
        # Missing credentials.
        status, _raw, _ = raw_request(
            "POST", "/volumes/auth/blocks/stream",
            good, {"Content-Type": "application/octet-stream"},
        )
        self.assertEqual(status, 400)

    def test_snapshot_block_export(self):
        self._setup_volume("snap", blocks=64)
        old = build_stream([(INSTR_WRITE, 0, 1, b"O" * BLOCK_SIZE)], 64)
        raw_request("POST", "/volumes/snap/blocks/stream?port=p1&key=k1",
                    old, {"Content-Type": "application/octet-stream"})
        _status, snap = json_call("POST", "/snapshots", {})
        new = build_stream([(INSTR_WRITE, 0, 1, b"N" * BLOCK_SIZE)], 64)
        raw_request("POST", "/volumes/snap/blocks/stream?port=p1&key=k1",
                    new, {"Content-Type": "application/octet-stream"})
        status, body, _ = raw_request(
            "GET", "/snapshots/%s/volumes/snap/blocks/stream" % snap["snapshot"])
        self.assertEqual(status, 200)
        plan = parse_stream(__import__("io").BytesIO(body), block_limit=64)
        # The snapshot export carries the old payload (CRC-valid segment).
        self.assertEqual(plan.segments[0].start, 0)
        # Current export carries N.
        status, cur, _ = raw_request("GET", "/volumes/snap/blocks/stream")
        cur_plan = parse_stream(__import__("io").BytesIO(cur), block_limit=64)
        self.assertEqual(cur_plan.segments[0].start, 0)
        self.assertNotEqual(body, cur)

    def test_streaming_client_send_and_receive_files(self):
        client = BlockClient(BASE, timeout=30)
        health = client.health()
        self.assertEqual(health["status"], "ok")
        json_call("POST", "/volumes", {"id": "client", "block_count": 512}, expect=201)
        json_call("POST", "/volumes/client/ports", {"port": "p1", "key": "k1"}, expect=201)

        src = os.path.join(self.dir, "client-in.sanb")
        # 2 MiB = 512 blocks, one write segment, generated chunkwise.
        import zlib
        import struct
        pat = bytes((i * 3 + 1) % 256 for i in range(BLOCK_SIZE))
        blocks = 512
        crc = 0
        with open(src, "wb") as fh:
            fh.write(b"SANB" + struct.pack(">I", 1))
            fh.write(struct.pack(">BQIII", INSTR_WRITE, 0, blocks,
                                 blocks * BLOCK_SIZE, 0))
            crc_off = 8 + 17
            for _ in range(blocks // 256):
                chunk = pat * 256
                crc = zlib.crc32(chunk, crc) & 0xFFFFFFFF
                fh.write(chunk)
            fh.seek(crc_off)
            fh.write(struct.pack(">I", crc))

        report = client.commit_stream("client", "p1", "k1", src)
        self.assertEqual(report["blocks"], blocks)

        dst = os.path.join(self.dir, "client-out.sanb")
        meta = client.export_stream("client", dst)
        self.assertEqual(meta["bytes"], os.path.getsize(dst))
        self.assertEqual(meta["segments"], 1)
        # Re-import via the client from the exported file into a fresh volume.
        json_call("POST", "/volumes", {"id": "client2", "block_count": 512}, expect=201)
        json_call("POST", "/volumes/client2/ports", {"port": "p1", "key": "k1"}, expect=201)
        r2 = client.commit_stream("client2", "p1", "k1", dst)
        self.assertEqual(r2["segments"], 1)
        # Export both and compare bytes.
        out1 = os.path.join(self.dir, "c1.sanb")
        out2 = os.path.join(self.dir, "c2.sanb")
        client.export_stream("client", out1)
        client.export_stream("client2", out2)
        with open(out1, "rb") as a, open(out2, "rb") as b:
            self.assertEqual(a.read(), b.read())

        # Client surfaces structured errors.
        with self.assertRaises(BlockClientError) as ctx:
            client.commit_stream("client", "p1", "bad",
                                build_stream([(INSTR_ZERO, 0, 1, b"")], 512))
        self.assertEqual(ctx.exception.status, 403)
        self.assertEqual(ctx.exception.code, "key_mismatch")


if __name__ == "__main__":
    unittest.main()
