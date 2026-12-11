"""Local-volume persistence, crash-recovery and snapshot merge for the SAN target.

The on-disk layout under DATA_DIR is deliberately plain:

    wal-base.log          checkpoint: one base frame + retained transactions
    wal-NNNNNNNN.log      WAL segments, appended in order
    *.tmp / *.resid       leftover temp files from an interrupted merge

Only local volumes are used; no network storage is required.
"""

import json
import os
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs, unquote

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "src"))

from san.engine import Engine  # noqa: E402
from san.errors import ApiError  # noqa: E402
from san.blockstream import BlockStreamError  # noqa: E402


DATA_DIR = os.environ.get("SAN_DATA_DIR", "/data")
HOST = os.environ.get("SAN_HOST", "0.0.0.0")
PORT = int(os.environ.get("SAN_PORT", "8080"))

engine = Engine(DATA_DIR, fsync=os.environ.get("SAN_FSYNC", "1") != "0")
engine.start()


class LimitedReader:
    """Read at most ``limit`` bytes from a request stream (Content-Length).

    The block parser must never read past the request body into a keep-alive
    connection's next request.
    """

    def __init__(self, rfile, limit):
        self.rfile = rfile
        self.remaining = max(0, int(limit))

    def read(self, n=-1):
        if self.remaining <= 0:
            return b""
        if n is None or n < 0 or n > self.remaining:
            n = self.remaining
        chunk = self.rfile.read(n)
        if chunk is None:
            chunk = b""
        self.remaining -= len(chunk)
        return chunk

    def drain(self, chunk_size=1 << 20):
        while self.remaining > 0:
            chunk = self.read(min(chunk_size, self.remaining))
            if not chunk:
                break


class Handler(BaseHTTPRequestHandler):
    server_version = "san-target/1.0"
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):  # keep stdout clean
        if os.environ.get("SAN_ACCESS_LOG"):
            super().log_message(fmt, *args)

    # -------------------------------------------------------------- output
    def _send(self, status, payload):
        body = json.dumps(payload, sort_keys=True).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _error(self, err):
        payload = err.to_dict()
        if err.status == 503:
            payload["error"]["invalidated"] = True
        self._send(err.status, payload)

    def _send_block_error(self, err):
        body = json.dumps({"error": err.to_dict()}, sort_keys=True).encode()
        self.send_response(400)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_binary_stream(self, chunks, length, extra_headers=None):
        self.send_response(200)
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Content-Length", str(length))
        self.send_header("X-SAN-Format", "SANB/1")
        for key, value in (extra_headers or {}).items():
            self.send_header(key, str(value))
        self.end_headers()
        for chunk in chunks:
            if chunk:
                self.wfile.write(chunk)

    def _body(self):
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            raise ApiError(400, "invalid_request", "bad Content-Length")
        if length > 16 * 1024 * 1024:
            raise ApiError(413, "payload_too_large", "request body too large")
        if length == 0:
            return {}
        raw = self.rfile.read(length)
        try:
            body = json.loads(raw)
        except Exception:
            raise ApiError(400, "invalid_json", "request body is not valid JSON")
        if not isinstance(body, dict):
            raise ApiError(400, "invalid_request", "request body must be a JSON object")
        return body

    def _query_int(self, qs, name):
        if name not in qs:
            return None
        raw = qs[name][0]
        try:
            return int(raw)
        except ValueError:
            raise ApiError(400, "invalid_request", "%s must be an integer" % name)

    def _gen(self, body, qs):
        if "expected_generation" in body:
            return body["expected_generation"]
        return self._query_int(qs, "expected_generation")

    # ------------------------------------------------------- block streams
    @staticmethod
    def _is_block_commit_route(parts):
        if len(parts) >= 3 and parts[0] == "volumes":
            tail = parts[2:]
            return (
                tail == ["blocks", "stream"]
                or tail == ["block", "stream"]
                or tail == ["blocks"]
                or tail == ["block"]
                or tail == ["block-stream"]
                or tail == ["block-streams"]
            )
        return False

    def _auth_from_request(self, qs):
        port = qs.get("port", [None])[0]
        key = qs.get("key", [None])[0]
        gen_raw = qs.get("expected_generation", qs.get("gen", [None]))[0]
        if not port:
            port = self.headers.get("X-SAN-Port") or self.headers.get("X-Port")
        if not key:
            key = self.headers.get("X-SAN-Key") or self.headers.get("X-Key")
        if gen_raw is None:
            gen_raw = (
                self.headers.get("X-SAN-Expected-Generation")
                or self.headers.get("X-Expected-Generation")
                or self.headers.get("X-SAN-Generation")
            )
        auth = self.headers.get("Authorization")
        if (not port or not key) and auth and auth[:6].lower() == "basic ":
            import base64
            try:
                decoded = base64.b64decode(auth[6:].strip()).decode("utf-8")
                bp, _, bk = decoded.partition(":")
                if bp and bk:
                    port = port or bp
                    key = key or bk
            except Exception:
                pass
        expected = None
        if gen_raw is not None and str(gen_raw) != "":
            try:
                expected = int(gen_raw)
            except (TypeError, ValueError):
                raise ApiError(400, "invalid_request", "expected_generation must be an integer")
        return port, key, expected

    @staticmethod
    def _block_export_params(qs):
        def first(*names):
            for name in names:
                values = qs.get(name)
                if values and values[0] != "":
                    return values[0]
            return None

        def as_int(value, name):
            if value is None:
                return None
            try:
                return int(value)
            except (TypeError, ValueError):
                raise ApiError(400, "invalid_request", "%s must be an integer" % name)

        start = as_int(first("start", "start_block", "begin"), "start")
        if start is None:
            start = 0
        count = as_int(first("count", "block_count", "blocks", "length", "size"), "count")
        commit = as_int(first("commit"), "commit")
        snapshot = first("snapshot", "snapshot_id")
        return start, count, commit, snapshot

    def _handle_block_commit(self, parts, qs):
        vid = parts[1]
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            raise ApiError(400, "invalid_request", "bad Content-Length")
        reader = LimitedReader(self.rfile, length)
        try:
            port, key, expected = self._auth_from_request(qs)
            if not port or not key:
                raise ApiError(
                    400, "missing_credentials",
                    "block stream commit requires port and key via query, headers or Basic auth",
                )
            report = engine.commit_block_stream(
                vid, port, key, reader, expected_generation=expected
            )
            self._send(200, report)
        except BlockStreamError as err:
            reader.drain()
            self._send_block_error(err)
        except ApiError as err:
            reader.drain()
            self._error(err)

    def _handle_block_export(self, vid, qs, snapshot=None):
        start, count, commit, qs_snapshot = self._block_export_params(qs)
        plan = engine.build_export_plan(
            vid, start=start, count=count,
            commit=commit, snapshot=snapshot or qs_snapshot,
        )
        length = engine.export_length(plan)
        chunks = engine.iter_export_bytes(plan)
        self._send_binary_stream(chunks, length, {"X-SAN-Segments": len(plan)})

    # -------------------------------------------------------------- routing
    def do_GET(self):
        self._dispatch("GET")

    def do_POST(self):
        self._dispatch("POST")

    def do_DELETE(self):
        self._dispatch("DELETE")

    def _dispatch(self, method):
        try:
            parsed = urlparse(self.path)
            parts = [p for p in parsed.path.split("/") if p]
            qs = parse_qs(parsed.query)
            if method == "POST" and self._is_block_commit_route(parts):
                self._handle_block_commit(parts, qs)
                return
            body = self._body() if method in ("POST", "DELETE") else {}
            self._route(method, parts, qs, body)
        except ApiError as err:
            self._error(err)
        except BrokenPipeError:
            pass
        except Exception as exc:  # never let a request kill the target
            try:
                self._send(500, {"error": {"code": "internal_error", "message": str(exc)}})
            except Exception:
                pass

    def _route(self, method, parts, qs, body):
        if not parts:
            if method == "GET":
                return self._send(200, {"service": "san-target", **engine.stats()})
            raise ApiError(405, "method_not_allowed", "method not allowed")

        head = parts[0]
        rest = parts[1:]

        if head == "health" and method == "GET" and not rest:
            return self._send(200, {"status": "ok", "commit": engine.commit})
        if head == "recover" and method == "POST" and not rest:
            return self._send(200, engine.recover())
        if head == "merge" and method == "POST" and not rest:
            return self._send(200, engine.merge())
        if head == "stats" and method == "GET" and not rest:
            return self._send(200, engine.stats())

        if head == "snapshots":
            if method == "POST" and not rest:
                return self._send(201, engine.open_snapshot(body.get("commit")))
            if method == "GET" and not rest:
                return self._send(200, engine.list_snapshots())
            if len(rest) == 1 and method == "DELETE":
                return self._send(200, engine.close_snapshot(rest[0]))
            if len(rest) == 2 and rest[1] == "volumes" and method == "GET":
                return self._send(200, engine.snapshot_volumes(rest[0]))
            if len(rest) == 3 and rest[1] == "volumes" and method == "GET":
                return self._send(200, engine.snapshot_volume(rest[0], rest[2]))
            if method == "GET" and len(rest) >= 4 and rest[1] == "volumes":
                tail = rest[3:]
                if (tail == ["blocks", "stream"] or tail == ["block", "stream"]
                        or tail == ["blocks"] or tail == ["block"]
                        or tail == ["block-stream"] or tail == ["block-streams"]):
                    return self._handle_block_export(rest[2], qs, snapshot=rest[0])
            raise ApiError(404, "not_found", "unknown snapshot route")

        if head == "preempt" and method == "POST" and not rest:
            for field in ("port", "old_key", "new_key", "volumes"):
                if field not in body:
                    raise ApiError(400, "invalid_request", "missing field %r" % field)
            return self._send(200, engine.preempt(
                body["port"],
                body["old_key"],
                body["new_key"],
                body["volumes"],
                expected_generation=body.get("expected_generation"),
            ))

        if head == "volumes":
            if not rest:
                if method == "GET":
                    return self._send(200, engine.list_volumes())
                if method == "POST":
                    if "id" not in body:
                        raise ApiError(400, "invalid_request", "missing field 'id'")
                    return self._send(201, engine.create_volume(
                        body["id"],
                        block_count=body.get("block_count", body.get("blocks")),
                        size_bytes=body.get("size_bytes"),
                    ))
                raise ApiError(405, "method_not_allowed", "method not allowed")
            vid = rest[0]
            if method == "GET" and len(rest) >= 2:
                tail = rest[1:]
                if (tail == ["blocks", "stream"] or tail == ["block", "stream"]
                        or tail == ["blocks"] or tail == ["block"]
                        or tail == ["block-stream"] or tail == ["block-streams"]):
                    return self._handle_block_export(vid, qs)
            if len(rest) == 1:
                if method == "GET":
                    q_commit = self._query_int(qs, "commit")
                    if q_commit is None:
                        return self._send(200, engine.get_volume(vid))
                    snap = engine.open_snapshot(q_commit)
                    try:
                        result = engine.snapshot_volume(snap["snapshot"], vid)
                    finally:
                        engine.close_snapshot(snap["snapshot"])
                    result.pop("snapshot", None)
                    return self._send(200, result)
                raise ApiError(405, "method_not_allowed", "method not allowed")
            if len(rest) == 2:
                action = rest[1]
                if action == "ports" and method == "POST":
                    for field in ("port", "key"):
                        if field not in body:
                            raise ApiError(400, "invalid_request", "missing field %r" % field)
                    return self._send(201, engine.register(
                        vid, body["port"], body["key"], self._gen(body, qs)))
                if action == "data" and method == "POST" and "data" in body:
                    for field in ("port", "key"):
                        if field not in body:
                            raise ApiError(400, "invalid_request", "missing field %r" % field)
                    return self._send(200, engine.write(
                        vid, body["port"], body["key"], body["data"], self._gen(body, qs)))
                if action == "rotate" and method == "POST":
                    for field in ("port", "old_key", "new_key"):
                        if field not in body:
                            raise ApiError(400, "invalid_request", "missing field %r" % field)
                    return self._send(200, engine.rotate(
                        vid, body["port"], body["old_key"], body["new_key"]))
                if action == "reserve" and method == "POST":
                    for field in ("port", "key", "type"):
                        if field not in body:
                            raise ApiError(400, "invalid_request", "missing field %r" % field)
                    return self._send(201, engine.reserve(
                        vid, body["port"], body["key"], body["type"], self._gen(body, qs)))
                raise ApiError(404, "not_found", "unknown volume route")
            if len(rest) == 3:
                port, action = rest[1], rest[2]
                if action == "writes" and method == "POST":
                    for field in ("key", "data"):
                        if field not in body:
                            raise ApiError(400, "invalid_request", "missing field %r" % field)
                    return self._send(200, engine.write(
                        vid, port, body["key"], body["data"], self._gen(body, qs)))
                if method == "DELETE" and "key" not in body and "key" in qs:
                    body["key"] = qs["key"][0]
                if action == "reservation":
                    if method == "DELETE":
                        if "key" not in body:
                            raise ApiError(400, "invalid_request", "missing field 'key'")
                        return self._send(200, engine.release(
                            vid, port, body["key"], self._gen(body, qs)))
                if action == "revoke" and method == "POST":
                    if "key" not in body:
                        raise ApiError(400, "invalid_request", "missing field 'key'")
                    return self._send(200, engine.revoke(
                        vid, port, body["key"], self._gen(body, qs)))
                raise ApiError(404, "not_found", "unknown volume route")
        raise ApiError(404, "not_found", "no such route")


def main():
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    server.daemon_threads = True
    print("san-target listening on %s:%d, data=%s" % (HOST, PORT, DATA_DIR), flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
