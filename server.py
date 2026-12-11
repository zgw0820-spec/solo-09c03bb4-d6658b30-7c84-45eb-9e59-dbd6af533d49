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
from urllib.parse import urlparse, parse_qs

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "src"))

from san.engine import Engine  # noqa: E402
from san.errors import ApiError  # noqa: E402


DATA_DIR = os.environ.get("SAN_DATA_DIR", "/data")
HOST = os.environ.get("SAN_HOST", "0.0.0.0")
PORT = int(os.environ.get("SAN_PORT", "8080"))

engine = Engine(DATA_DIR, fsync=os.environ.get("SAN_FSYNC", "1") != "0")
engine.start()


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
            body = self._body() if method in ("POST", "DELETE") else {}
            self._route(method, parts, qs, body)
        except ApiError as err:
            self._error(err)
        except BrokenPipeError:
            pass
        except Exception as exc:  # never let a request kill the target
            self._send(500, {"error": {"code": "internal_error", "message": str(exc)}})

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
                    return self._send(201, engine.create_volume(body["id"]))
                raise ApiError(405, "method_not_allowed", "method not allowed")
            vid = rest[0]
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
