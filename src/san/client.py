"""Streaming initiator-side client for SAN block streams.

The client keeps memory flat: a 32 MiB stream is sent and received in
1 MiB chunks instead of being assembled in memory.  It speaks the same
big-endian ``SANB`` protocol implemented by :mod:`san.blockstream`.

Typical use::

    from san.client import BlockClient
    from san.blockstream import build_stream

    client = BlockClient("http://127.0.0.1:8080")
    stream = build_stream([(1, 0, 2, blocks_of_data)])
    report = client.commit_stream("v1", "p1", "k1", stream,
                                  expected_generation=1)
    client.export_to_file("v1", "v1.sanb")
"""

import http.client
import json
import os
from urllib.parse import urlencode, urlparse

from .blockstream import CHUNK_SIZE, build_stream  # noqa: F401  (re-exported)


class BlockClientError(Exception):
    def __init__(self, status, payload):
        super().__init__("SAN request failed HTTP %s: %s" % (status, payload))
        self.status = status
        self.payload = payload
        err = (payload or {}).get("error", {}) if isinstance(payload, dict) else {}
        self.code = err.get("code")
        self.reason = err.get("reason")
        self.offset = err.get("offset")


class BlockClient:
    def __init__(self, base_url="http://127.0.0.1:8080", timeout=60):
        parsed = urlparse(base_url)
        self.host = parsed.hostname or "127.0.0.1"
        self.port = parsed.port or (443 if parsed.scheme == "https" else 80)
        self.prefix = parsed.path.rstrip("/")
        self.timeout = timeout
        self._https = parsed.scheme == "https"

    def _connection(self):
        if self._https:
            return http.client.HTTPSConnection(self.host, self.port, timeout=self.timeout)
        return http.client.HTTPConnection(self.host, self.port, timeout=self.timeout)

    # ------------------------------------------------------------ commit
    def commit_stream(self, vid, port, key, stream, expected_generation=None,
                      extra_headers=None):
        """POST a SANB stream.

        ``stream`` may be bytes, a filesystem path (``str``/``os.PathLike``),
        or any binary file-like object with ``read``.  Returns the server's
        JSON report.  Raises :class:`BlockClientError` on non-2xx.
        """
        query = {"port": port, "key": key}
        if expected_generation is not None:
            query["expected_generation"] = expected_generation
        path = "%s/volumes/%s/blocks/stream?%s" % (
            self.prefix, _quote(vid), urlencode(query)
        )

        close_after = False
        fh = None
        length = None
        if isinstance(stream, (str, os.PathLike)):
            fh = open(os.fspath(stream), "rb")
            length = os.path.getsize(fh.name)
            close_after = True
        elif isinstance(stream, (bytes, bytearray, memoryview)):
            data = bytes(stream)
            length = len(data)
        else:
            fh = stream
            try:
                pos = fh.tell()
                fh.seek(0, os.SEEK_END)
                length = fh.tell()
                fh.seek(pos)
            except (OSError, AttributeError):
                length = None

        conn = self._connection()
        try:
            conn.putrequest("POST", path)
            conn.putheader("Content-Type", "application/octet-stream")
            if length is not None:
                conn.putheader("Content-Length", str(length))
            conn.putheader("X-SAN-Client", "san-block-client/1.0")
            for name, value in (extra_headers or {}).items():
                conn.putheader(name, str(value))
            conn.endheaders()

            if isinstance(stream, (bytes, bytearray, memoryview)):
                conn.send(data)
            else:
                while True:
                    chunk = fh.read(CHUNK_SIZE)
                    if not chunk:
                        break
                    conn.send(chunk)

            resp = conn.getresponse()
            raw = resp.read()
            status = resp.status
        finally:
            conn.close()
            if close_after and fh is not None:
                fh.close()

        payload = _json_or_none(raw)
        if status < 200 or status >= 300:
            raise BlockClientError(status, payload)
        return payload

    def send_segments(self, vid, port, key, segments, expected_generation=None):
        """Build a stream from segment specs and commit it (small batches)."""
        return self.commit_stream(
            vid, port, key, build_stream(segments),
            expected_generation=expected_generation,
        )

    # ------------------------------------------------------------- export
    def export_stream(self, vid, sink=None, start=0, count=None, commit=None,
                      snapshot=None, extra_query=None):
        """GET a SANB export, streaming into ``sink`` (path or file-like).

        With no sink the response bytes are returned (use only for small
        ranges).  Returns ``{"bytes": n, "segments": int|None, "status": 200}``.
        """
        query = {"start": start}
        if count is not None:
            query["count"] = count
        if commit is not None:
            query["commit"] = commit
        if snapshot is not None:
            query["snapshot"] = snapshot
        if extra_query:
            query.update(extra_query)
        path = "%s/volumes/%s/blocks/stream?%s" % (
            self.prefix, _quote(vid), urlencode(query)
        )
        return self._get_stream(path, sink)

    def export_snapshot_stream(self, snapshot, vid, sink=None, start=0, count=None):
        query = {"start": start}
        if count is not None:
            query["count"] = count
        path = "%s/snapshots/%s/volumes/%s/blocks/stream?%s" % (
            self.prefix, _quote(snapshot), _quote(vid), urlencode(query)
        )
        return self._get_stream(path, sink)

    def _get_stream(self, path, sink):
        own = False
        if sink is None:
            buf = []

            class _Collector:
                def write(self, chunk):
                    buf.append(chunk)

            target = _Collector()
        elif isinstance(sink, (str, os.PathLike)):
            target = open(os.fspath(sink), "wb")
            own = True
        else:
            target = sink

        conn = self._connection()
        total = 0
        segments = None
        try:
            conn.request("GET", path, headers={"Accept": "application/octet-stream"})
            resp = conn.getresponse()
            if resp.status != 200:
                raw = resp.read()
                payload = _json_or_none(raw)
                raise BlockClientError(resp.status, payload)
            segments = resp.getheader("X-SAN-Segments")
            while True:
                chunk = resp.read(CHUNK_SIZE)
                if not chunk:
                    break
                target.write(chunk)
                total += len(chunk)
        finally:
            conn.close()
            if own:
                target.close()

        if sink is None:
            return {"bytes": total, "segments": int(segments) if segments else None,
                    "data": b"".join(buf)}
        return {"bytes": total, "segments": int(segments) if segments else None}

    # ------------------------------------------------------------- control
    def health(self):
        conn = self._connection()
        try:
            conn.request("GET", self.prefix + "/health")
            resp = conn.getresponse()
            return _json_or_none(resp.read())
        finally:
            conn.close()


def _quote(value):
    from urllib.parse import quote
    return quote(str(value), safe="")


def _json_or_none(raw):
    try:
        return json.loads(raw.decode("utf-8"))
    except Exception:
        return None
