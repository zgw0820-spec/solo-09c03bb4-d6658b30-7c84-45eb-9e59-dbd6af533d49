"""Append-only WAL with CRC framing.

Frames are self-describing and independently checksummed so a torn tail
(half write, power loss) can be truncated back to the last complete frame:

    magic(4) length(4) txn_id(8) seq(8) crc32(4) payload(length)
"""

import json
import os
import struct
import zlib

MAGIC = b"SANW"
HEADER = struct.Struct(">4sI Q Q I")
HEADER_SIZE = HEADER.size


class WALFrame:
    __slots__ = ("txn_id", "seq", "payload", "offset", "length")

    def __init__(self, txn_id, seq, payload, offset, length):
        self.txn_id = txn_id
        self.seq = seq
        self.payload = payload
        self.offset = offset
        self.length = length


def encode_frame(txn_id, seq, payload):
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
    crc = zlib.crc32(raw) & 0xFFFFFFFF
    header = HEADER.pack(MAGIC, len(raw), txn_id, seq, crc)
    return header + raw


def parse_frames(data):
    """Parse a WAL byte string.

    Returns (frames, truncate_at, reason).  `truncate_at` is the offset just
    past the last intact frame when trailing bytes are unusable, else None.
    """
    frames = []
    pos = 0
    n = len(data)
    while pos < n:
        if n - pos < HEADER_SIZE:
            return frames, pos, "truncated_frame_header"
        magic, length, txn_id, seq, crc = HEADER.unpack_from(data, pos)
        if magic != MAGIC:
            return frames, pos, "bad_magic"
        if length > 64 * 1024 * 1024:
            return frames, pos, "frame_too_large"
        if pos + HEADER_SIZE + length > n:
            return frames, pos, "truncated_frame_body"
        raw = data[pos + HEADER_SIZE : pos + HEADER_SIZE + length]
        if (zlib.crc32(raw) & 0xFFFFFFFF) != crc:
            return frames, pos, "crc_mismatch"
        try:
            payload = json.loads(raw)
        except Exception:
            return frames, pos, "bad_payload_json"
        frames.append(WALFrame(txn_id, seq, payload, pos, HEADER_SIZE + length))
        pos += HEADER_SIZE + length
    return frames, None, None


class WAL:
    """WAL writer used by the engine; also has read/rewrite helpers."""

    def __init__(self, path):
        self.path = path
        self._file = None
        self._seq = 0

    def recover(self):
        """Return (frames, truncate_offset, reason) and truncate torn tail."""
        data = b""
        if os.path.exists(self.path):
            with open(self.path, "rb") as fh:
                data = fh.read()
        frames, truncate_at, reason = parse_frames(data)
        if truncate_at is not None:
            with open(self.path, "r+b") as fh:
                fh.truncate(truncate_at)
                fh.flush()
                os.fsync(fh.fileno())
        if frames:
            self._seq = max(f.seq for f in frames) + 1
        else:
            self._seq = 1
        return frames, truncate_at, reason

    def open(self):
        self._file = open(self.path, "ab", buffering=0)
        return self

    def close(self):
        if self._file is not None:
            try:
                os.fsync(self._file.fileno())
            except OSError:
                pass
            self._file.close()
            self._file = None

    def next_seq(self):
        seq = self._seq
        self._seq += 1
        return seq

    def append(self, txn_id, payload, sync=True):
        seq = self.next_seq()
        frame = encode_frame(txn_id, seq, payload)
        self._file.write(frame)
        if sync:
            os.fsync(self._file.fileno())
        return seq

    def sync(self):
        if self._file is not None:
            os.fsync(self._file.fileno())

    def rewrite(self, frames):
        """Atomically replace the WAL with the payloads of `frames`."""
        tmp = self.path + ".tmp"
        with open(tmp, "wb") as fh:
            for f in frames:
                fh.write(encode_frame(f.txn_id, f.seq, f.payload))
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, self.path)
        dfd = os.open(os.path.dirname(self.path) or ".", os.O_RDONLY)
        try:
            os.fsync(dfd)
        finally:
            os.close(dfd)
        self._seq = (frames[-1].seq + 1) if frames else 1
        if self._file is not None:
            self._file.close()
            self._file = open(self.path, "ab", buffering=0)
