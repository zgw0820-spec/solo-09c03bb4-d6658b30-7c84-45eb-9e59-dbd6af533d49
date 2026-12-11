"""SANB block-stream wire format and a streaming, memory-bounded parser.

The block stream is a big-endian binary protocol used to move 4 KiB blocks
between an initiator and the SAN target:

    magic(4) = b"SANB"
    segment_count(4, u32)
    segment[segment_count]:
        instruction(1, u8)        1 = write, 2 = zero, 3 = compare-write
        start_block(8, u64)
        block_count(4, u32)       always positive
        payload_length(4, u32)
        payload_crc32(4, u32)     CRC32 of the payload bytes
        payload(payload_length)

Payload rules:

* instruction 1 (write):        ``block_count * 4096`` data bytes.
* instruction 2 (zero):         zero payload bytes.
* instruction 3 (compare-write): ``current || new`` where both halves are
  exactly ``block_count * 4096`` bytes (same-length current and new values).

The parser never buffers a whole stream: headers are read directly and payloads
are copied in fixed-size chunks through an incremental CRC.  A parse failure
raises :class:`BlockStreamError` carrying the absolute byte ``offset`` at which
the offending structure starts (or the EOF position for a truncated tail) and
a stable machine-readable ``reason``.
"""

import io
import os
import struct
import zlib
from dataclasses import dataclass, field
from typing import BinaryIO, Iterator, Optional, Union

BLOCK_SIZE = 4096

STREAM_MAGIC = b"SANB"
STREAM_HEADER = struct.Struct(">4sI")
STREAM_HEADER_SIZE = STREAM_HEADER.size  # 8

# Segment header: u8 instruction, u64 start, u32 count, u32 payload length, u32 CRC.
SEGMENT_HEADER = struct.Struct(">BQIII")
SEGMENT_HEADER_SIZE = SEGMENT_HEADER.size  # 21

INSTR_WRITE = 1
INSTR_ZERO = 2
INSTR_COMPARE_WRITE = 3
INSTRUCTIONS = (INSTR_WRITE, INSTR_ZERO, INSTR_COMPARE_WRITE)

CHUNK_SIZE = 1 << 20  # 1 MiB streaming copy / CRC window

# Stable reason codes reported with BlockStreamError.
REASON_BAD_MAGIC = "bad_magic"
REASON_TRUNCATED_STREAM_HEADER = "truncated_stream_header"
REASON_TRUNCATED_SEGMENT_HEADER = "truncated_segment_header"
REASON_TRUNCATED_PAYLOAD = "truncated_payload"
REASON_UNKNOWN_INSTRUCTION = "unknown_instruction"
REASON_ZERO_BLOCK_COUNT = "zero_block_count"
REASON_BLOCK_OUT_OF_BOUNDS = "block_out_of_bounds"
REASON_PAYLOAD_LENGTH_MISMATCH = "payload_length_mismatch"
REASON_COMPARE_LENGTH_MISMATCH = "compare_length_mismatch"
REASON_SEGMENTS_OVERLAP = "segments_overlap"
REASON_CRC_MISMATCH = "crc_mismatch"
REASON_TRAILING_BYTES = "trailing_bytes"


class BlockStreamError(Exception):
    """A malformed SANB stream.  ``offset`` is an absolute stream byte offset."""

    def __init__(self, offset, reason, message=None, *, segment_index=None,
                 expected=None, actual=None):
        self.offset = int(offset)
        self.reason = reason
        self.segment_index = segment_index
        self.expected = expected
        self.actual = actual
        if message is None:
            message = "invalid block stream at offset %d: %s" % (self.offset, reason)
        super().__init__(message)

    def to_dict(self):
        return {
            "code": "block_stream_invalid",
            "reason": self.reason,
            "offset": self.offset,
            "message": str(self),
        }


@dataclass
class ParsedSegment:
    index: int
    instr: int
    start: int
    blocks: int
    payload_len: int
    crc: int
    header_offset: int
    payload_offset: int
    spool_offset: int = 0

    @property
    def end_block(self):
        return self.start + self.blocks

    @property
    def data_length(self):
        """Number of block bytes carried by the effective data of this segment."""
        return self.blocks * BLOCK_SIZE


@dataclass
class StreamPlan:
    segment_count: int
    segments: list = field(default_factory=list)
    size: int = 0
    spool_path: Optional[str] = None

    def intervals(self):
        return [(s.start, s.end_block) for s in self.segments]


def expected_payload_length(instr, blocks):
    if instr == INSTR_ZERO:
        return 0
    if instr == INSTR_COMPARE_WRITE:
        return 2 * blocks * BLOCK_SIZE
    return blocks * BLOCK_SIZE


def crc32_bytes(data, crc=0):
    return zlib.crc32(data, crc) & 0xFFFFFFFF


def build_segment(instr, start, blocks, payload=b""):
    """Encode one validated segment (header + payload)."""
    if instr not in INSTRUCTIONS:
        raise ValueError("unknown instruction %r" % (instr,))
    if not isinstance(blocks, int) or isinstance(blocks, bool) or blocks <= 0:
        raise ValueError("block count must be a positive integer")
    if not isinstance(start, int) or isinstance(start, bool) or start < 0:
        raise ValueError("start block must be a non-negative integer")
    payload = bytes(payload)
    want = expected_payload_length(instr, blocks)
    if len(payload) != want:
        raise ValueError(
            "instruction %d needs payload length %d for %d blocks, got %d"
            % (instr, want, blocks, len(payload))
        )
    crc = zlib.crc32(payload) & 0xFFFFFFFF
    return SEGMENT_HEADER.pack(instr, start, blocks, len(payload), crc) + payload


def compare_payload(current, new):
    """Concatenate same-length current and new values for a compare-write."""
    current = bytes(current)
    new = bytes(new)
    if len(current) != len(new):
        raise ValueError("compare-write current and new values must have equal length")
    return current + new


def build_stream(segments, block_limit=None):
    """Build a complete SANB byte string from segment specifications.

    Each segment is a ``dict`` (``instr``/``start``/``blocks``/``payload``) or
    a ``(instr, start, blocks, payload)`` tuple.  When ``block_limit`` is given
    bounds and same-batch overlap are enforced exactly as the target parser
    would.
    """
    encoded = []
    intervals = []
    for index, item in enumerate(segments):
        if isinstance(item, dict):
            instr = item["instr"]
            start = item["start"]
            blocks = item["blocks"]
            payload = item.get("payload", b"") or b""
        else:
            instr, start, blocks, payload = item
        if block_limit is not None and start + blocks > block_limit:
            raise BlockStreamError(0, REASON_BLOCK_OUT_OF_BOUNDS,
                                   "segment %d exceeds volume block limit" % index,
                                   segment_index=index)
        for a, b in intervals:
            if start < b and a < start + blocks:
                raise BlockStreamError(0, REASON_SEGMENTS_OVERLAP,
                                       "segment %d overlaps an earlier segment" % index,
                                       segment_index=index)
        intervals.append((start, start + blocks))
        encoded.append(build_segment(instr, start, blocks, payload))
    out = [STREAM_HEADER.pack(STREAM_MAGIC, len(segments))]
    out.extend(encoded)
    return b"".join(out)


def write_stream_header(fh, segment_count):
    fh.write(STREAM_HEADER.pack(STREAM_MAGIC, segment_count))


def write_segment(fh, instr, start, blocks, payload, crc=None):
    """Write one segment to a binary file-like object (payload in memory)."""
    if crc is None:
        crc = zlib.crc32(bytes(payload)) & 0xFFFFFFFF
    fh.write(SEGMENT_HEADER.pack(instr, start, blocks, len(payload), crc))
    if payload:
        fh.write(payload)


def iter_segment_payloads(source, block_limit=None):
    """Parse ``source`` and yield :class:`ParsedSegment`; payloads are discarded.

    Convenience wrapper around :func:`parse_stream` for callers that only need
    the structural view (tests, tooling).
    """
    return parse_stream(source, block_limit=block_limit).segments


class _PositionReader:
    """File-like wrapper counting absolute bytes consumed from the stream."""

    def __init__(self, fh):
        self.fh = fh
        self.pos = 0

    def read(self, n=-1):
        chunk = self.fh.read(n)
        if chunk is None:
            chunk = b""
        self.pos += len(chunk)
        return chunk

    def read_exact(self, n):
        chunks = []
        remaining = n
        while remaining > 0:
            chunk = self.read(remaining)
            if not chunk:
                raise BlockStreamError(
                    0 if n == STREAM_HEADER_SIZE else self.pos,
                    REASON_TRUNCATED_STREAM_HEADER,
                    "unexpected EOF reading %d-byte stream header" % n,
                )
            chunks.append(chunk)
            remaining -= len(chunk)
        return b"".join(chunks)


def _as_file_like(source):
    if isinstance(source, (str, os.PathLike)):
        return open(os.fspath(source), "rb"), True
    if isinstance(source, (bytes, bytearray, memoryview)):
        return io.BytesIO(bytes(source)), True
    return source, False


def parse_stream(source, block_limit=None, spool_fh=None, chunk_size=CHUNK_SIZE,
                 check_overlap=True):
    """Parse and validate a SANB stream.

    :param source: binary file-like, bytes, or a path.
    :param block_limit: volume size in 4 KiB blocks; when set, segment ranges
        must stay within ``[0, block_limit)``.
    :param spool_fh: optional writable binary file; every segment payload is
        copied here verbatim and ``ParsedSegment.spool_offset`` marks its start.
        The spool therefore equals the concatenation of all payloads.
    :returns: :class:`StreamPlan`.
    :raises BlockStreamError: with absolute offset and stable reason.
    """
    fh, owned = _as_file_like(source)
    reader = _PositionReader(fh)
    plan = StreamPlan(segment_count=0)
    intervals = []
    try:
        header = reader.read_exact(STREAM_HEADER_SIZE)
        magic, count = STREAM_HEADER.unpack(header)
        if magic != STREAM_MAGIC:
            raise BlockStreamError(0, REASON_BAD_MAGIC,
                                   "expected SANB magic, got %r" % (magic,))
        plan.segment_count = count

        for index in range(count):
            seg_start = reader.pos
            raw_header = reader.read(SEGMENT_HEADER_SIZE)
            if len(raw_header) < SEGMENT_HEADER_SIZE:
                raise BlockStreamError(
                    seg_start, REASON_TRUNCATED_SEGMENT_HEADER,
                    "segment %d header truncated at offset %d" % (index, seg_start),
                    segment_index=index,
                )
            instr, start, blocks, payload_len, crc_field = SEGMENT_HEADER.unpack(raw_header)

            if instr not in INSTRUCTIONS:
                raise BlockStreamError(
                    seg_start, REASON_UNKNOWN_INSTRUCTION,
                    "segment %d at offset %d has unknown instruction %d"
                    % (index, seg_start, instr), segment_index=index,
                )

            if blocks == 0:
                raise BlockStreamError(
                    seg_start, REASON_ZERO_BLOCK_COUNT,
                    "segment %d at offset %d declares zero blocks" % (index, seg_start),
                    segment_index=index,
                )

            if block_limit is not None and (start > block_limit or blocks > block_limit - start):
                raise BlockStreamError(
                    seg_start, REASON_BLOCK_OUT_OF_BOUNDS,
                    "segment %d range [%d, %d) exceeds volume block limit %d"
                    % (index, start, start + blocks, block_limit),
                    segment_index=index, expected=block_limit, actual=start + blocks,
                )

            want_len = expected_payload_length(instr, blocks)
            if payload_len != want_len:
                reason = (REASON_COMPARE_LENGTH_MISMATCH if instr == INSTR_COMPARE_WRITE
                          else REASON_PAYLOAD_LENGTH_MISMATCH)
                raise BlockStreamError(
                    seg_start, reason,
                    "segment %d instruction %d at offset %d declares payload length %d "
                    "but %d blocks require %d"
                    % (index, instr, seg_start, payload_len, blocks, want_len),
                    segment_index=index, expected=want_len, actual=payload_len,
                )

            if check_overlap:
                for a, b in intervals:
                    if start < b and a < start + blocks:
                        raise BlockStreamError(
                            seg_start, REASON_SEGMENTS_OVERLAP,
                            "segment %d range [%d, %d) overlaps batch segment [%d, %d)"
                            % (index, start, start + blocks, a, b),
                            segment_index=index,
                        )
                intervals.append((start, start + blocks))

            payload_offset = reader.pos
            spool_offset = spool_fh.tell() if spool_fh is not None else 0
            crc = 0
            remaining = payload_len
            while remaining > 0:
                chunk = reader.read(min(chunk_size, remaining))
                if not chunk:
                    raise BlockStreamError(
                        seg_start, REASON_TRUNCATED_PAYLOAD,
                        "segment %d payload truncated: %d byte(s) missing near offset %d"
                        % (index, remaining, reader.pos),
                        segment_index=index,
                    )
                crc = zlib.crc32(chunk, crc)
                if spool_fh is not None:
                    spool_fh.write(chunk)
                remaining -= len(chunk)
            crc = crc & 0xFFFFFFFF
            if crc != crc_field:
                raise BlockStreamError(
                    seg_start, REASON_CRC_MISMATCH,
                    "segment %d at offset %d CRC mismatch: header=%08x computed=%08x"
                    % (index, seg_start, crc_field, crc),
                    segment_index=index, expected=crc_field, actual=crc,
                )

            plan.segments.append(ParsedSegment(
                index=index, instr=instr, start=start, blocks=blocks,
                payload_len=payload_len, crc=crc_field,
                header_offset=seg_start, payload_offset=payload_offset,
                spool_offset=spool_offset,
            ))

        # Anything after the declared segments is a framing error.
        tail = reader.read(1)
        if tail:
            raise BlockStreamError(
                reader.pos - 1, REASON_TRAILING_BYTES,
                "%d trailing byte(s) after %d declared segment(s), first at offset %d"
                % (count, count, reader.pos - 1),
            )

        plan.size = reader.pos
        return plan
    finally:
        if owned:
            fh.close()


def iter_stream_chunks(plan_segments, payload_reader, chunk_size=CHUNK_SIZE):
    """Yield the wire bytes of an export from ``payload_reader(seg, offset, len)``.

    ``payload_reader`` must return a binary file-like positioned... actually it
    is called as ``payload_reader(segment)`` and must return a context manager
    / file object opened at the segment's payload start.  This helper is kept
    for tooling; the engine uses its own chunked emitter.
    """
    yield STREAM_HEADER.pack(STREAM_MAGIC, len(plan_segments))
    for seg in plan_segments:
        yield SEGMENT_HEADER.pack(INSTR_WRITE, seg["start"], seg["blocks"],
                                  seg["payload_len"], seg["crc"])
        fh = payload_reader(seg)
        try:
            remaining = seg["payload_len"]
            while remaining > 0:
                chunk = fh.read(min(chunk_size, remaining))
                if not chunk:
                    raise IOError("short payload while emitting export")
                yield chunk
                remaining -= len(chunk)
        finally:
            close = getattr(fh, "close", None)
            if close:
                close()


# Compatibility aliases for common entry-point names.
parse_block_stream = parse_stream
decode_sanb = parse_stream
encode_sanb = build_stream
encode_stream = build_stream
stream_segments = parse_stream
