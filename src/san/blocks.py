"""Compatibility facade for the SAN block layer.

The canonical implementation lives in :mod:`san.blockstream` (wire codec),
:mod:`san.blockstore` (sparse extent storage) and :class:`san.engine.Engine`
(transactional commit/export).  Importing ``san.blocks`` re-exports the most
common names so callers/tests can use either module path.
"""

from .blockstream import (  # noqa: F401
    BLOCK_SIZE,
    CHUNK_SIZE,
    STREAM_MAGIC,
    STREAM_HEADER,
    SEGMENT_HEADER,
    STREAM_HEADER_SIZE,
    SEGMENT_HEADER_SIZE,
    INSTR_WRITE,
    INSTR_ZERO,
    INSTR_COMPARE_WRITE,
    INSTRUCTIONS,
    BlockStreamError,
    StreamPlan,
    ParsedSegment,
    build_stream,
    build_segment,
    write_stream_header,
    write_segment,
    compare_payload,
    expected_payload_length,
    crc32_bytes,
    parse_stream,
    parse_block_stream,
    encode_sanb,
    decode_sanb,
)
from .blockstore import BlockStore, apply_segments, layout_at, replace_range  # noqa: F401

__all__ = [
    "BLOCK_SIZE", "CHUNK_SIZE", "STREAM_MAGIC", "STREAM_HEADER",
    "SEGMENT_HEADER", "STREAM_HEADER_SIZE", "SEGMENT_HEADER_SIZE",
    "INSTR_WRITE", "INSTR_ZERO", "INSTR_COMPARE_WRITE", "INSTRUCTIONS",
    "BlockStreamError", "StreamPlan", "ParsedSegment",
    "build_stream", "build_segment", "write_stream_header", "write_segment",
    "compare_payload", "expected_payload_length", "crc32_bytes",
    "parse_stream", "parse_block_stream", "encode_sanb", "decode_sanb",
    "BlockStore", "apply_segments", "layout_at", "replace_range",
]
