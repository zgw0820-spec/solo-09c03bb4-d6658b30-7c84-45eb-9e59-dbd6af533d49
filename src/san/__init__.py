"""SAN target package: durable control plane and 4 KiB block streams."""

from .blockstream import (
    BLOCK_SIZE,
    CHUNK_SIZE,
    STREAM_MAGIC,
    INSTR_WRITE,
    INSTR_ZERO,
    INSTR_COMPARE_WRITE,
    BlockStreamError,
    StreamPlan,
    ParsedSegment,
    build_stream,
    build_segment,
    compare_payload,
    parse_stream,
    expected_payload_length,
)
from .blockstore import BlockStore
from .engine import Engine, DEFAULT_BLOCK_COUNT

__all__ = [
    "BLOCK_SIZE",
    "CHUNK_SIZE",
    "STREAM_MAGIC",
    "INSTR_WRITE",
    "INSTR_ZERO",
    "INSTR_COMPARE_WRITE",
    "BlockStreamError",
    "StreamPlan",
    "ParsedSegment",
    "build_stream",
    "build_segment",
    "compare_payload",
    "parse_stream",
    "expected_payload_length",
    "BlockStore",
    "Engine",
    "DEFAULT_BLOCK_COUNT",
]

__version__ = "2.0.0"
