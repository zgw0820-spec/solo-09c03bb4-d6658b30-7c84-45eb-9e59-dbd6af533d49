"""Generate the built-in SANB block-stream fixtures used by the block tests.

Run:  python3 samples/make_block_samples.py [OUT_DIR]

The default output directory is ``samples/block_streams``.  Every malformed
fixture is a real byte file; ``EXPECTED.json`` records the byte offset and
stable reason the streaming parser must report.  Covered cases:

* legal mixed write / zero / compare-write stream
* bad magic
* unknown instruction
* zero block count and out-of-bounds range
* same-batch overlapping segments
* compare-write payload length that lies about the 2*blocks*4KiB rule
* bad payload CRC
* truncated tail (payload cut short) and truncated segment header
* trailing bytes after the declared segment count
"""

import json
import os
import struct
import sys
import zlib

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "src"))

from san.blockstream import (  # noqa: E402
    BLOCK_SIZE,
    STREAM_MAGIC,
    STREAM_HEADER,
    SEGMENT_HEADER,
    INSTR_WRITE,
    INSTR_ZERO,
    INSTR_COMPARE_WRITE,
    build_stream,
    compare_payload,
    crc32_bytes,
)

BLOCK_LIMIT = 64


def _pattern(seed, length):
    return bytes((seed + i * 7) % 256 for i in range(length))


def _seg(instr, start, blocks, payload, crc=None):
    if crc is None:
        crc = zlib.crc32(payload) & 0xFFFFFFFF
    return SEGMENT_HEADER.pack(instr, start, blocks, len(payload), crc) + payload


def build_legal():
    data0 = _pattern(1, 2 * BLOCK_SIZE)
    current = _pattern(2, BLOCK_SIZE)
    new = _pattern(3, BLOCK_SIZE)
    stream = build_stream([
        {"instr": INSTR_WRITE, "start": 0, "blocks": 2, "payload": data0},
        {"instr": INSTR_ZERO, "start": 8, "blocks": 1, "payload": b""},
        {"instr": INSTR_COMPARE_WRITE, "start": 16, "blocks": 1,
         "payload": compare_payload(current, new)},
    ], block_limit=BLOCK_LIMIT)
    return stream, {"segments": 3, "instructions": [1, 2, 3]}


def build_bad_magic():
    return b"NOPE" + struct.pack(">I", 0)


def build_unknown_instruction():
    return STREAM_HEADER.pack(STREAM_MAGIC, 1) + \
        SEGMENT_HEADER.pack(9, 0, 1, 0, 0)


def build_zero_block_count():
    crc = zlib.crc32(b"") & 0xFFFFFFFF
    return STREAM_HEADER.pack(STREAM_MAGIC, 1) + \
        SEGMENT_HEADER.pack(INSTR_WRITE, 0, 0, 0, crc)


def build_range_out_of_bounds():
    # start=60, count=10 against a 64-block volume -> [60,70) is out of range.
    return STREAM_HEADER.pack(STREAM_MAGIC, 1) + \
        SEGMENT_HEADER.pack(INSTR_WRITE, 60, 10, 10 * BLOCK_SIZE, 0)


def build_overlap():
    seg0_payload = _pattern(10, 4 * BLOCK_SIZE)
    seg0 = _seg(INSTR_WRITE, 0, 4, seg0_payload)
    seg1_payload = _pattern(11, 2 * BLOCK_SIZE)
    seg1 = _seg(INSTR_WRITE, 2, 2, seg1_payload)
    blob = STREAM_HEADER.pack(STREAM_MAGIC, 2) + seg0 + seg1
    seg1_offset = STREAM_HEADER.size + len(seg0)
    return blob, seg1_offset


def build_compare_length_mismatch():
    # Instruction 3 with 1 block must carry 8192 bytes (current||new); this
    # fixture falsely declares only 4096 payload bytes (CRC over those bytes).
    payload = _pattern(12, BLOCK_SIZE)
    return STREAM_HEADER.pack(STREAM_MAGIC, 1) + \
        _seg(INSTR_COMPARE_WRITE, 0, 1, payload)


def build_bad_crc():
    payload = _pattern(13, BLOCK_SIZE)
    good_crc = zlib.crc32(payload) & 0xFFFFFFFF
    header = SEGMENT_HEADER.pack(INSTR_WRITE, 0, 1, len(payload), good_crc ^ 0xFFFFFFFF)
    return STREAM_HEADER.pack(STREAM_MAGIC, 1) + header + payload


def build_truncated_tail():
    good_seg = _seg(INSTR_WRITE, 0, 1, _pattern(14, BLOCK_SIZE))
    second_header = SEGMENT_HEADER.pack(
        INSTR_WRITE, 8, 2, 2 * BLOCK_SIZE, 0xDEADBEEF
    )
    prefix = STREAM_HEADER.pack(STREAM_MAGIC, 2) + good_seg + second_header
    seg2_header_offset = STREAM_HEADER.size + len(good_seg)
    # Only 100 of the declared 8192 payload bytes are present -> torn tail.
    return prefix + _pattern(15, 100), seg2_header_offset


def build_truncated_segment_header():
    # Header declares one segment but the file ends 10 bytes into its 21-byte
    # segment header.
    return STREAM_HEADER.pack(STREAM_MAGIC, 1) + SEGMENT_HEADER.pack(
        INSTR_WRITE, 0, 1, BLOCK_SIZE, 0
    )[:10]


def build_trailing_bytes():
    zero_seg = _seg(INSTR_ZERO, 0, 1, b"")
    valid = STREAM_HEADER.pack(STREAM_MAGIC, 1) + zero_seg
    return valid + b"TRAILING-BYTES", len(valid)


def build_block_samples(out_dir):
    os.makedirs(out_dir, exist_ok=True)
    cases = {}

    legal, legal_meta = build_legal()
    with open(os.path.join(out_dir, "legal.sanb"), "wb") as fh:
        fh.write(legal)
    cases["legal.sanb"] = {"ok": True, "size": len(legal), **legal_meta}

    fixtures = [
        ("bad_magic.bin", build_bad_magic(), 0, "bad_magic"),
        ("unknown_instruction.bin", build_unknown_instruction(), 8, "unknown_instruction"),
        ("zero_block_count.bin", build_zero_block_count(), 8, "zero_block_count"),
        ("range_out_of_bounds.bin", build_range_out_of_bounds(), 8, "block_out_of_bounds"),
        ("compare_length_mismatch.bin", build_compare_length_mismatch(), 8,
         "compare_length_mismatch"),
        ("bad_crc.bin", build_bad_crc(), 8, "crc_mismatch"),
        ("truncated_segment_header.bin", build_truncated_segment_header(), 8,
         "truncated_segment_header"),
    ]
    for name, blob, offset, reason in fixtures:
        with open(os.path.join(out_dir, name), "wb") as fh:
            fh.write(blob)
        cases[name] = {"offset": offset, "reason": reason, "size": len(blob)}

    overlap_blob, overlap_offset = build_overlap()
    with open(os.path.join(out_dir, "overlap.bin"), "wb") as fh:
        fh.write(overlap_blob)
    cases["overlap.bin"] = {
        "offset": overlap_offset, "reason": "segments_overlap", "size": len(overlap_blob),
    }

    torn_blob, torn_offset = build_truncated_tail()
    with open(os.path.join(out_dir, "truncated_tail.bin"), "wb") as fh:
        fh.write(torn_blob)
    cases["truncated_tail.bin"] = {
        "offset": torn_offset, "reason": "truncated_payload", "size": len(torn_blob),
    }

    trail_blob, trail_offset = build_trailing_bytes()
    with open(os.path.join(out_dir, "trailing_bytes.bin"), "wb") as fh:
        fh.write(trail_blob)
    cases["trailing_bytes.bin"] = {
        "offset": trail_offset, "reason": "trailing_bytes", "size": len(trail_blob),
    }

    expected = {"block_limit": BLOCK_LIMIT, "cases": cases}
    with open(os.path.join(out_dir, "EXPECTED.json"), "w") as fh:
        json.dump(expected, fh, indent=2, sort_keys=True)
        fh.write("\n")
    return expected


def main():
    out = sys.argv[1] if len(sys.argv) > 1 else os.path.join(HERE, "block_streams")
    expected = build_block_samples(out)
    print("block samples written under", out)
    for name, meta in sorted(expected["cases"].items()):
        print(" ", name, meta)


if __name__ == "__main__":
    main()
