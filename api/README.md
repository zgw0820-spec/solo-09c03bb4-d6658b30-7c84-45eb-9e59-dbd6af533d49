# SAN target HTTP API

Base URL `http://localhost:8080`. Every mutating call accepts an optional
`expected_generation` (body field or query string). A mismatch rejects the
whole request with `412 generation_mismatch` and leaves state, generation and
commit number untouched. A well-formed request whose key is not registered on
the LUN fails with `403 key_mismatch`.

Every volume carries a monotonically increasing `generation`. Registration,
rotation, revocation, reservation, release, write and preemption each bump it,
so a client can do compare-and-set with the generation it last observed.

A port id may be registered on several LUNs with the same key (shared key).
Revocation is per LUN and per port; revoking one port never touches another.

## Volumes

| Method | Path | Body | Meaning |
|---|---|---|---|
| POST | `/volumes` | `{"id": "v1"}` | create volume |
| GET | `/volumes` | – | list volumes, current data |
| GET | `/volumes/{v}` | – | read volume (`?commit=N` for an as-of read) |

## Ports

| Method | Path | Body |
|---|---|---|
| POST | `/volumes/{v}/ports` | `{"port": "p1", "key": "k1"}` |
| POST | `/volumes/{v}/rotate` | `{"port": "p1", "old_key": "k1", "new_key": "k2"}` |
| POST | `/volumes/{v}/{port}/revoke` | `{"key": "k1"}` |

## Data (controlled writes)

| Method | Path | Body |
|---|---|---|
| POST | `/volumes/{v}/data` | `{"port": "p1", "key": "k1", "data": {...}}` |
| POST | `/volumes/{v}/{port}/writes` | `{"key": "k1", "data": {...}}` |

`data` is merged into the volume's current JSON document. A write is accepted
only if the port's key is registered; if the volume holds an exclusive
reservation, only the holder's port may write.

## Block volumes (4 KiB sparse blocks, SANB)

Alongside the JSON document, every volume carries a fixed number of 4 KiB
blocks. Creating a volume may set the positive block count; the default is
64 GiB (`16 777 216` blocks). Unwritten blocks and blocks explicitly zeroed
read as all-zero. The JSON endpoints above are unchanged and keep working on
the same volume.

```json
POST /volumes
{"id": "v1", "block_count": 1048576}          // 4 GiB (1048576 * 4096)
```

Accepted size fields: `block_count` (canonical), `blocks` (alias), or
`size_bytes` (positive multiple of 4096). `GET /volumes/{v}` additionally
returns `block_count`, `block_size` (4096) and `block_extents`.

### Binary stream format (`application/octet-stream`)

All multi-block operations use one big-endian stream, magic `SANB`:

```
magic(4) = "SANB"
segment_count(4, u32)
segment[segment_count]:
  instruction(1, u8)       1 = write, 2 = zero, 3 = compare-write
  start_block(8, u64)
  block_count(4, u32)      always positive
  payload_length(4, u32)
  payload_crc32(4, u32)    CRC32 (IEEE) of the payload
  payload(payload_length)
```

Payload rules:

| instr | meaning | payload |
|---|---|---|
| `1` write | store `block_count * 4096` bytes at `start_block` | exactly `n*4096` |
| `2` zero | mark the range all-zero (sparse) | empty (length 0) |
| `3` compare-write | compare current blocks with the first half, then store the second half | `current(n*4096) || new(n*4096)` |

Segments in one batch must stay inside the volume and must not overlap. The
target parses the stream **streamingly** (1 MiB windows, incremental CRC and
spooling), so a 32 MiB stream uses well below 16 MiB of additional memory on
either side.

### Commit a block stream

| Method | Path |
|---|---|
| POST | `/volumes/{v}/blocks/stream` |
| POST | `/volumes/{v}/block-stream` (alias) |
| POST | `/volumes/{v}/blocks` (alias) |

The raw SANB bytes are the request body. Authentication is carried out of
band (the binary format has no auth fields), in any of these ways:

* query string `?port=p1&key=k1&expected_generation=7` (canonical);
* headers `X-SAN-Port` / `X-Port`, `X-SAN-Key` / `X-Key`,
  `X-SAN-Expected-Generation` / `X-Expected-Generation`;
* HTTP `Authorization: Basic base64(port:key)`.

The commit verifies, in order, the registered key (`403 key_mismatch`), the
optional `expected_generation` (`412 generation_mismatch`), and the
reservation (`409 exclusive_reservation`), then for compare-write segments
the current value (`409 block_compare_mismatch`, with `details.mismatch_block`).
Every check and the whole batch are atomic: any rejection leaves all volume
blocks, the generation and the global commit number unchanged, and the
spooled payloads are discarded. On success the volume generation advances and
the response is:

```json
{"volume": "v1", "commit": 9, "txn": 9, "generation": 4,
 "segments": 3, "write_segments": 1, "zero_segments": 1,
 "compare_segments": 1, "blocks": 4, "stream_bytes": 16455}
```

A malformed stream returns `400 block_stream_invalid` with the byte offset and
a stable reason, e.g.:

```json
{"error": {"code": "block_stream_invalid", "reason": "segments_overlap",
           "offset": 16413, "message": "segment 1 range [2, 4) overlaps ..."}}
```

Reason codes: `bad_magic`, `truncated_stream_header`,
`truncated_segment_header`, `truncated_payload`, `unknown_instruction`,
`zero_block_count`, `block_out_of_bounds`, `payload_length_mismatch`,
`compare_length_mismatch` (a compare segment whose declared length is not
`2*n*4096`), `segments_overlap`, `crc_mismatch`, `trailing_bytes`. The server
stays up and keeps serving after any bad stream.

### Export a block stream (send)

| Method | Path | Meaning |
|---|---|---|
| GET | `/volumes/{v}/blocks/stream` | current volume, whole range |
| GET | `/volumes/{v}/blocks/stream?start=0&count=1024` | ascending range (`start`/`start_block`/`begin`, `count`/`block_count`/`blocks`/`length`) |
| GET | `/volumes/{v}/blocks/stream?commit=N` | as-of a commit |
| GET | `/snapshots/{s}/volumes/{v}/blocks/stream` | pinned snapshot view |

The response is `application/octet-stream` containing a SANB stream made only
of instruction-`1` segments, ordered by ascending block, mutually
non-overlapping, each payload non-all-zero (zero/hole blocks are omitted
because empty reads are already zero). Segment headers carry the CRC of the
emitted payload; `Content-Length` is exact and `X-SAN-Segments` gives the
segment count. Exporting the current or a snapshot view and importing the
bytes into an equal-size empty volume with the commit endpoint reproduces the
full volume byte-for-byte.

A streaming initiator client is provided in `src/san/client.py`:

```python
from san.client import BlockClient
from san.blockstream import build_stream

client = BlockClient("http://localhost:8080")
client.commit_stream("v1", "p1", "k1", "incoming.sanb", expected_generation=3)
client.export_stream("v1", "outgoing.sanb", start=0, count=8192)
```

### Snapshots, merge and recovery for blocks

A snapshot pins a commit number; block reads and block exports at that commit
resolve the per-commit sparse layout, so overwriting or zeroing blocks after
opening a snapshot never changes the snapshot view. `POST /merge` takes the
oldest open snapshot as its cutoff, checkpoints the block layouts, and deletes
immutable delta files no retained layout references; the report adds
`block_files_removed` and `block_bytes_reclaimed`. Closing all snapshots and
merging therefore reclaims the disk held by superseded block extents online,
without blocking reads or writes. On startup (and `POST /recover`) the
`blocks/staging/` spool directory is cleared (`cleaned_staging` in the report)
while committed delta files and their transactions are replayed idempotently.

Built-in fixtures for every malformed case live under
`samples/block_streams/` (generated by `samples/make_block_samples.py` with
`EXPECTED.json` offsets/reasons); the suites `tests/test_block_stream.py`,
`tests/test_block_samples.py` and `tests/test_block_http.py` cover codec,
engine semantics, HTTP, round-trip, snapshots, merge, recovery and the
32 MiB memory bound.

## Reservations

| Method | Path | Body |
|---|---|---|
| POST | `/volumes/{v}/reserve` | `{"port": "p1", "key": "k1", "type": "exclusive_write"}` |
| POST | `/volumes/{v}/reserve` | `{"port": "p1", "key": "k1", "type": "all_registered_writable"}` |
| DELETE | `/volumes/{v}/{port}/reservation` | `{"key": "k1"}` |

* `exclusive_write` – only the holder port may write. It is dropped
  automatically when the holder port is revoked. Only the holder may release it.
* `all_registered_writable` – every registered port may write. Revoking a
  holder/any port keeps the reservation while at least one registered port
  remains; it clears when the last port is revoked.

One reservation per volume at a time; a second reserve returns `409
reservation_exists`. Release without a reservation returns `409 no_reservation`.

## Cross-volume preemption

`POST /preempt`

```json
{
  "port": "taker",
  "old_key": "legacy",
  "new_key": "fresh",
  "volumes": ["v1", {"id": "v2", "expected_generation": 4}],
  "expected_generation": 3
}
```

The whole request is validated first: every volume must exist, be registered
with a port using `old_key`, and match its expected generation. Any failure
rejects every volume with no state change. On success, for each volume all
ports whose key equals `old_key` are evicted, `taker` is registered with
`new_key`, and `taker` receives an exclusive reservation. Ports with other keys
are untouched. Each volume's generation is bumped.

## Snapshots

| Method | Path | Body |
|---|---|---|
| POST | `/snapshots` | `{}` (current commit) or `{"commit": N}` |
| GET | `/snapshots` | – |
| GET | `/snapshots/{s}/volumes` | – |
| GET | `/snapshots/{s}/volumes/{v}` | – |
| DELETE | `/snapshots/{s}` | – |

A snapshot is a pinned commit number. Opening one allocates one small record,
independent of how many volumes exist or how much data they hold; no copy is
made. Reads resolve each volume to the version visible at that commit. Requesting
a commit older than the retained base returns `409 snapshot_too_old`.

## Maintenance

| Method | Path | Meaning |
|---|---|---|
| POST | `/merge` | online segment merge, returns a report |
| POST | `/recover` | re-run crash recovery in-process, returns a report |
| GET | `/health` | liveness |
| GET | `/stats` | commit, WAL files/bytes, snapshot overhead |

### `POST /merge`

Concurrent reads and writes are served throughout. The merge takes the oldest
open snapshot as its cutoff (current commit if none), writes a base checkpoint
at that cutoff, prunes per-volume versions at or below it while preserving the
version that cutoff needs, deletes old WAL segments, and removes old records.
Events committed after the cutoff stay in segments and are replayed on top.
With no snapshots open it reclaims all old records and all old segments.

### `POST /recover`

Returns:

```json
{
  "cleaned_residue": ["wal-base.log.tmp"],
  "truncated": [{"file": "wal-00000001.log", "offset": 545, "bytes_dropped": 26, "reason": "truncated_frame_header"}],
  "truncated_offset": 545,
  "invalidated_txns": [2],
  "replayed_txns": 3,
  "commit_order": [1, 2, 3],
  "base_commit": 0,
  "commit": 3
}
```

* `cleaned_residue` – `.tmp`, `.resid` and `.merge` leftovers removed.
* `truncated` / `truncated_offset` – torn WAL tail truncated to the last intact
  frame, with the byte offset reported.
* `invalidated_txns` – transactions with begin/ops but no commit frame, or whose
  commit frame was lost in the torn tail. Never applied.
* `commit_order` – committed transaction commit numbers, in replay order.

Committed transactions are replayed in ascending commit-number order regardless
of physical frame order, so interleaved cross-volume transactions and
out-of-order commit frames (including stale segments left by an interrupted
merge) converge to the same state. Recovery is idempotent: running it again
yields the same state, commit number and invalidated set, and the process stays
up.
