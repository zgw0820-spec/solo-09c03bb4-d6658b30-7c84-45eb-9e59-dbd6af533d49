# SAN target: per-LUN port keys, reservations and generations

A SAN target that shares LUNs between hosts. Ports hold per-LUN keys; a LUN
carries a generation counter and at most one write reservation. All state lives
on a local volume, written through a self-checksummed WAL, so a power cut is
recovered without losing committed transactions.

## Run

```sh
docker compose up --build
curl localhost:8080/health
```

Data is kept in the `san-data` volume. Without Docker:

```sh
SAN_DATA_DIR=/tmp/san python3 server.py
```

## Test

```sh
python3 -m unittest discover -s tests -t .
```

The suite covers the state machine, HTTP API, block streams, and recovery over
checked-in crash samples (`tests/test_samples.py` against `samples/` and
`tests/test_block_samples.py` against `samples/block_streams/`). Regenerate
samples with `python3 samples/make_samples.py` and
`python3 samples/make_block_samples.py`.

## Design

**Storage.** WAL segments (`wal-NNNNNNNN.log`) hold framed transactions:
`begin`, `op…`, `commit`. Each frame carries magic, length, txn id, sequence and
CRC32. `wal-base.log` is a checkpoint. Only local files are used.

**Recovery.** Start-up (and `POST /recover`) removes `.tmp`/`.resid`/`.merge`
residue, truncates a torn tail to the last intact frame and reports its offset,
and discards transactions with no commit frame (reported as `invalidated_txns`).
Committed transactions are ordered by commit number, not physical position, and
de-duplicated by `(txn, seq)` and commit number, so interleaved, out-of-order,
and stale post-merge segments all converge. Recovery is idempotent; the process
survives and keeps serving.

**Ports / keys.** Register, rotate, revoke per (LUN, port). Multiple ports may
share a key. Every change bumps the LUN generation; callers may pass
`expected_generation` for compare-and-set.

**Reservations.** `exclusive_write` admits only the holder's port and is
released when the holder is revoked. `all_registered_writable` admits every
registered port and survives revocation while any registered port remains,
clearing only when the last one is revoked.

**Controlled writes and preemption.** Writes verify the port key, optional
expected generation, and any exclusive reservation; violations reject with no
change. Cross-volume `POST /preempt` validates every listed LUN first and is
all-or-nothing: it evicts all ports sharing `old_key`, registers the taker with
`new_key`, and gives the taker an exclusive reservation on each LUN. Any invalid
LUN or generation mismatch rejects the entire request.

**Snapshots.** A snapshot is a pinned commit number, so opening one costs a
fixed small record regardless of volume count or data size. Reads resolve
per-volume versions as of the pinned commit.

**Online merge.** `POST /merge` never blocks reads or writes. Its cutoff is the
oldest open snapshot (current commit when none). It writes a base checkpoint,
prunes versions/records at or below the cutoff while keeping what the cutoff
snapshot needs, and deletes old segments. With no snapshot open it reclaims all
old records and segments.

**Block layer (SANB).** Volumes additionally expose a sparse 4 KiB block space
(default 64 GiB; create with `block_count`/`blocks`/`size_bytes`). A binary
big-endian `SANB` stream batches write (1), zero (2) and compare-write (3)
segments with per-segment CRC32, u64 start and u32 positive count. The parser
runs in fixed-size chunks and spools payloads under `blocks/staging/`; after
key/reservation/generation checks and compare-value verification pass, the
spool is renamed to an immutable `blocks/v-<hash>/d-<commit>.bin` delta and a
metadata-only `block_stream` transaction is committed through the same WAL.
Any validation failure rejects the whole batch with no block, generation or
commit change and reports the stream byte offset plus reason. Each block commit
appends a full sparse layout version, so snapshots pin block views exactly like
the JSON documents; merge prunes old block layouts and unlinks delta files no
retained view references (`block_bytes_reclaimed`). Recovery clears staging and
replays committed block transactions idempotently. Exports are ascending,
disjoint, non-all-zero type-1 streams over the current or a snapshot view
(whole volume or range) and round-trip into an equal empty volume. The
streaming codec/client keep a 32 MiB transfer under a 16 MiB traced-memory
increase; see `src/san/blockstream.py`, `src/san/blockstore.py` and
`src/san/client.py`, and `api/README.md` for the endpoint reference.

See `api/README.md` for the full endpoint reference.
