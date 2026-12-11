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
