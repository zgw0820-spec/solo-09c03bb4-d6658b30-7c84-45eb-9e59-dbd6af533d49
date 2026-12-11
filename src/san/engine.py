"""Durable SAN target state: LUN/volume ports, reservations and MVCC snapshots.

Durability model
----------------
All control-plane changes are committed through a segmented WAL (see wal.py).
A transaction is a begin frame, one or more op frames and a commit frame.  A
transaction without a commit frame is residue from a crash and is never
applied.  Committed transactions are replayed strictly in commit-number order,
so two transactions whose frames interleave and whose commits arrive out of
order still converge on the same state.

A merge writes a base frame (state as of the oldest live snapshot, or current
state when no snapshot is open) and deletes old segments.  Base frames carry a
commit number; frames at or below it are ignored, and duplicate transactions
left behind by an interrupted post-merge delete are deduplicated by txn id.

Volume data is versioned per commit.  A snapshot only stores a commit number,
so opening one costs the same whether the target holds one volume or a
thousand.  Merge prunes versions at or below the oldest live snapshot while
keeping the version that snapshot needs; with no snapshots open, only the
current version survives and old WAL records/segments are reclaimed.
"""

import copy
import errno
import hashlib
import json
import os
import re
import threading
import time

from .errors import ApiError, bad_request, conflict, not_found, precondition_failed
from .wal import encode_frame, parse_frames
from .blockstream import (
    BLOCK_SIZE,
    CHUNK_SIZE,
    INSTR_WRITE,
    INSTR_ZERO,
    INSTR_COMPARE_WRITE,
    STREAM_MAGIC,
    STREAM_HEADER,
    SEGMENT_HEADER,
    BlockStreamError,
    parse_stream,
)
from .blockstore import BlockStore, apply_segments, layout_at

RES_EXCLUSIVE = "exclusive_write"
RES_ALL = "all_registered_writable"

# 64 GiB of 4 KiB blocks is the default volume size.
DEFAULT_BLOCK_COUNT = 64 * 1024 ** 3 // BLOCK_SIZE

_RES_ALIASES = {
    "exclusive_write": RES_EXCLUSIVE,
    "exclusive": RES_EXCLUSIVE,
    "write_exclusive": RES_EXCLUSIVE,
    "all_registered_writable": RES_ALL,
    "all_registered": RES_ALL,
    "registered_writable": RES_ALL,
}

_ID_RE = re.compile(r"^[^\s/]{1,128}$")
_MAX_BODY = 16 * 1024 * 1024


def _check_id(value, what):
    if not isinstance(value, str) or not _ID_RE.match(value):
        raise bad_request("%s must be a non-empty string without whitespace or '/'" % what)


def _check_key(value, what="key"):
    if not isinstance(value, str) or not value or len(value) > 4096:
        raise bad_request("%s must be a non-empty string" % what)


def _check_body(data):
    if not isinstance(data, dict):
        raise bad_request("data must be a JSON object")


def empty_state():
    return {"commit": 0, "volumes": {}}


def volume_data(volume):
    return volume["versions"][-1][1]


def version_at(volume, commit):
    for c, data in reversed(volume["versions"]):
        if c <= commit:
            return data
    return None


def _new_volume(vid, commit, block_count=DEFAULT_BLOCK_COUNT):
    return {
        "id": vid,
        "generation": 0,
        "created_commit": commit,
        "block_count": block_count,
        "ports": {},
        "reservation": None,
        "versions": [[commit, {}]],
        # Commit-ordered full sparse block layouts; [[commit, extents], ...].
        "block_versions": [[commit, []]],
    }


def _positive_int(value, what, *, allow_none=False):
    if value is None and allow_none:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise bad_request("%s must be a positive integer" % what)
    return value


def parse_block_count(block_count=None, blocks=None, size_bytes=None):
    """Resolve a create-volume size specification to a positive block count."""
    raw = block_count if block_count is not None else blocks
    if raw is not None:
        return _positive_int(raw, "block_count")
    if size_bytes is not None:
        size = _positive_int(size_bytes, "size_bytes")
        if size % BLOCK_SIZE != 0:
            raise bad_request("size_bytes must be a multiple of %d" % BLOCK_SIZE)
        return size // BLOCK_SIZE
    return DEFAULT_BLOCK_COUNT


def apply_ops(state, ops, commit):
    """Apply committed operations to `state`.  Must be deterministic."""
    for op in ops:
        kind = op["op"]
        if kind == "create_volume":
            vid = op["volume"]
            if vid not in state["volumes"]:
                bc = op.get("block_count", DEFAULT_BLOCK_COUNT)
                if isinstance(bc, bool) or not isinstance(bc, int) or bc <= 0:
                    bc = DEFAULT_BLOCK_COUNT
                state["volumes"][vid] = _new_volume(vid, commit, bc)
            continue

        vol = state["volumes"].get(op.get("volume"))
        if vol is None:
            continue

        if kind == "register":
            vol["ports"][op["port"]] = {"key": op["key"]}
            vol["generation"] += 1
        elif kind == "rotate":
            if op["port"] in vol["ports"]:
                vol["ports"][op["port"]]["key"] = op["new_key"]
            else:
                vol["ports"][op["port"]] = {"key": op["new_key"]}
            vol["generation"] += 1
        elif kind == "revoke":
            vol["ports"].pop(op["port"], None)
            res = vol["reservation"]
            if res is not None:
                if res["type"] == RES_EXCLUSIVE and res.get("holder") == op["port"]:
                    vol["reservation"] = None
                elif res["type"] == RES_ALL and not vol["ports"]:
                    vol["reservation"] = None
            vol["generation"] += 1
        elif kind == "reserve":
            vol["reservation"] = {
                "type": op["type"],
                "holder": op["port"] if op["type"] == RES_EXCLUSIVE else None,
            }
            vol["generation"] += 1
        elif kind == "release":
            vol["reservation"] = None
            vol["generation"] += 1
        elif kind == "write":
            data = copy.deepcopy(volume_data(vol))
            data.update(copy.deepcopy(op["data"]))
            vol["versions"].append([commit, data])
        elif kind == "block_stream":
            prior = vol.get("block_versions")
            base_layout = prior[-1][1] if prior else []
            new_layout = apply_segments(base_layout, op.get("segments") or [])
            vol.setdefault("block_versions", []).append([commit, new_layout])
            # A block batch is a mutating write: the volume generation advances
            # so clients can CAS against the generation they last observed.
            vol["generation"] += 1
        elif kind == "preempt":
            old_key = op["old_key"]
            for pid in [p for p, info in vol["ports"].items() if info["key"] == old_key]:
                del vol["ports"][pid]
            vol["ports"][op["port"]] = {"key": op["new_key"]}
            vol["reservation"] = {"type": RES_EXCLUSIVE, "holder": op["port"]}
            vol["generation"] += 1
        else:  # unknown ops are ignored so future records stay replayable
            continue
    state["commit"] = max(state.get("commit", 0), commit)
    return state


def trim_versions(state, cutoff, keep_newer):
    for vol in state["volumes"].values():
        entries = sorted(vol["versions"], key=lambda v: v[0])
        older = [v for v in entries if v[0] <= cutoff]
        newer = [v for v in entries if v[0] > cutoff]
        kept = []
        if older:
            kept.append(older[-1])
        if keep_newer:
            kept.extend(newer)
        vol["versions"] = kept

        block_entries = vol.get("block_versions")
        if block_entries is not None:
            bentries = sorted(block_entries, key=lambda v: v[0])
            bolder = [v for v in bentries if v[0] <= cutoff]
            bnewer = [v for v in bentries if v[0] > cutoff]
            bkept = []
            if bolder:
                bkept.append(bolder[-1])
            if keep_newer:
                bkept.extend(bnewer)
            vol["block_versions"] = bkept


def normalize_state(state):
    """Fill block-layer fields for states checkpointed by older versions."""
    for vol in state.get("volumes", {}).values():
        vol.setdefault("block_count", DEFAULT_BLOCK_COUNT)
        if not vol.get("block_versions"):
            vol["block_versions"] = [[vol.get("created_commit", state.get("commit", 0)), []]]
    return state


class Engine:
    def __init__(self, data_dir, fsync=True, segment_bytes=1024 * 1024,
                 checkpoint_on_recover=True):
        self.data_dir = os.path.abspath(data_dir)
        os.makedirs(self.data_dir, exist_ok=True)
        self.fsync = fsync
        self.segment_bytes = segment_bytes
        self.checkpoint_on_recover = checkpoint_on_recover

        self.lock = threading.RLock()
        self._merge_lock = threading.Lock()

        self.store = BlockStore(self.data_dir)

        self.state = empty_state()
        self._base_state = empty_state()
        self._base_commit = 0
        self.commit = 0
        self._events = []
        self._txn_counter = 1
        self._frame_seq = 1
        self._segment_counter = 0
        self._active_path = None
        self._active_fh = None
        self._merge_floor = 0
        self.snapshots = {}
        self._snapshot_counter = 1
        self.last_recovery = None

    # ---------------------------------------------------------------- paths
    def _base_path(self):
        return os.path.join(self.data_dir, "wal-base.log")

    def _segment_paths(self):
        out = []
        if not os.path.isdir(self.data_dir):
            return out
        for name in os.listdir(self.data_dir):
            m = re.match(r"^wal-(\d{8})\.log$", name)
            if m:
                out.append((int(m.group(1)), os.path.join(self.data_dir, name)))
        out.sort()
        return [p for _, p in out]

    def _residue_paths(self):
        out = []
        if not os.path.isdir(self.data_dir):
            return out
        for name in os.listdir(self.data_dir):
            if name.endswith(".tmp") or name.endswith(".resid") or name.endswith(".merge"):
                out.append(os.path.join(self.data_dir, name))
        return sorted(out)

    def _next_seq(self):
        seq = self._frame_seq
        self._frame_seq += 1
        return seq

    def _open_active_locked(self):
        if self._active_fh is not None:
            return
        while True:
            self._segment_counter += 1
            path = os.path.join(self.data_dir, "wal-%08d.log" % self._segment_counter)
            if not os.path.exists(path):
                break
        self._active_path = path
        self._active_fh = open(path, "ab", buffering=0)

    def _close_active_locked(self):
        if self._active_fh is not None:
            try:
                if self.fsync:
                    os.fsync(self._active_fh.fileno())
            except OSError:
                pass
            self._active_fh.close()
        self._active_fh = None
        self._active_path = None

    def _maybe_rotate_locked(self):
        if self._active_path is None:
            return
        try:
            size = os.path.getsize(self._active_path)
        except OSError:
            size = 0
        if size >= self.segment_bytes:
            self._close_active_locked()

    def _append_frames_locked(self, frames, sync):
        self._open_active_locked()
        blob = b"".join(frames)
        self._active_fh.write(blob)
        if sync and self.fsync:
            os.fsync(self._active_fh.fileno())

    # ------------------------------------------------------------- recovery
    def _build_event_frame(self, event):
        tid = event["txn"]
        frames = [encode_frame(tid, self._next_seq(), {"t": "begin", "op": event["ops"][0]["op"] if event["ops"] else "noop"})]
        for op in event["ops"]:
            frames.append(encode_frame(tid, self._next_seq(), {"t": "op", "op": op}))
        frames.append(encode_frame(tid, self._next_seq(), {"t": "commit", "commit": event["commit"]}))
        return frames

    def _write_base_file(self, base_state, retained_events):
        path = self._base_path()
        tmp = path + ".tmp"
        frames = [encode_frame(0, self._next_seq(), {"t": "base", "commit": base_state["commit"], "state": base_state})]
        for event in retained_events:
            frames.extend(self._build_event_frame(event))
        with open(tmp, "wb") as fh:
            fh.write(b"".join(frames))
            fh.flush()
            if self.fsync:
                os.fsync(fh.fileno())
        os.replace(tmp, path)
        self._fsync_dir()

    def _fsync_dir(self):
        try:
            fd = os.open(self.data_dir, os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        except OSError:
            pass

    def _parse_file(self, path, report):
        with open(path, "rb") as fh:
            data = fh.read()
        frames, truncate_at, reason = parse_frames(data)
        if truncate_at is not None:
            with open(path, "r+b") as fh:
                fh.truncate(truncate_at)
                fh.flush()
                if self.fsync:
                    os.fsync(fh.fileno())
            report["truncated"].append({
                "file": os.path.basename(path),
                "offset": truncate_at,
                "bytes_dropped": len(data) - truncate_at,
                "reason": reason,
            })
        return frames

    def recover(self):
        """Rebuild state from local WAL/segments.  Safe to call repeatedly."""
        report = {
            "ok": True,
            "cleaned_residue": [],
            "cleaned_staging": [],
            "truncated": [],
            "invalidated_txns": [],
            "replayed_txns": 0,
            "commit_order": [],
            "base_commit": 0,
            "commit": 0,
            "checkpointed": False,
        }
        with self.lock:
            self._close_active_locked()

            for path in self._residue_paths():
                try:
                    os.remove(path)
                    report["cleaned_residue"].append(os.path.basename(path))
                except OSError:
                    pass

            # Uncommitted block-stream spools are staging residue from a crash;
            # committed block bytes live in immutable delta files referenced by
            # replayed transactions and are kept (recovery is idempotent).
            report["cleaned_staging"] = [
                item["file"] for item in self.store.clear_staging()
            ]

            files = []
            if os.path.exists(self._base_path()):
                files.append(self._base_path())
            segments = self._segment_paths()
            files.extend(segments)

            max_seg = 0
            for p in segments:
                m = re.search(r"wal-(\d{8})\.log$", p)
                if m:
                    max_seg = max(max_seg, int(m.group(1)))
            self._segment_counter = max_seg

            base_state = None
            base_commit = 0
            txns = {}
            order_seen = []
            max_seq = 0
            seen_frames = set()
            for path in files:
                for frame in self._parse_file(path, report):
                    max_seq = max(max_seq, frame.seq)
                    payload = frame.payload
                    t = payload.get("t")
                    tid = frame.txn_id
                    if t == "base":
                        base_state = payload.get("state") or empty_state()
                        base_commit = int(payload.get("commit", 0))
                        continue
                    # Interrupted merges can leave a stale segment next to the
                    # new checkpoint.  Frames are deduplicated by (txn, seq) so
                    # such a segment is replayed at most once.
                    key = (tid, frame.seq)
                    if key in seen_frames:
                        continue
                    seen_frames.add(key)
                    if t == "begin":
                        entry = txns.setdefault(tid, {"ops": [], "commit": None, "begin": True})
                        entry["begin"] = True
                    elif t == "op":
                        entry = txns.setdefault(tid, {"ops": [], "commit": None, "begin": False})
                        entry["ops"].append(payload.get("op") or {})
                    elif t == "commit":
                        entry = txns.setdefault(tid, {"ops": [], "commit": None, "begin": False})
                        entry["commit"] = int(payload.get("commit", 0))
                    if tid not in order_seen:
                        order_seen.append(tid)

            if report["truncated"]:
                last = report["truncated"][-1]
                report["truncated_offset"] = last["offset"]
                report["truncated_file"] = last["file"]

            invalid = []
            complete = []
            for tid in order_seen:
                entry = txns[tid]
                if entry["commit"] is None:
                    if entry["begin"] or entry["ops"]:
                        invalid.append(tid)
                else:
                    complete.append((entry["commit"], tid, entry["ops"]))

            complete.sort(key=lambda item: (item[0], item[1]))

            state = copy.deepcopy(base_state) if base_state is not None else empty_state()
            if base_state is not None:
                state["commit"] = base_commit
            normalize_state(state)

            seen_txns = set()
            seen_commits = set()
            applied_commits = []
            applied_events = []
            for commit, tid, ops in complete:
                if commit <= base_commit:
                    continue
                if tid in seen_txns:
                    continue
                if commit in seen_commits:
                    # A commit number is unique to one transaction.  Keeping the
                    # first occurrence makes duplicated stale segments harmless.
                    continue
                seen_txns.add(tid)
                seen_commits.add(commit)
                apply_ops(state, ops, commit)
                applied_events.append({"commit": commit, "txn": tid, "ops": ops})
                applied_commits.append(commit)

            self.state = state
            base_for_engine = copy.deepcopy(base_state) if base_state is not None else empty_state()
            normalize_state(base_for_engine)
            self._base_state = base_for_engine
            self._base_commit = base_commit
            self._events = applied_events
            self.commit = max([base_commit] + applied_commits)
            max_tid = max(order_seen) if order_seen else 0
            self._txn_counter = max(self._txn_counter, max_tid + 1)
            self._frame_seq = max(self._frame_seq, max_seq + 1)
            self._merge_floor = 0
            closed = sorted(self.snapshots)
            self.snapshots = {}

            if "truncated_offset" not in report:
                report["truncated_offset"] = None
            report["invalidated_txns"] = sorted(invalid)
            report["replayed_txns"] = len(applied_events)
            report["commit_order"] = applied_commits
            report["base_commit"] = base_commit
            report["commit"] = self.commit
            report["closed_snapshots"] = closed

            if self.checkpoint_on_recover:
                cp = copy.deepcopy(self.state)
                trim_versions(cp, self.commit, keep_newer=False)
                cp["commit"] = self.commit
                self._write_base_file(cp, [])
                for path in self._segment_paths():
                    try:
                        os.remove(path)
                    except OSError:
                        pass
                self._active_path = None
                self._active_fh = None
                self._base_state = copy.deepcopy(cp)
                self._base_commit = self.commit
                self._events = []
                report["checkpointed"] = True

            self.last_recovery = report
            return report

    def close(self):
        with self.lock:
            self._close_active_locked()

    def start(self):
        try:
            return self.recover()
        except Exception as exc:  # keep the process alive; surface the failure
            self.last_recovery = {"ok": False, "error": str(exc)}
            return self.last_recovery

    # -------------------------------------------------------------- commit
    def _commit_locked(self, kind, ops):
        commit = self.commit + 1
        tid = self._txn_counter
        self._txn_counter += 1
        frames = [encode_frame(tid, self._next_seq(), {"t": "begin", "op": kind})]
        for op in ops:
            frames.append(encode_frame(tid, self._next_seq(), {"t": "op", "op": op}))
        frames.append(encode_frame(tid, self._next_seq(), {"t": "commit", "commit": commit}))
        try:
            self._append_frames_locked(frames, sync=True)
        except OSError as exc:
            raise ApiError(500, "wal_write_failed", "could not persist transaction: %s" % exc)
        apply_ops(self.state, ops, commit)
        self.commit = commit
        self._events.append({"commit": commit, "txn": tid, "ops": copy.deepcopy(ops)})
        self._maybe_rotate_locked()
        return commit, tid

    # ------------------------------------------------------------ helpers
    def _vol(self, vid, state=None):
        state = state if state is not None else self.state
        vol = state["volumes"].get(vid)
        if vol is None:
            raise not_found("volume %r does not exist" % vid, "unknown_volume")
        return vol

    def _check_port(self, vol, port, key, code="key_mismatch"):
        info = vol["ports"].get(port)
        if info is None or info["key"] != key:
            raise ApiError(403, code, "port %r is not registered with the supplied key" % port)

    def _check_generation(self, vol, expected):
        if expected is None:
            return
        if not isinstance(expected, int) or isinstance(expected, bool):
            raise bad_request("expected_generation must be an integer")
        if vol["generation"] != expected:
            raise precondition_failed(
                "generation mismatch for volume %r: expected %d, current %d"
                % (vol["id"], expected, vol["generation"]),
                "generation_mismatch",
            )

    def _commit(self, kind, ops):
        with self.lock:
            return self._commit_locked(kind, ops)

    # ------------------------------------------------------------ volumes
    def create_volume(self, vid, block_count=None, size_bytes=None, blocks=None):
        _check_id(vid, "volume id")
        bc = parse_block_count(block_count, blocks, size_bytes)
        with self.lock:
            if vid in self.state["volumes"]:
                raise conflict("volume %r already exists" % vid, "volume_exists")
            commit, _ = self._commit_locked(
                "create_volume",
                [{"op": "create_volume", "volume": vid, "block_count": bc}],
            )
            vol = self.state["volumes"][vid]
            return self._volume_view(vol, commit)

    def list_volumes(self):
        with self.lock:
            return {"commit": self.commit, "volumes": [self._volume_view(v) for v in self.state["volumes"].values()]}

    def get_volume(self, vid):
        with self.lock:
            return self._volume_view(self._vol(vid))

    def _volume_view(self, vol, commit=None):
        current_layout = vol.get("block_versions", [[vol.get("created_commit", 0), []]])[-1][1]
        return {
            "id": vol["id"],
            "generation": vol["generation"],
            "created_commit": vol["created_commit"],
            "block_count": vol.get("block_count", DEFAULT_BLOCK_COUNT),
            "block_size": BLOCK_SIZE,
            "block_extents": len(current_layout),
            "ports": {p: {"key": i["key"]} for p, i in vol["ports"].items()},
            "reservation": copy.deepcopy(vol["reservation"]),
            "data": copy.deepcopy(volume_data(vol)),
            "commit": self.commit if commit is None else commit,
        }

    # -------------------------------------------------------------- ports
    def register(self, vid, port, key, expected_generation=None):
        _check_id(port, "port id")
        _check_key(key)
        with self.lock:
            vol = self._vol(vid)
            self._check_generation(vol, expected_generation)
            if port in vol["ports"]:
                raise conflict("port %r is already registered on volume %r" % (port, vid), "port_exists")
            commit, _ = self._commit_locked(
                "register", [{"op": "register", "volume": vid, "port": port, "key": key}]
            )
            return {"volume": vid, "port": port, "generation": self.state["volumes"][vid]["generation"], "commit": commit}

    def rotate(self, vid, port, old_key, new_key):
        _check_key(old_key, "old_key")
        _check_key(new_key, "new_key")
        with self.lock:
            vol = self._vol(vid)
            self._check_port(vol, port, old_key)
            commit, _ = self._commit_locked(
                "rotate",
                [{"op": "rotate", "volume": vid, "port": port, "old_key": old_key, "new_key": new_key}],
            )
            return {"volume": vid, "port": port, "generation": self.state["volumes"][vid]["generation"], "commit": commit}

    def revoke(self, vid, port, key, expected_generation=None):
        _check_key(key)
        with self.lock:
            vol = self._vol(vid)
            self._check_port(vol, port, key)
            self._check_generation(vol, expected_generation)
            commit, _ = self._commit_locked(
                "revoke", [{"op": "revoke", "volume": vid, "port": port, "key": key}]
            )
            return {"volume": vid, "port": port, "generation": self.state["volumes"][vid]["generation"], "commit": commit}

    # -------------------------------------------------------- reservations
    def reserve(self, vid, port, key, rtype, expected_generation=None):
        _check_key(key)
        if not isinstance(rtype, str) or rtype not in _RES_ALIASES:
            raise bad_request("reservation type must be exclusive_write or all_registered_writable")
        rtype = _RES_ALIASES[rtype]
        with self.lock:
            vol = self._vol(vid)
            self._check_port(vol, port, key)
            self._check_generation(vol, expected_generation)
            if vol["reservation"] is not None:
                raise conflict("volume %r already has a reservation" % vid, "reservation_exists")
            commit, _ = self._commit_locked(
                "reserve", [{"op": "reserve", "volume": vid, "port": port, "key": key, "type": rtype}]
            )
            return {
                "volume": vid,
                "reservation": copy.deepcopy(self.state["volumes"][vid]["reservation"]),
                "generation": self.state["volumes"][vid]["generation"],
                "commit": commit,
            }

    def release(self, vid, port, key, expected_generation=None):
        _check_key(key)
        with self.lock:
            vol = self._vol(vid)
            self._check_port(vol, port, key)
            self._check_generation(vol, expected_generation)
            res = vol["reservation"]
            if res is None:
                raise conflict("volume %r has no reservation" % vid, "no_reservation")
            if res["type"] == RES_EXCLUSIVE and res.get("holder") != port:
                raise ApiError(403, "not_reservation_holder", "only the exclusive holder may release")
            commit, _ = self._commit_locked(
                "release", [{"op": "release", "volume": vid, "port": port, "key": key}]
            )
            return {"volume": vid, "generation": self.state["volumes"][vid]["generation"], "commit": commit}

    # --------------------------------------------------------------- write
    def write(self, vid, port, key, data, expected_generation=None):
        _check_key(key)
        _check_body(data)
        with self.lock:
            vol = self._vol(vid)
            self._check_port(vol, port, key)
            self._check_generation(vol, expected_generation)
            res = vol["reservation"]
            if res is not None and res["type"] == RES_EXCLUSIVE and res.get("holder") != port:
                raise conflict(
                    "volume %r is exclusively reserved by another port" % vid, "exclusive_reservation"
                )
            commit, _ = self._commit_locked(
                "write", [{"op": "write", "volume": vid, "port": port, "key": key, "data": copy.deepcopy(data)}]
            )
            return {
                "volume": vid,
                "data": copy.deepcopy(volume_data(self.state["volumes"][vid])),
                "generation": self.state["volumes"][vid]["generation"],
                "commit": commit,
            }

    # ------------------------------------------------------- block streams
    @staticmethod
    def _quiet_remove(path):
        try:
            if path and os.path.exists(path):
                os.remove(path)
        except OSError:
            pass

    def _validate_range(self, vol, start, count):
        if isinstance(start, bool) or not isinstance(start, int) or start < 0:
            raise bad_request("start must be a non-negative integer")
        bc = vol.get("block_count", DEFAULT_BLOCK_COUNT)
        if count is None:
            count = bc - start
        else:
            if isinstance(count, bool) or not isinstance(count, int) or count <= 0:
                raise bad_request("count must be a positive integer")
        if start + count > bc:
            raise ApiError(
                400, "block_range_out_of_bounds",
                "range blocks [%d, %d) exceeds volume block count %d" % (start, start + count, bc),
                details={"start": start, "count": count, "block_count": bc},
            )
        return start, count, bc

    def _layout_for_view_locked(self, vol, commit=None, snapshot=None):
        if snapshot is not None:
            snap = self._snapshot(snapshot)
            commit = snap["commit"]
        if commit is None:
            bv = vol.get("block_versions") or [[vol.get("created_commit", 0), []]]
            return bv[-1][1]
        if isinstance(commit, bool) or not isinstance(commit, int):
            raise bad_request("commit must be an integer")
        if commit > self.commit:
            raise bad_request("commit %d is ahead of current commit %d" % (commit, self.commit))
        floor = max(self._base_commit, self._merge_floor)
        if commit < floor:
            raise conflict(
                "commit %d is older than the retained base commit %d" % (commit, floor),
                "snapshot_too_old",
            )
        return layout_at(vol.get("block_versions", []), commit)

    def _check_compare_values_locked(self, vol, plan, spool_path):
        """Verify every compare-write's expected half against current blocks."""
        layout = vol.get("block_versions", [[vol["created_commit"], []]])[-1][1]
        with open(spool_path, "rb") as sp:
            for seg in plan.segments:
                if seg.instr != INSTR_COMPARE_WRITE:
                    continue
                expected_len = seg.blocks * BLOCK_SIZE
                sp.seek(seg.spool_offset)
                offset_in_segment = 0
                for chunk in self.store.iter_range_chunks(
                    layout, seg.start, seg.blocks, CHUNK_SIZE
                ):
                    want = sp.read(len(chunk))
                    if len(want) != len(chunk):
                        raise ApiError(
                            409, "block_compare_mismatch",
                            "compare-write segment %d payload is truncated" % seg.index,
                        )
                    if want != chunk:
                        mismatch_block = seg.start
                        for off in range(0, len(chunk), BLOCK_SIZE):
                            block_no = seg.start + offset_in_segment // BLOCK_SIZE + off // BLOCK_SIZE
                            if chunk[off:off + BLOCK_SIZE] != want[off:off + BLOCK_SIZE]:
                                mismatch_block = block_no
                                break
                        raise ApiError(
                            409, "block_compare_mismatch",
                            "compare-write on volume %r rejected: current value at block %d "
                            "does not match the expected value" % (vol["id"], mismatch_block),
                            details={
                                "segment_index": seg.index,
                                "start_block": seg.start,
                                "mismatch_block": mismatch_block,
                                "instruction": INSTR_COMPARE_WRITE,
                            },
                        )
                    offset_in_segment += len(chunk)
                if offset_in_segment != expected_len:
                    raise ApiError(
                        409, "block_compare_mismatch",
                        "compare-write segment %d length mismatch" % seg.index,
                    )

    def commit_block_stream(self, vid, port, key, source, expected_generation=None):
        """Validate and atomically commit one SANB batch.

        ``source`` is a binary file-like, bytes, or a path.  Structural parsing
        and CRC/spooling happen streaming (bounded memory); all authorization,
        generation, reservation and compare-value checks plus the WAL commit
        happen under the engine lock, so a rejection changes nothing.
        """
        _check_key(key)
        spool_path = self.store.new_spool_path()
        spool_fh = open(spool_path, "wb", buffering=CHUNK_SIZE)
        plan = None
        try:
            with self.lock:
                vol = self._vol(vid)
                block_limit = vol.get("block_count", DEFAULT_BLOCK_COUNT)
            try:
                plan = parse_stream(
                    source, block_limit=block_limit, spool_fh=spool_fh,
                    chunk_size=CHUNK_SIZE,
                )
                spool_fh.flush()
                if self.fsync:
                    os.fsync(spool_fh.fileno())
            finally:
                spool_fh.close()
        except BaseException:
            try:
                spool_fh.close()
            except OSError:
                pass
            self._quiet_remove(spool_path)
            raise

        try:
            with self.lock:
                vol = self._vol(vid)
                self._check_port(vol, port, key)
                self._check_generation(vol, expected_generation)
                res = vol["reservation"]
                if res is not None and res["type"] == RES_EXCLUSIVE and res.get("holder") != port:
                    raise conflict(
                        "volume %r is exclusively reserved by another port" % vid,
                        "exclusive_reservation",
                    )
                # Current-value comparison is the last validation before publish.
                self._check_compare_values_locked(vol, plan, spool_path)

                commit = self.commit + 1
                delta_rel = self.store.publish_spool(spool_path, vid, commit)
                spool_path = None  # ownership moved into the block store

                op_segments = []
                n_write = n_zero = n_compare = 0
                n_blocks = 0
                for seg in plan.segments:
                    item = {"i": seg.instr, "s": seg.start, "n": seg.blocks}
                    n_blocks += seg.blocks
                    if seg.instr == INSTR_ZERO:
                        n_zero += 1
                    else:
                        data_offset = seg.spool_offset
                        data_len = seg.blocks * BLOCK_SIZE
                        if seg.instr == INSTR_COMPARE_WRITE:
                            n_compare += 1
                            # Payload is current||new; the committed extent is new.
                            data_offset += data_len
                        else:
                            n_write += 1
                        item.update({"f": delta_rel, "o": data_offset, "l": data_len})
                    op_segments.append(item)

                op = {
                    "op": "block_stream",
                    "volume": vid,
                    "port": port,
                    "key": key,
                    "segments": op_segments,
                }
                commit2, tid = self._commit_locked("block_stream", [op])
                if commit2 != commit:  # pragma: no cover - lock makes this impossible
                    raise ApiError(500, "commit_number_conflict", "unexpected commit assignment")
                new_vol = self.state["volumes"][vid]
                return {
                    "volume": vid,
                    "commit": commit2,
                    "txn": tid,
                    "generation": new_vol["generation"],
                    "segments": len(op_segments),
                    "write_segments": n_write,
                    "zero_segments": n_zero,
                    "compare_segments": n_compare,
                    "blocks": n_blocks,
                    "stream_bytes": plan.size,
                }
        except ApiError:
            raise
        finally:
            if spool_path is not None:
                self._quiet_remove(spool_path)

    def build_export_plan(self, vid, start=0, count=None, commit=None, snapshot=None):
        """Return ascending, disjoint, non-all-zero type-1 export segments.

        Each plan item is ``{start, count, file, offset, length, crc}`` where
        ``file/offset/length`` address the payload bytes in an immutable delta
        file and ``crc`` is the CRC32 of the emitted payload (computed in a
        streaming pre-pass).  Range/snapshot resolution is done under the lock;
        file scanning happens afterwards without holding it.
        """
        with self.lock:
            vol = self._vol(vid)
            start, count, _bc = self._validate_range(vol, start, count)
            layout = self._layout_for_view_locked(vol, commit, snapshot)
            candidates = []
            range_end = start + count
            for es, ee, ref in sorted(layout, key=lambda e: e[0]):
                if ee <= start or es >= range_end or ref is None:
                    continue
                a = max(es, start)
                b = min(ee, range_end)
                file_offset = int(ref["o"]) + (a - es) * BLOCK_SIZE
                length = (b - a) * BLOCK_SIZE
                candidates.append({
                    "start": a,
                    "count": b - a,
                    "file": ref["f"],
                    "offset": file_offset,
                    "length": length,
                })

        plan = []
        for cand in candidates:
            crc, all_zero = self.store.scan_region(
                cand["file"], cand["offset"], cand["length"]
            )
            # The exported stream only carries non-all-zero write segments.
            if all_zero:
                continue
            cand["crc"] = crc
            plan.append(cand)
        return plan

    @staticmethod
    def export_length(plan):
        return STREAM_HEADER.size + sum(SEGMENT_HEADER.size + s["length"] for s in plan)

    def iter_export_bytes(self, plan, chunk_size=CHUNK_SIZE):
        """Yield the complete SANB export for ``plan`` in bounded chunks."""
        yield STREAM_HEADER.pack(STREAM_MAGIC, len(plan))
        for seg in plan:
            yield SEGMENT_HEADER.pack(
                INSTR_WRITE, seg["start"], seg["count"], seg["length"], seg["crc"]
            )
            with open(self.store.abs_path(seg["file"]), "rb") as fh:
                fh.seek(seg["offset"])
                remaining = seg["length"]
                while remaining > 0:
                    chunk = fh.read(min(chunk_size, remaining))
                    if not chunk:
                        raise ApiError(
                            500, "block_extent_missing",
                            "committed block extent %s is unreadable" % seg["file"],
                        )
                    yield chunk
                    remaining -= len(chunk)

    def export_block_stream(self, vid, start=0, count=None, commit=None, snapshot=None):
        """Convenience generator producing the full SANB export byte stream."""
        plan = self.build_export_plan(vid, start, count, commit=commit, snapshot=snapshot)
        return self.iter_export_bytes(plan)

    def export_block_stream_to_file(self, vid, dest_path, start=0, count=None,
                                    commit=None, snapshot=None):
        plan = self.build_export_plan(vid, start, count, commit=commit, snapshot=snapshot)
        total = 0
        with open(dest_path, "wb") as fh:
            for chunk in self.iter_export_bytes(plan):
                fh.write(chunk)
                total += len(chunk)
        return {"segments": len(plan), "bytes": total, "length": self.export_length(plan)}

    def read_blocks(self, vid, start=0, count=1, commit=None, snapshot=None):
        """Read a block range as raw bytes (small ranges / tests)."""
        with self.lock:
            vol = self._vol(vid)
            start, count, _bc = self._validate_range(vol, start, count)
            layout = self._layout_for_view_locked(vol, commit, snapshot)
            return b"".join(self.store.iter_range_chunks(layout, start, count))

    def hash_blocks(self, vid, start=0, count=None, commit=None, snapshot=None):
        """Streaming SHA-256 of a block range (used by verification tooling)."""
        digest = hashlib.sha256()
        with self.lock:
            vol = self._vol(vid)
            start, count, _bc = self._validate_range(vol, start, count)
            layout = self._layout_for_view_locked(vol, commit, snapshot)
            chunks = list(self.store.iter_range_chunks(layout, start, count))
        for chunk in chunks:
            digest.update(chunk)
        return digest.hexdigest()

    # ------------------------------------------------------------ preempt
    def preempt(self, port, old_key, new_key, volumes, expected_generation=None):
        _check_id(port, "port id")
        _check_key(old_key, "old_key")
        _check_key(new_key, "new_key")
        if not isinstance(volumes, list) or not volumes:
            raise bad_request("volumes must be a non-empty list")
        global_expected = expected_generation
        if global_expected is not None and (not isinstance(global_expected, int) or isinstance(global_expected, bool)):
            raise bad_request("expected_generation must be an integer")

        targets = []
        seen = set()
        for item in volumes:
            if isinstance(item, str):
                vid, expected = item, global_expected
            elif isinstance(item, dict):
                vid = item.get("id") or item.get("volume")
                expected = item.get("expected_generation", global_expected)
            else:
                raise bad_request("each volume must be an id or an object with an id")
            _check_id(vid, "volume id")
            if vid in seen:
                raise bad_request("volume %r listed more than once" % vid)
            seen.add(vid)
            targets.append((vid, expected))

        with self.lock:
            planned = []
            for vid, expected in targets:
                vol = self._vol(vid)
                self._check_generation(vol, expected)
                if not any(info["key"] == old_key for info in vol["ports"].values()):
                    raise ApiError(
                        403,
                        "key_mismatch",
                        "no port on volume %r is registered with old_key" % vid,
                    )
                planned.append(vid)

            ops = [
                {
                    "op": "preempt",
                    "volume": vid,
                    "port": port,
                    "old_key": old_key,
                    "new_key": new_key,
                }
                for vid in planned
            ]
            commit, _ = self._commit_locked("preempt", ops)
            return {
                "port": port,
                "volumes": planned,
                "commit": commit,
                "generations": {vid: self.state["volumes"][vid]["generation"] for vid in planned},
                "reservations": {
                    vid: copy.deepcopy(self.state["volumes"][vid]["reservation"]) for vid in planned
                },
            }

    # ----------------------------------------------------------- snapshots
    def open_snapshot(self, commit=None):
        with self.lock:
            if commit is None:
                commit = self.commit
            if not isinstance(commit, int) or isinstance(commit, bool):
                raise bad_request("commit must be an integer")
            floor = max(self._base_commit, self._merge_floor)
            if commit < floor:
                raise conflict(
                    "commit %d is older than the retained base commit %d" % (commit, floor),
                    "snapshot_too_old",
                )
            if commit > self.commit:
                raise bad_request("commit %d is ahead of current commit %d" % (commit, self.commit))
            sid = "snap-%d" % self._snapshot_counter
            self._snapshot_counter += 1
            self.snapshots[sid] = {"id": sid, "commit": commit}
            # O(1) regardless of volume count: no per-volume copy is made.
            return {"snapshot": sid, "commit": commit, "open_snapshots": len(self.snapshots)}

    def list_snapshots(self):
        with self.lock:
            snaps = sorted(self.snapshots.values(), key=lambda s: s["commit"])
            return {"snapshots": [dict(s) for s in snaps]}

    def close_snapshot(self, sid):
        with self.lock:
            snap = self.snapshots.pop(sid, None)
            if snap is None:
                raise not_found("snapshot %r does not exist" % sid, "unknown_snapshot")
            return {"snapshot": sid, "commit": snap["commit"], "open_snapshots": len(self.snapshots)}

    def _snapshot(self, sid):
        snap = self.snapshots.get(sid)
        if snap is None:
            raise not_found("snapshot %r does not exist" % sid, "unknown_snapshot")
        return snap

    def snapshot_volumes(self, sid):
        with self.lock:
            snap = self._snapshot(sid)
            out = {}
            for vid, vol in self.state["volumes"].items():
                if vol["created_commit"] > snap["commit"]:
                    continue
                data = version_at(vol, snap["commit"])
                if data is None:
                    continue
                out[vid] = {"id": vid, "data": copy.deepcopy(data)}
            return {"snapshot": sid, "commit": snap["commit"], "volumes": out}

    def snapshot_volume(self, sid, vid):
        with self.lock:
            snap = self._snapshot(sid)
            vol = self._vol(vid)
            if vol["created_commit"] > snap["commit"]:
                raise not_found("volume %r did not exist at commit %d" % (vid, snap["commit"]), "unknown_volume")
            data = version_at(vol, snap["commit"])
            if data is None:
                raise not_found("volume %r had no state at commit %d" % (vid, snap["commit"]), "unknown_volume")
            return {"snapshot": sid, "commit": snap["commit"], "volume": vid, "data": copy.deepcopy(data)}

    # --------------------------------------------------------------- merge
    def _state_at_locked(self, commit):
        state = copy.deepcopy(self._base_state)
        state["commit"] = self._base_commit
        for event in self._events:
            if self._base_commit < event["commit"] <= commit:
                apply_ops(state, event["ops"], event["commit"])
        state["commit"] = commit
        return state

    def merge(self):
        with self._merge_lock:
            with self.lock:
                if self.snapshots:
                    cutoff = min(s["commit"] for s in self.snapshots.values())
                else:
                    cutoff = self.commit
                self._merge_floor = cutoff
                base_state = self._state_at_locked(cutoff)
                trim_versions(base_state, cutoff, keep_newer=False)
                base_state["commit"] = cutoff
                retained = [copy.deepcopy(e) for e in self._events if e["commit"] > cutoff]
                old_segments = self._segment_paths()
                self._close_active_locked()
                pruned_events = sum(1 for e in self._events if e["commit"] <= cutoff)
                before_versions = self._version_entries_locked()
                self._trim_live_versions_locked(cutoff)
                after_versions = self._version_entries_locked()

            error = None
            try:
                self._write_base_file(base_state, retained)
                for path in old_segments:
                    try:
                        os.remove(path)
                    except OSError as exc:
                        if exc.errno != errno.ENOENT:
                            raise
                self._fsync_dir()
            except OSError as exc:
                error = exc

            with self.lock:
                self._merge_floor = 0
                block_removed = 0
                block_reclaimed = 0
                block_gc_names = []
                if error is None:
                    self._base_state = copy.deepcopy(base_state)
                    self._base_commit = cutoff
                    # Keep events that committed while the base file was being
                    # written; they live in segments the merge did not remove.
                    self._events = [e for e in self._events if e["commit"] > cutoff]
                    # Online block reclamation: delete immutable delta files no
                    # retained layout (cutoff snapshot view + newer versions)
                    # references.  Done under the lock so a concurrent block
                    # commit cannot publish a delta that GC then unlinks.
                    keep_refs = set()
                    for vol in self.state["volumes"].values():
                        for _c, layout in vol.get("block_versions", []):
                            keep_refs.update(self.store.referenced_files([layout]))
                    block_removed, block_reclaimed, block_gc_names = self.store.gc(keep_refs)
                return {
                    "ok": error is None,
                    "error": str(error) if error else None,
                    "cutoff_commit": cutoff,
                    "base_commit": self._base_commit,
                    "open_snapshots": sorted(self.snapshots),
                    "segments_removed": len(old_segments) if error is None else 0,
                    "records_pruned": pruned_events if error is None else 0,
                    "versions_pruned": (before_versions - after_versions) if error is None else 0,
                    "retained_events": len(self._events),
                    "block_files_removed": block_removed,
                    "block_bytes_reclaimed": block_reclaimed,
                    "block_files_reclaimed": block_gc_names,
                }

    def _version_entries_locked(self):
        return sum(len(v["versions"]) for v in self.state["volumes"].values())

    def _trim_live_versions_locked(self, cutoff):
        for vol in self.state["volumes"].values():
            entries = sorted(vol["versions"], key=lambda v: v[0])
            older = [v for v in entries if v[0] <= cutoff]
            newer = [v for v in entries if v[0] > cutoff]
            kept = ([older[-1]] if older else []) + newer
            vol["versions"] = kept

            block_entries = vol.get("block_versions")
            if block_entries is not None:
                bentries = sorted(block_entries, key=lambda v: v[0])
                bolder = [v for v in bentries if v[0] <= cutoff]
                bnewer = [v for v in bentries if v[0] > cutoff]
                vol["block_versions"] = ([bolder[-1]] if bolder else []) + bnewer

    # --------------------------------------------------------------- stats
    def stats(self):
        with self.lock:
            wal_bytes = 0
            files = []
            base = self._base_path()
            if os.path.exists(base):
                wal_bytes += os.path.getsize(base)
                files.append(os.path.basename(base))
            for p in self._segment_paths():
                wal_bytes += os.path.getsize(p)
                files.append(os.path.basename(p))
            block_bytes, block_files = self.store.disk_bytes()
            block_extents = 0
            block_versions = 0
            block_count_total = 0
            for vol in self.state["volumes"].values():
                bv = vol.get("block_versions", [])
                block_versions += len(bv)
                if bv:
                    block_extents += len(bv[-1][1])
                block_count_total += vol.get("block_count", DEFAULT_BLOCK_COUNT)
            return {
                "commit": self.commit,
                "base_commit": self._base_commit,
                "volumes": len(self.state["volumes"]),
                "ports": sum(len(v["ports"]) for v in self.state["volumes"].values()),
                "open_snapshots": len(self.snapshots),
                # Snapshot overhead is per snapshot, not per volume.
                "snapshot_memory_bytes": len(self.snapshots) * 128,
                "version_entries": self._version_entries_locked(),
                "events": len(self._events),
                "wal_bytes": wal_bytes,
                "wal_files": sorted(files),
                "block_size": BLOCK_SIZE,
                "block_count_total": block_count_total,
                "block_versions": block_versions,
                "block_extents": block_extents,
                "block_bytes": block_bytes,
                "block_files": block_files,
                "last_recovery": self.last_recovery,
            }


# Convenience aliases for the block-stream API (same implementation).
Engine.receive_block_stream = Engine.commit_block_stream
Engine.submit_block_stream = Engine.commit_block_stream
Engine.commit_blocks = Engine.commit_block_stream
Engine.write_block_stream = Engine.commit_block_stream
Engine.export_blocks = Engine.export_block_stream
Engine.stream_blocks = Engine.export_block_stream
Engine.send_block_stream = Engine.export_block_stream
Engine.get_block_stream = Engine.export_block_stream
Engine.read_block_range = Engine.read_blocks
Engine.block_hash = Engine.hash_blocks
