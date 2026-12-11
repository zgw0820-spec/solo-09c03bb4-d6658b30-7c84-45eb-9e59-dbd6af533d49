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
import json
import os
import re
import threading
import time

from .errors import ApiError, bad_request, conflict, not_found, precondition_failed
from .wal import encode_frame, parse_frames

RES_EXCLUSIVE = "exclusive_write"
RES_ALL = "all_registered_writable"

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


def _new_volume(vid, commit):
    return {
        "id": vid,
        "generation": 0,
        "created_commit": commit,
        "ports": {},
        "reservation": None,
        "versions": [[commit, {}]],
    }


def apply_ops(state, ops, commit):
    """Apply committed operations to `state`.  Must be deterministic."""
    for op in ops:
        kind = op["op"]
        if kind == "create_volume":
            vid = op["volume"]
            if vid not in state["volumes"]:
                state["volumes"][vid] = _new_volume(vid, commit)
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
            self._base_state = copy.deepcopy(base_state) if base_state is not None else empty_state()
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
    def create_volume(self, vid):
        _check_id(vid, "volume id")
        with self.lock:
            if vid in self.state["volumes"]:
                raise conflict("volume %r already exists" % vid, "volume_exists")
            commit, _ = self._commit_locked("create_volume", [{"op": "create_volume", "volume": vid}])
            vol = self.state["volumes"][vid]
            return self._volume_view(vol, commit)

    def list_volumes(self):
        with self.lock:
            return {"commit": self.commit, "volumes": [self._volume_view(v) for v in self.state["volumes"].values()]}

    def get_volume(self, vid):
        with self.lock:
            return self._volume_view(self._vol(vid))

    def _volume_view(self, vol, commit=None):
        return {
            "id": vol["id"],
            "generation": vol["generation"],
            "created_commit": vol["created_commit"],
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
                if error is None:
                    self._base_state = copy.deepcopy(base_state)
                    self._base_commit = cutoff
                    # Keep events that committed while the base file was being
                    # written; they live in segments the merge did not remove.
                    self._events = [e for e in self._events if e["commit"] > cutoff]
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
                "last_recovery": self.last_recovery,
            }
