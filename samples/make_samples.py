"""Generate durable-sample directories used by the recovery tests.

Run:  python3 samples/make_samples.py [OUT_DIR]

Each sample is a self-contained data directory:

* cross_volume_interleaved/  two volumes, interleaved transaction frames and
                             out-of-order commit frames.  Replay must sort by
                             commit number, not by physical position.
* torn_tail/                 a final transaction whose last WAL frame is cut in
                             half; recovery truncates it and reports the offset
                             plus the invalidated transaction id.
* merge_residue/             an interrupted merge: base checkpoint plus stale
                             segments and .tmp/.resid leftovers.  Recovery
                             cleans residue, de-duplicates and stays idempotent.
"""

import os
import shutil
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "src"))

from san.wal import encode_frame  # noqa: E402


def _write(path, frames):
    with open(path, "wb") as fh:
        for fid, payload in frames:
            seq = payload.setdefault("_seq", 0)
            fh.write(encode_frame(fid, seq, {k: v for k, v in payload.items() if k != "_seq"}))


def txn(tid, ops, commit, start_seq=0):
    return [
        (tid, {"t": "begin", "_seq": start_seq}),
        *[(tid, {"t": "op", "op": op, "_seq": start_seq + 1 + i}) for i, op in enumerate(ops)],
        (tid, {"t": "commit", "commit": commit, "_seq": start_seq + 1 + len(ops)}),
    ]


def build_cross_volume(out):
    if os.path.isdir(out):
        shutil.rmtree(out)
    os.makedirs(out)
    # T0 commit 1: create v1/v2.
    t0 = txn(1, [
        {"op": "create_volume", "volume": "v1"},
        {"op": "create_volume", "volume": "v2"},
        {"op": "register", "volume": "v1", "port": "pA", "key": "kA"},
    ], 1)
    # T1 commit 3 (shares v1 with T2).
    t1 = txn(2, [
        {"op": "write", "volume": "v1", "port": "pA", "key": "kA", "data": {"x": "one"}},
        {"op": "register", "volume": "v2", "port": "pB", "key": "kB"},
    ], 3)
    # T2 commit 2 (shares v1 with T1).
    t2 = txn(3, [
        {"op": "write", "volume": "v1", "port": "pA", "key": "kA", "data": {"x": "two"}},
        {"op": "write", "volume": "v2", "port": "pB", "key": "kB", "data": {"y": 2}},
    ], 2)

    # Interleave begin/ops across two segments; commit T1 physically before T2.
    seg1 = [
        t0[0], t0[1], t0[2], t0[3], t0[4],
        t1[0], t2[0],
        t1[1], t2[1],
        t1[2], t2[2],
        t1[3], t2[3],  # T1 commit(3) physically precedes T2 commit(2)
    ]
    _write(os.path.join(out, "wal-00000001.log"), seg1)
    with open(os.path.join(out, "EXPECTED.json"), "w") as fh:
        fh.write('{"v1.x": "one", "v2.y": 2, "commit": 3, '
                 '"commit_order": [1, 2, 3]}\n')


def build_torn_tail(out):
    if os.path.isdir(out):
        shutil.rmtree(out)
    os.makedirs(out)
    good = txn(1, [
        {"op": "create_volume", "volume": "v1"},
        {"op": "register", "volume": "v1", "port": "pA", "key": "kA"},
        {"op": "write", "volume": "v1", "port": "pA", "key": "kA", "data": {"kept": True}},
    ], 1)
    t2 = txn(2, [
        {"op": "write", "volume": "v1", "port": "pA", "key": "kA", "data": {"lost": True}},
    ], 2)
    path = os.path.join(out, "wal-00000001.log")
    with open(path, "wb") as fh:
        for fid, payload in good:
            seq = payload.pop("_seq", 0)
            fh.write(encode_frame(fid, seq, payload))
        # Transaction 2: begin + one op frame, then half of the commit frame.
        for fid, payload in t2[:-1]:
            seq = payload.pop("_seq", 0)
            fh.write(encode_frame(fid, seq, payload))
        seq = t2[-1][1].pop("_seq", 0)
        full = encode_frame(t2[-1][0], seq, t2[-1][1])
        fh.write(full[: len(full) // 2])
    with open(os.path.join(out, "EXPECTED.json"), "w") as fh:
        fh.write('{"invalidated_txns": [2], "commit": 1, "data": {"kept": true}}\n')


def build_merge_residue(out):
    if os.path.isdir(out):
        shutil.rmtree(out)
    os.makedirs(out)

    # Equivalent of a merge at cutoff 2 that wrote its base file, then crashed
    # before deleting segments and while a temp file was still open.
    base_state = {
        "commit": 2,
        "volumes": {
            "v1": {
                "id": "v1",
                "generation": 1,
                "created_commit": 1,
                "ports": {"pA": {"key": "kA"}},
                "reservation": None,
                "versions": [[2, {"x": 1}]],
            }
        },
    }
    retained = txn(4, [
        {"op": "write", "volume": "v1", "port": "pA", "key": "kA", "data": {"x": 2}},
    ], 3, start_seq=100)
    frames = [(0, {"t": "base", "commit": 2, "state": base_state, "_seq": 0})] + retained
    _write(os.path.join(out, "wal-base.log"), frames)

    old = (
        txn(1, [{"op": "create_volume", "volume": "v1"}], 1)
        + txn(2, [{"op": "register", "volume": "v1", "port": "pA", "key": "kA"}], 2)
        + txn(3, [{"op": "write", "volume": "v1", "port": "pA", "key": "kA", "data": {"x": 1}}], 2)
    )
    # Deliberately resurrect transaction 4's frames in a stale segment too; the
    # recovery must apply it exactly once.
    stale = old + retained
    _write(os.path.join(out, "wal-00000001.log"), stale)

    with open(os.path.join(out, "wal-base.log.tmp"), "wb") as fh:
        fh.write(b"partial base checkpoint")
    with open(os.path.join(out, "wal-00000009.log.tmp"), "wb") as fh:
        fh.write(b"\x00garbage")
    with open(os.path.join(out, "merge.resid"), "wb") as fh:
        fh.write(b"stale merge marker")
    with open(os.path.join(out, "EXPECTED.json"), "w") as fh:
        fh.write('{"cleaned_residue": ["merge.resid", "wal-00000009.log.tmp", '
                 '"wal-base.log.tmp"], "commit": 3, "data": {"x": 2}, "replayed_txns": 1}\n')


def main():
    out = sys.argv[1] if len(sys.argv) > 1 else HERE
    build_cross_volume(os.path.join(out, "cross_volume_interleaved"))
    build_torn_tail(os.path.join(out, "torn_tail"))
    build_merge_residue(os.path.join(out, "merge_residue"))
    print("samples written under", out)


if __name__ == "__main__":
    main()
