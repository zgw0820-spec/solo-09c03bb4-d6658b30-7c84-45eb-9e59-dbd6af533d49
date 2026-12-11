#!/usr/bin/env bash
# Recover a checked-in crash sample with the engine without starting the server.
#   docker/run-with-samples.sh torn_tail
set -euo pipefail
sample="${1:?usage: $0 <cross_volume_interleaved|torn_tail|merge_residue>}"
root="$(cd "$(dirname "$0")/.." && pwd)"
tmp="$(mktemp -d)"
cp -r "$root/samples/$sample/." "$tmp/"
PYTHONPATH="$root/src" python3 - "$tmp" <<'PY'
import json, sys
from san.engine import Engine
engine = Engine(sys.argv[1], fsync=False, checkpoint_on_recover=False)
report = engine.start()
print(json.dumps({"report": {k: report[k] for k in (
    "cleaned_residue", "truncated", "truncated_offset", "invalidated_txns",
    "replayed_txns", "commit_order", "base_commit", "commit")},
    "volumes": {v: engine.get_volume(v)["data"] for v in engine.state["volumes"]}},
    indent=2, sort_keys=True))
PY
rm -rf "$tmp"
