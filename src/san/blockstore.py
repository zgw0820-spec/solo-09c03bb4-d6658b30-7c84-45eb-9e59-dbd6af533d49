"""Out-of-line 4 KiB block storage and sparse extent layouts.

Block *bytes* never go through the JSON WAL frames (a 32 MiB stream must not
become a multi-tens-of-MiB JSON value).  Instead every committed block batch
publishes one immutable delta file::

    blocks/staging/spool-<uuid>.bin      uncommitted stream payloads (spooled)
    blocks/v-<sha1(vid)[:16]/d-<commit>.bin
                                         concatenated payloads of one commit

The WAL transaction for a block stream carries only metadata: segment ranges
and ``{f, o, l}`` references into the delta file (``f`` is a path relative to
the data directory).  A volume's ``block_versions`` is a commit-ordered list
of full sparse layouts; each layout is a sorted, disjoint list of extents::

    [start_block, end_block_exclusive, {"f": relpath, "o": offset, "l": bytes} | None]

An extent with ``None`` reference is never produced by the layout builder
(zeroing simply removes/clip extents); absent ranges read as all-zero, which
is exactly the required sparse semantics for unwritten and zeroed blocks.
"""

import hashlib
import os
import shutil
import zlib

from .blockstream import BLOCK_SIZE, CHUNK_SIZE


def replace_range(layout, start, end, ref):
    """Return a new sorted disjoint layout with ``[start, end)`` replaced.

    Existing extents overlapping the range are clipped.  A clipped suffix gets
    a ref whose file offset is shifted by the removed prefix, so the mapping
    ``ref.o + (block_start - extent_start) * BLOCK_SIZE`` stays correct.
    ``ref is None`` means the range becomes a hole (all-zero).  Batch segments
    are validated non-overlapping before this is called.
    """
    out = []
    for entry in layout:
        es, ee, eref = entry[0], entry[1], entry[2]
        if ee <= start or es >= end:
            out.append([es, ee, eref])
            continue
        if es < start:
            # Prefix [es, start) keeps the original ref origin.
            out.append([es, start, eref])
        if ee > end:
            # Suffix [end, ee) starts ``end - es`` blocks into the old payload.
            shift_blocks = end - es
            if eref is None:
                right_ref = None
            else:
                right_ref = {
                    "f": eref["f"],
                    "o": int(eref["o"]) + shift_blocks * BLOCK_SIZE,
                    "l": max(0, int(eref["l"]) - (ee - end) * BLOCK_SIZE),
                }
            out.append([end, ee, right_ref])
    if ref is not None:
        out.append([start, end, ref])
    out.sort(key=lambda e: (e[0], e[1]))
    return out


def apply_segments(layout, segments):
    """Apply committed normalized segments to a layout.

    Segment dicts use ``i`` (instruction), ``s`` (start), ``n`` (blocks)
    and, for data segments, ``f``/``o``/``l``.
    """
    new_layout = [list(e) for e in layout]
    for seg in sorted(segments, key=lambda s: (int(s["s"]), int(s["n"]))):
        start = int(seg["s"])
        end = start + int(seg["n"])
        instr = int(seg.get("i", 1))
        ref = None
        if instr != 2:  # instruction 2 is zero; 1 and 3 carry new data
            ref = {"f": seg["f"], "o": int(seg["o"]), "l": int(seg["l"])}
        new_layout = replace_range(new_layout, start, end, ref)
    return new_layout


def layout_at(block_versions, commit):
    """Return the full layout visible at ``commit`` (latest entry <= commit)."""
    layout = []
    for c, lay in reversed(block_versions or []):
        if c <= commit:
            return lay
    return layout


def iter_range_chunks(layout, start, count, chunk_bytes=CHUNK_SIZE, resolve=None):
    """Yield ``chunk_bytes``-sized bytes (last chunk shorter) for a block range.

    Resolves stored extents via ``resolve(ref) -> binary file`` and synthesizes
    zero fills for holes.  Memory use is bounded by ``chunk_bytes`` regardless
    of the requested range.
    """
    end = start + count
    pos = start

    def zero_bytes(nbytes):
        while nbytes > 0:
            take = min(nbytes, chunk_bytes)
            yield b"\x00" * take
            nbytes -= take

    for es, ee, ref in sorted(layout, key=lambda e: e[0]):
        if ee <= pos:
            continue
        if es >= end:
            break
        seg_start = max(es, pos)
        seg_end = min(ee, end)
        if seg_start > pos:
            for chunk in zero_bytes((seg_start - pos) * BLOCK_SIZE):
                yield chunk
        if ref is None:
            for chunk in zero_bytes((seg_end - seg_start) * BLOCK_SIZE):
                yield chunk
        else:
            if resolve is None:
                raise ValueError("a resolve callable is required for data extents")
            file_offset = int(ref["o"]) + (seg_start - es) * BLOCK_SIZE
            length = (seg_end - seg_start) * BLOCK_SIZE
            fh = resolve(ref)
            try:
                fh.seek(file_offset)
                remaining = length
                while remaining > 0:
                    chunk = fh.read(min(chunk_bytes, remaining))
                    if not chunk:
                        raise IOError("block extent %r is short at offset %d" % (ref, file_offset))
                    yield chunk
                    remaining -= len(chunk)
            finally:
                close = getattr(fh, "close", None)
                if close:
                    close()
        pos = seg_end
        if pos >= end:
            return
    if pos < end:
        for chunk in zero_bytes((end - pos) * BLOCK_SIZE):
            yield chunk


class BlockStore:
    """Filesystem layout for staging spools and immutable delta files."""

    def __init__(self, data_dir):
        self.data_dir = os.path.abspath(data_dir)
        self.blocks_dir = os.path.join(self.data_dir, "blocks")
        self.staging_dir = os.path.join(self.blocks_dir, "staging")
        os.makedirs(self.staging_dir, exist_ok=True)

    # ------------------------------------------------------------- paths
    def volume_rel_dir(self, vid):
        digest = hashlib.sha1(str(vid).encode("utf-8")).hexdigest()[:16]
        return "blocks/v-" + digest

    def volume_abs_dir(self, vid):
        return os.path.join(self.data_dir, self.volume_rel_dir(vid))

    def delta_relpath(self, vid, commit):
        return "%s/d-%010d.bin" % (self.volume_rel_dir(vid), int(commit))

    def abs_path(self, rel):
        return os.path.join(self.data_dir, rel)

    def new_spool_path(self):
        import uuid
        return os.path.join(self.staging_dir, "spool-%s.bin" % uuid.uuid4().hex)

    def open_extent(self, ref):
        return open(self.abs_path(ref["f"]), "rb")

    # ----------------------------------------------------------- staging
    def clear_staging(self):
        """Remove every spool left by an interrupted/uncommitted request."""
        removed = []
        if not os.path.isdir(self.staging_dir):
            return removed
        for name in sorted(os.listdir(self.staging_dir)):
            path = os.path.join(self.staging_dir, name)
            try:
                if os.path.isfile(path) or os.path.islink(path):
                    size = os.path.getsize(path)
                    os.remove(path)
                    removed.append({"file": name, "bytes": size})
            except OSError:
                pass
        return removed

    def publish_spool(self, spool_path, vid, commit):
        """Atomically move a validated spool into its committed delta name."""
        dest_rel = self.delta_relpath(vid, commit)
        dest_abs = self.abs_path(dest_rel)
        os.makedirs(os.path.dirname(dest_abs), exist_ok=True)
        os.rename(spool_path, dest_abs)  # same filesystem; replaces stale orphan
        self._fsync_dir(os.path.dirname(dest_abs))
        self._fsync_dir(self.blocks_dir)
        return dest_rel

    # -------------------------------------------------------------- reads
    def iter_range_chunks(self, layout, start, count, chunk_bytes=CHUNK_SIZE):
        return iter_range_chunks(
            layout, start, count, chunk_bytes, resolve=self.open_extent
        )

    def scan_region(self, rel_or_abs, offset, length, chunk_size=CHUNK_SIZE):
        """Return ``(crc32, all_zero)`` for a file region in chunked passes."""
        path = rel_or_abs if os.path.isabs(rel_or_abs) else self.abs_path(rel_or_abs)
        crc = 0
        all_zero = True
        remaining = int(length)
        with open(path, "rb") as fh:
            fh.seek(int(offset))
            while remaining > 0:
                chunk = fh.read(min(chunk_size, remaining))
                if not chunk:
                    raise IOError("short scan of %s at %d" % (path, offset))
                crc = zlib.crc32(chunk, crc) & 0xFFFFFFFF
                if all_zero and chunk.count(b"\x00") != len(chunk):
                    all_zero = False
                remaining -= len(chunk)
        return crc, all_zero

    # ----------------------------------------------------------------- GC
    def referenced_files(self, layouts):
        keep = set()
        for layout in layouts:
            for entry in layout:
                ref = entry[2] if len(entry) > 2 else None
                if ref and ref.get("f"):
                    keep.add(ref["f"])
        return keep

    def gc(self, keep_relpaths):
        """Delete delta files under ``blocks/`` (never ``staging/``) not kept.

        Returns ``(removed_files, reclaimed_bytes, removed_names)``.
        """
        keep = set(keep_relpaths)
        removed = 0
        reclaimed = 0
        names = []
        for dirpath, dirnames, filenames in os.walk(self.blocks_dir):
            abs_dir = os.path.abspath(dirpath)
            if abs_dir == os.path.abspath(self.staging_dir) or \
                    abs_dir.startswith(os.path.abspath(self.staging_dir) + os.sep):
                dirnames[:] = []
                continue
            for name in filenames:
                ap = os.path.join(dirpath, name)
                rel = os.path.relpath(ap, self.data_dir).replace(os.sep, "/")
                if rel in keep:
                    continue
                try:
                    size = os.path.getsize(ap)
                    os.remove(ap)
                    removed += 1
                    reclaimed += size
                    names.append(rel)
                except OSError:
                    pass
        # Prune now-empty volume directories (but keep blocks/ and staging/).
        for dirpath, dirnames, filenames in os.walk(self.blocks_dir, topdown=False):
            if os.path.abspath(dirpath) == os.path.abspath(self.blocks_dir):
                continue
            if os.path.abspath(dirpath).startswith(os.path.abspath(self.staging_dir)):
                continue
            try:
                if not os.listdir(dirpath):
                    os.rmdir(dirpath)
            except OSError:
                pass
        return removed, reclaimed, sorted(names)

    def disk_bytes(self):
        total = 0
        files = 0
        if not os.path.isdir(self.blocks_dir):
            return 0, 0
        for dirpath, _dirnames, filenames in os.walk(self.blocks_dir):
            for name in filenames:
                try:
                    total += os.path.getsize(os.path.join(dirpath, name))
                    files += 1
                except OSError:
                    pass
        return total, files

    @staticmethod
    def _fsync_dir(path):
        try:
            fd = os.open(path, os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        except OSError:
            pass
