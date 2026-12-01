#!/usr/bin/env python3
"""
minidb.py — Zero-Dependency Crash-Safe Embedded SQL Database Engine
====================================================================
Single-file relational engine in pure Python 3 standard library:
  * 4 KB (4096-byte) paged binary storage with slotted B+ Tree + overflow pages
  * Physical page-image Write-Ahead Log (WAL) with CRC32 & fsync crash recovery
  * Snapshot-isolation Multi-Version Concurrency Control (MVCC) transactions
  * Hand-written SQL lexer, recursive-descent AST parser, and query executor

Usage:
  python minidb.py [db_path]          # Interactive SQL REPL
  python minidb.py --exec "SQL; ..."  # Execute SQL on db_path
  python minidb.py --self-test        # Run B+Tree, MVCC, and WAL recovery tests
  python minidb.py --bench            # Run throughput benchmark
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import os
import struct
import tempfile
import time
import zlib
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

# ═══════════════════════════════════════════════════════════════════════════════
# 1. BINARY PAGE & WAL FORMAT CONSTANTS
# ═══════════════════════════════════════════════════════════════════════════════

PAGE_SIZE = 4096
DB_MAGIC = b"MINIDB01"
WAL_MAGIC = b"MWAL0001"
WAL_FRAME_MAGIC = b"MFRM"

PAGE_HEADER, PAGE_CATALOG, PAGE_BTREE_INTERNAL, PAGE_BTREE_LEAF, PAGE_OVERFLOW = 0, 1, 2, 3, 4

# Page 0 Header: magic(8s) page_size(I) num_pages(I) catalog_page(I) catalog_len(I)
#                next_txn_id(Q) next_row_id(Q) checkpoint_lsn(Q) wal_seq(Q) crc32(I)
HEADER_STRUCT = struct.Struct("<8sIIIIQQQQI")
LEAF_HDR_STRUCT = struct.Struct("<BBHIIHHQ")   # ptype,flags,num_cells,next,prev,free_s,free_e,lsn
LEAF_SLOT_STRUCT = struct.Struct("<qHH")       # key(i64), offset(u16), length(u16)
INT_HDR_STRUCT = struct.Struct("<BBHIQ")       # ptype,flags,num_keys,right_child,lsn
INT_ENTRY_STRUCT = struct.Struct("<qI")        # key(i64), left_child(u32)
OVF_HDR_STRUCT = struct.Struct("<BBHII")       # ptype,res,data_len,next_page,lsn
WAL_FILE_HDR_STRUCT = struct.Struct("<8sQ")    # magic(8s), wal_seq(Q)
WAL_FRAME_HDR_STRUCT = struct.Struct("<4sQQQIB3sI")
WAL_FRAME_SIZE = WAL_FRAME_HDR_STRUCT.size + PAGE_SIZE
VER_HDR_STRUCT = struct.Struct("<QQBI")        # xmin, xmax, deleted, row_len
MAX_INLINE_CELL = 1400


class MiniDBError(Exception):
    pass


class SQLSyntaxError(MiniDBError):
    pass


class SerializationError(MiniDBError):
    pass


class CorruptionError(MiniDBError):
    pass


# ═══════════════════════════════════════════════════════════════════════════════
# 2. VALUE CODEC & MVCC VERSION SERIALIZATION
# ═══════════════════════════════════════════════════════════════════════════════

def encode_value(val: Any) -> bytes:
    if val is None:
        return b"\x00"
    if isinstance(val, bool):
        return b"\x04" + (b"\x01" if val else b"\x00")
    if isinstance(val, int):
        return b"\x01" + struct.pack("<q", val)
    if isinstance(val, float):
        return b"\x02" + struct.pack("<d", val)
    if isinstance(val, str):
        raw = val.encode("utf-8")
        return b"\x03" + struct.pack("<I", len(raw)) + raw
    raise MiniDBError(f"Unsupported value type: {type(val).__name__}")


def decode_value(buf: bytes, pos: int) -> Tuple[Any, int]:
    tag = buf[pos]
    pos += 1
    if tag == 0:
        return None, pos
    if tag == 1:
        return struct.unpack_from("<q", buf, pos)[0], pos + 8
    if tag == 2:
        return struct.unpack_from("<d", buf, pos)[0], pos + 8
    if tag == 3:
        ln = struct.unpack_from("<I", buf, pos)[0]
        return buf[pos + 4 : pos + 4 + ln].decode("utf-8"), pos + 4 + ln
    if tag == 4:
        return bool(buf[pos]), pos + 1
    raise CorruptionError(f"Unknown value tag {tag}")


def encode_row(values: List[Any]) -> bytes:
    return struct.pack("<H", len(values)) + b"".join(encode_value(v) for v in values)


def decode_row(buf: bytes) -> List[Any]:
    count = struct.unpack_from("<H", buf, 0)[0]
    pos, out = 2, []
    for _ in range(count):
        v, pos = decode_value(buf, pos)
        out.append(v)
    return out


def encode_versions(versions: List[Tuple[int, int, bool, bytes]]) -> bytes:
    parts = [struct.pack("<H", len(versions))]
    for xmin, xmax, deleted, rbytes in versions:
        parts.append(VER_HDR_STRUCT.pack(xmin, xmax, 1 if deleted else 0, len(rbytes)) + rbytes)
    return b"".join(parts)


def decode_versions(buf: bytes) -> List[Tuple[int, int, bool, bytes]]:
    n, pos = struct.unpack_from("<H", buf, 0)[0], 2
    out: List[Tuple[int, int, bool, bytes]] = []
    for _ in range(n):
        xmin, xmax, del_b, rlen = VER_HDR_STRUCT.unpack_from(buf, pos)
        pos += VER_HDR_STRUCT.size
        out.append((xmin, xmax, bool(del_b), buf[pos : pos + rlen]))
        pos += rlen
    return out


# ═══════════════════════════════════════════════════════════════════════════════
# 3. 4 KB PAGED STORAGE + WAL + CRASH RECOVERY ENGINE
# ═══════════════════════════════════════════════════════════════════════════════

def _fsync_dir(path: str) -> None:
    if os.name == "nt":
        return
    try:
        fd = os.open(os.path.dirname(os.path.abspath(path)) or ".", os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError:
        pass


class Pager:
    """4 KB paged storage manager with CRC32-protected physical page-image WAL."""

    def __init__(self, db_path: str):
        self.db_path = os.path.abspath(db_path)
        self.wal_path = self.db_path + ".wal"
        self.num_pages, self.catalog_page, self.catalog_len = 1, 0, 0
        self.next_txn_id, self.next_row_id, self.checkpoint_lsn, self.wal_seq, self.current_lsn = 1, 1, 0, 1, 0
        self.wal_pages: Dict[int, bytes] = {}
        self._db_cache: Dict[int, bytes] = {}
        self.committed_wal_txns = 0
        self._init_or_recover()

    def _pack_header(self) -> bytearray:
        buf = bytearray(PAGE_SIZE)
        body = struct.pack(
            "<8sIIIIQQQQ", DB_MAGIC, PAGE_SIZE, self.num_pages, self.catalog_page,
            self.catalog_len, self.next_txn_id, self.next_row_id, self.checkpoint_lsn, self.wal_seq,
        )
        crc = zlib.crc32(body) & 0xFFFFFFFF
        buf[: HEADER_STRUCT.size] = body + struct.pack("<I", crc)
        return buf

    def _unpack_header(self, page0: bytes) -> Tuple[int, int, int, int, int, int, int, int]:
        if len(page0) != PAGE_SIZE:
            raise CorruptionError("Header page truncated")
        magic, psize, npg, cpg, clen, ntxn, nrow, ck_lsn, wseq, crc = HEADER_STRUCT.unpack_from(page0, 0)
        if magic != DB_MAGIC or psize != PAGE_SIZE:
            raise CorruptionError("Invalid database magic or page size")
        if (zlib.crc32(page0[: HEADER_STRUCT.size - 4]) & 0xFFFFFFFF) != crc:
            raise CorruptionError("Header CRC32 mismatch")
        return npg, cpg, clen, ntxn, nrow, ck_lsn, wseq, crc

    def _init_or_recover(self) -> None:
        oflag = os.O_RDWR | os.O_CREAT | getattr(os, "O_BINARY", 0)
        if not os.path.exists(self.db_path) or os.path.getsize(self.db_path) == 0:
            fd = os.open(self.db_path, oflag, 0o644)
            try:
                os.write(fd, self._pack_header())
                os.fsync(fd)
            finally:
                os.close(fd)
            _fsync_dir(self.db_path)
            self._reset_wal_file(self.wal_seq)
        else:
            with open(self.db_path, "rb") as f:
                page0 = f.read(PAGE_SIZE)
            self.num_pages, self.catalog_page, self.catalog_len, self.next_txn_id, self.next_row_id, self.checkpoint_lsn, self.wal_seq, _ = self._unpack_header(page0)
            self.current_lsn = self.checkpoint_lsn
            self._recover_wal()

    def _reset_wal_file(self, wal_seq: int) -> None:
        fd = os.open(self.wal_path, os.O_RDWR | os.O_CREAT | os.O_TRUNC | getattr(os, "O_BINARY", 0), 0o644)
        try:
            os.write(fd, WAL_FILE_HDR_STRUCT.pack(WAL_MAGIC, wal_seq))
            os.fsync(fd)
        finally:
            os.close(fd)
        _fsync_dir(self.wal_path)

    def _recover_wal(self) -> None:
        """Replay valid committed WAL frames matching wal_seq; truncate torn tails."""
        if not os.path.exists(self.wal_path) or os.path.getsize(self.wal_path) < WAL_FILE_HDR_STRUCT.size:
            self._reset_wal_file(self.wal_seq)
            return
        size = os.path.getsize(self.wal_path)
        with open(self.wal_path, "rb") as f:
            magic, file_wseq = WAL_FILE_HDR_STRUCT.unpack(f.read(WAL_FILE_HDR_STRUCT.size))
            if magic != WAL_MAGIC or file_wseq != self.wal_seq:
                self._reset_wal_file(self.wal_seq)
                return
            raw = f.read()

        valid_end, pos, pending_tid = WAL_FILE_HDR_STRUCT.size, 0, None
        pending_pages: List[Tuple[int, int, bytes]] = []
        committed_pages: Dict[int, bytes] = {}
        max_lsn, committed_txns = self.checkpoint_lsn, 0

        while pos + WAL_FRAME_SIZE <= len(raw):
            hdr = raw[pos : pos + WAL_FRAME_HDR_STRUCT.size]
            fmagic, wseq, tid, lsn, pid, commit_flag, _, crc = WAL_FRAME_HDR_STRUCT.unpack(hdr)
            pdata = raw[pos + WAL_FRAME_HDR_STRUCT.size : pos + WAL_FRAME_SIZE]
            if fmagic != WAL_FRAME_MAGIC or wseq != self.wal_seq:
                break
            if (zlib.crc32(hdr[:-4] + pdata) & 0xFFFFFFFF) != crc:
                break
            if pending_tid is None:
                pending_tid = tid
            elif pending_tid != tid:
                break
            pending_pages.append((lsn, pid, pdata))
            pos += WAL_FRAME_SIZE
            if commit_flag == 1:
                for p_lsn, ppid, pd in pending_pages:
                    committed_pages[ppid] = pd
                    max_lsn = max(max_lsn, p_lsn)
                committed_txns += 1
                pending_tid = None
                pending_pages.clear()
                valid_end = WAL_FILE_HDR_STRUCT.size + pos

        if valid_end != size:
            fd = os.open(self.wal_path, os.O_RDWR | getattr(os, "O_BINARY", 0))
            try:
                os.ftruncate(fd, valid_end)
                os.fsync(fd)
            finally:
                os.close(fd)

        self.wal_pages, self.committed_wal_txns, self.current_lsn = committed_pages, committed_txns, max_lsn
        if 0 in self.wal_pages:
            self.num_pages, self.catalog_page, self.catalog_len, self.next_txn_id, self.next_row_id, _, _, _ = self._unpack_header(self.wal_pages[0])

    def read_page(self, page_id: int, overlay: Optional[Dict[int, bytearray]] = None) -> bytearray:
        if overlay is not None and page_id in overlay:
            return bytearray(overlay[page_id])
        if page_id in self.wal_pages:
            return bytearray(self.wal_pages[page_id])
        cached = self._db_cache.get(page_id)
        if cached is not None:
            return bytearray(cached)
        with open(self.db_path, "rb") as f:
            f.seek(page_id * PAGE_SIZE)
            data = f.read(PAGE_SIZE)
        if len(data) < PAGE_SIZE:
            raise CorruptionError(f"Short read on page {page_id}")
        self._db_cache[page_id] = data
        return bytearray(data)

    def commit_pages(self, txn_id: int, dirty_pages: Dict[int, bytearray]) -> int:
        if not dirty_pages:
            return self.current_lsn
        ordered = sorted(dirty_pages.items())
        frames, lsn = [], self.current_lsn
        for idx, (pid, pbytes) in enumerate(ordered):
            if len(pbytes) != PAGE_SIZE:
                raise CorruptionError(f"Invalid page size for {pid}")
            lsn += 1
            hdr_wo = struct.pack("<4sQQQIB3s", WAL_FRAME_MAGIC, self.wal_seq, txn_id, lsn, pid, 1 if idx == len(ordered) - 1 else 0, b"\x00\x00\x00")
            db = bytes(pbytes)
            frames.append(hdr_wo + struct.pack("<I", zlib.crc32(hdr_wo + db) & 0xFFFFFFFF) + db)

        fd = os.open(self.wal_path, os.O_RDWR | os.O_CREAT | getattr(os, "O_BINARY", 0), 0o644)
        try:
            os.lseek(fd, 0, os.SEEK_END)
            os.write(fd, b"".join(frames))
            os.fsync(fd)
        finally:
            os.close(fd)

        for pid, pbytes in ordered:
            self.wal_pages[pid] = bytes(pbytes)
        self.current_lsn = lsn
        self.committed_wal_txns += 1
        return lsn

    def checkpoint(self) -> int:
        if not self.wal_pages:
            return 0
        written = len(self.wal_pages)
        fd = os.open(self.db_path, os.O_RDWR | os.O_CREAT | getattr(os, "O_BINARY", 0), 0o644)
        try:
            for pid, pbytes in sorted(self.wal_pages.items()):
                os.lseek(fd, pid * PAGE_SIZE, os.SEEK_SET)
                os.write(fd, pbytes)
            os.fsync(fd)
            self.checkpoint_lsn = self.current_lsn
            self.wal_seq += 1
            os.lseek(fd, 0, os.SEEK_SET)
            os.write(fd, self._pack_header())
            os.fsync(fd)
        finally:
            os.close(fd)
        self._reset_wal_file(self.wal_seq)
        self.wal_pages.clear()
        self._db_cache.clear()
        self.committed_wal_txns = 0
        return written


# ═══════════════════════════════════════════════════════════════════════════════
# 4. 4 KB SLOTTED B+ TREE STORAGE ENGINE
# ═══════════════════════════════════════════════════════════════════════════════

class BPlusTree:
    """On-disk 4 KB paged B+ Tree with slotted leaf cells, splits, and overflow."""

    def __init__(self, pager: Pager, overlay: Dict[int, bytearray], alloc_page_fn: Callable[[], int]):
        self.pager = pager
        self.overlay = overlay
        self.alloc_page = alloc_page_fn

    def _read(self, pid: int) -> bytearray:
        return self.pager.read_page(pid, self.overlay)

    def _write(self, pid: int, buf: bytearray) -> None:
        self.overlay[pid] = buf

    def create_empty_tree(self) -> int:
        pid = self.alloc_page()
        buf = bytearray(PAGE_SIZE)
        LEAF_HDR_STRUCT.pack_into(buf, 0, PAGE_BTREE_LEAF, 0, 0, 0, 0, LEAF_HDR_STRUCT.size, PAGE_SIZE, 0)
        self._write(pid, buf)
        return pid

    def _write_blob(self, raw: bytes) -> bytes:
        if len(raw) <= MAX_INLINE_CELL:
            return b"\x00" + raw
        step = PAGE_SIZE - OVF_HDR_STRUCT.size
        next_pid = 0
        for chunk in reversed([raw[i : i + step] for i in range(0, len(raw), step)]):
            pid = self.alloc_page()
            buf = bytearray(PAGE_SIZE)
            OVF_HDR_STRUCT.pack_into(buf, 0, PAGE_OVERFLOW, 0, len(chunk), next_pid, 0)
            buf[OVF_HDR_STRUCT.size : OVF_HDR_STRUCT.size + len(chunk)] = chunk
            self._write(pid, buf)
            next_pid = pid
        return b"\x01" + struct.pack("<II", next_pid, len(raw))

    def _read_blob(self, cell: bytes) -> bytes:
        if cell[0] == 0:
            return cell[1:]
        if cell[0] != 1:
            raise CorruptionError(f"Bad blob tag {cell[0]}")
        pid, total_len = struct.unpack_from("<II", cell, 1)
        parts, visited = [], set()
        while pid != 0:
            if pid in visited:
                raise CorruptionError("Overflow cycle")
            visited.add(pid)
            buf = self._read(pid)
            ptype, _, dlen, next_pid, _ = OVF_HDR_STRUCT.unpack_from(buf, 0)
            if ptype != PAGE_OVERFLOW:
                raise CorruptionError(f"Expected overflow page, got {ptype}")
            parts.append(bytes(buf[OVF_HDR_STRUCT.size : OVF_HDR_STRUCT.size + dlen]))
            pid = next_pid
        out = b"".join(parts)
        if len(out) != total_len:
            raise CorruptionError("Overflow length mismatch")
        return out

    def _leaf_entries(self, buf: bytearray) -> List[Tuple[int, bytes]]:
        ptype, _, n, _, _, _, _, _ = LEAF_HDR_STRUCT.unpack_from(buf, 0)
        if ptype != PAGE_BTREE_LEAF:
            raise CorruptionError(f"Expected leaf page, got {ptype}")
        base = LEAF_HDR_STRUCT.size
        return [
            (k, bytes(buf[off : off + ln]))
            for k, off, ln in (LEAF_SLOT_STRUCT.unpack_from(buf, base + i * LEAF_SLOT_STRUCT.size) for i in range(n))
        ]

    def _pack_leaf(self, entries: List[Tuple[int, bytes]], next_leaf: int, prev_leaf: int) -> bytearray:
        buf, free_end, slot_pos = bytearray(PAGE_SIZE), PAGE_SIZE, LEAF_HDR_STRUCT.size
        for k, raw in entries:
            free_end -= len(raw)
            buf[free_end : free_end + len(raw)] = raw
            LEAF_SLOT_STRUCT.pack_into(buf, slot_pos, k, free_end, len(raw))
            slot_pos += LEAF_SLOT_STRUCT.size
        if slot_pos > free_end:
            raise MiniDBError("Leaf page overflow")
        LEAF_HDR_STRUCT.pack_into(buf, 0, PAGE_BTREE_LEAF, 0, len(entries), next_leaf, prev_leaf, slot_pos, free_end, 0)
        return buf

    def _leaf_fits(self, entries: List[Tuple[int, bytes]]) -> bool:
        return LEAF_HDR_STRUCT.size + len(entries) * LEAF_SLOT_STRUCT.size + sum(len(c) for _, c in entries) <= PAGE_SIZE

    def _internal_entries(self, buf: bytearray) -> Tuple[List[int], List[int]]:
        ptype, _, n, right_child, _ = INT_HDR_STRUCT.unpack_from(buf, 0)
        if ptype != PAGE_BTREE_INTERNAL:
            raise CorruptionError(f"Expected internal page, got {ptype}")
        keys, children, base = [], [], INT_HDR_STRUCT.size
        for i in range(n):
            k, c = INT_ENTRY_STRUCT.unpack_from(buf, base + i * INT_ENTRY_STRUCT.size)
            keys.append(k)
            children.append(c)
        children.append(right_child)
        return keys, children

    def _pack_internal(self, keys: List[int], children: List[int]) -> bytearray:
        buf = bytearray(PAGE_SIZE)
        INT_HDR_STRUCT.pack_into(buf, 0, PAGE_BTREE_INTERNAL, 0, len(keys), children[-1], 0)
        base = INT_HDR_STRUCT.size
        for i, k in enumerate(keys):
            INT_ENTRY_STRUCT.pack_into(buf, base + i * INT_ENTRY_STRUCT.size, k, children[i])
        return buf

    def _find_leaf(self, root_pid: int, key: int) -> Tuple[int, List[int]]:
        pid, path = root_pid, []
        while True:
            buf = self._read(pid)
            if buf[0] == PAGE_BTREE_LEAF:
                return pid, path
            if buf[0] != PAGE_BTREE_INTERNAL:
                raise CorruptionError(f"Bad B+Tree page type {buf[0]}")
            path.append(pid)
            keys, children = self._internal_entries(buf)
            lo, hi = 0, len(keys)
            while lo < hi:
                mid = (lo + hi) // 2
                if key < keys[mid]:
                    hi = mid
                else:
                    lo = mid + 1
            pid = children[lo]

    def get(self, root_pid: int, key: int) -> Optional[bytes]:
        leaf_pid, _ = self._find_leaf(root_pid, key)
        entries = self._leaf_entries(self._read(leaf_pid))
        lo, hi = 0, len(entries) - 1
        while lo <= hi:
            mid = (lo + hi) // 2
            if entries[mid][0] == key:
                return self._read_blob(entries[mid][1])
            if entries[mid][0] < key:
                lo = mid + 1
            else:
                hi = mid - 1
        return None

    def scan_all(self, root_pid: int, min_key: Optional[int] = None, max_key: Optional[int] = None) -> List[Tuple[int, bytes]]:
        if min_key is not None:
            pid, _ = self._find_leaf(root_pid, min_key)
        else:
            pid = root_pid
            while self._read(pid)[0] != PAGE_BTREE_LEAF:
                pid = self._internal_entries(self._read(pid))[1][0]
        res, visited = [], set()
        while pid != 0:
            if pid in visited:
                raise CorruptionError("Leaf cycle")
            visited.add(pid)
            buf = self._read(pid)
            next_leaf = LEAF_HDR_STRUCT.unpack_from(buf, 0)[3]
            for k, raw in self._leaf_entries(buf):
                if min_key is not None and k < min_key:
                    continue
                if max_key is not None and k > max_key:
                    return res
                res.append((k, self._read_blob(raw)))
            pid = next_leaf
        return res

    def put(self, root_pid: int, key: int, value: bytes) -> int:
        cell = self._write_blob(value)
        leaf_pid, path = self._find_leaf(root_pid, key)
        buf = self._read(leaf_pid)
        _, _, _, next_leaf, prev_leaf, _, _, _ = LEAF_HDR_STRUCT.unpack_from(buf, 0)
        entries = self._leaf_entries(buf)
        lo, hi = 0, len(entries)
        while lo < hi:
            mid = (lo + hi) // 2
            if entries[mid][0] < key:
                lo = mid + 1
            else:
                hi = mid
        if lo < len(entries) and entries[lo][0] == key:
            entries[lo] = (key, cell)
        else:
            entries.insert(lo, (key, cell))
        if self._leaf_fits(entries):
            self._write(leaf_pid, self._pack_leaf(entries, next_leaf, prev_leaf))
            return root_pid

        mid = max(1, len(entries) // 2)
        left_e, right_e = entries[:mid], entries[mid:]
        right_pid = self.alloc_page()
        self._write(leaf_pid, self._pack_leaf(left_e, right_pid, prev_leaf))
        self._write(right_pid, self._pack_leaf(right_e, next_leaf, leaf_pid))
        if next_leaf != 0:
            nb = self._read(next_leaf)
            _, nf, nc, nnl, _, nfs, nfe, nlsn = LEAF_HDR_STRUCT.unpack_from(nb, 0)
            LEAF_HDR_STRUCT.pack_into(nb, 0, PAGE_BTREE_LEAF, nf, nc, nnl, right_pid, nfs, nfe, nlsn)
            self._write(next_leaf, nb)
        return self._insert_parent(root_pid, path, leaf_pid, right_e[0][0], right_pid)

    def _insert_parent(self, root_pid: int, path: List[int], left_pid: int, key: int, right_pid: int) -> int:
        max_k = (PAGE_SIZE - INT_HDR_STRUCT.size) // INT_ENTRY_STRUCT.size
        while path:
            ppid = path.pop()
            keys, children = self._internal_entries(self._read(ppid))
            idx = children.index(left_pid)
            keys.insert(idx, key)
            children.insert(idx + 1, right_pid)
            if len(keys) <= max_k:
                self._write(ppid, self._pack_internal(keys, children))
                return root_pid
            mid = len(keys) // 2
            promote, nr = keys[mid], self.alloc_page()
            self._write(ppid, self._pack_internal(keys[:mid], children[: mid + 1]))
            self._write(nr, self._pack_internal(keys[mid + 1 :], children[mid + 1 :]))
            left_pid, right_pid, key = ppid, nr, promote
        new_root = self.alloc_page()
        self._write(new_root, self._pack_internal([key], [left_pid, right_pid]))
        return new_root

    def verify_structure(self, root_pid: int) -> Tuple[int, int, int]:
        depths: Set[int] = set()
        leaf_pids: List[int] = []
        total_keys = 0

        def walk(pid: int, depth: int, lo_b: Optional[int], hi_b: Optional[int]) -> None:
            nonlocal total_keys
            buf = self._read(pid)
            if buf[0] == PAGE_BTREE_LEAF:
                depths.add(depth)
                leaf_pids.append(pid)
                entries = self._leaf_entries(buf)
                prev_k: Optional[int] = None
                for k, _ in entries:
                    if (prev_k is not None and k <= prev_k) or (lo_b is not None and k < lo_b) or (hi_b is not None and k >= hi_b):
                        raise CorruptionError(f"Key order invariant failed in leaf {pid}: {k}")
                    prev_k = k
                total_keys += len(entries)
            elif buf[0] == PAGE_BTREE_INTERNAL:
                keys, children = self._internal_entries(buf)
                if any(keys[i] >= keys[i + 1] for i in range(len(keys) - 1)):
                    raise CorruptionError(f"Unsorted internal keys in {pid}")
                for i, cpid in enumerate(children):
                    walk(cpid, depth + 1, lo_b if i == 0 else keys[i - 1], hi_b if i == len(keys) else keys[i])
            else:
                raise CorruptionError(f"Invalid page type {buf[0]}")

        walk(root_pid, 1, None, None)
        if len(depths) != 1:
            raise CorruptionError(f"Unbalanced B+ Tree depths: {depths}")
        linked, cur = [], leaf_pids[0]
        while cur != 0 and len(linked) <= len(leaf_pids):
            linked.append(cur)
            cur = LEAF_HDR_STRUCT.unpack_from(self._read(cur), 0)[3]
        if linked != leaf_pids:
            raise CorruptionError("Leaf sibling chain mismatch")
        return next(iter(depths)), len(leaf_pids), total_keys


# ═══════════════════════════════════════════════════════════════════════════════
# 5. CUSTOM SQL LEXER & RECURSIVE-DESCENT PARSER
# ═══════════════════════════════════════════════════════════════════════════════

KEYWORDS = {
    "SELECT", "FROM", "WHERE", "INSERT", "INTO", "VALUES", "UPDATE", "SET", "DELETE",
    "CREATE", "TABLE", "DROP", "PRIMARY", "KEY", "INT", "FLOAT", "TEXT", "BOOL",
    "AND", "OR", "NOT", "ORDER", "BY", "ASC", "DESC", "LIMIT", "BEGIN", "COMMIT",
    "ROLLBACK", "CHECKPOINT", "EXPLAIN", "NULL", "TRUE", "FALSE", "IS",
}


@dataclasses.dataclass
class Token:
    kind: str
    value: Any
    pos: int


def tokenize(sql: str) -> List[Token]:
    tokens, i, n = [], 0, len(sql)
    while i < n:
        ch = sql[i]
        if ch.isspace():
            i += 1
        elif ch == "-" and i + 1 < n and sql[i + 1] == "-":
            while i < n and sql[i] != "\n":
                i += 1
        elif ch == "'":
            start, i, chars = i, i + 1, []
            while i < n:
                if sql[i] == "'":
                    if i + 1 < n and sql[i + 1] == "'":
                        chars.append("'")
                        i += 2
                        continue
                    i += 1
                    break
                chars.append(sql[i])
                i += 1
            else:
                raise SQLSyntaxError(f"Unterminated string at {start}")
            tokens.append(Token("STR", "".join(chars), start))
        elif ch.isdigit():
            start, has_dot = i, False
            while i < n and (sql[i].isdigit() or (sql[i] == "." and not has_dot)):
                has_dot = has_dot or (sql[i] == ".")
                i += 1
            raw = sql[start:i]
            tokens.append(Token("FLOAT" if has_dot else "INT", float(raw) if has_dot else int(raw), start))
        elif ch.isalpha() or ch == "_":
            start = i
            while i < n and (sql[i].isalnum() or sql[i] == "_"):
                i += 1
            w = sql[start:i]
            tokens.append(Token("KW" if w.upper() in KEYWORDS else "IDENT", w.upper() if w.upper() in KEYWORDS else w, start))
        elif sql[i : i + 2] in ("<=", ">=", "!=", "<>"):
            two = sql[i : i + 2]
            tokens.append(Token("OP", "!=" if two == "<>" else two, i))
            i += 2
        elif ch in ("=", "<", ">", "+", "-", "*", "/"):
            tokens.append(Token("OP", ch, i))
            i += 1
        elif ch in ("(", ")", ",", ";", "."):
            tokens.append(Token("PUNCT", ch, i))
            i += 1
        else:
            raise SQLSyntaxError(f"Unexpected {ch!r} at {i}")
    tokens.append(Token("EOF", None, n))
    return tokens


@dataclasses.dataclass
class Expr:
    pass

@dataclasses.dataclass
class LiteralExpr(Expr):
    value: Any

@dataclasses.dataclass
class ColRefExpr(Expr):
    name: str

@dataclasses.dataclass
class UnaryExpr(Expr):
    op: str
    expr: Expr

@dataclasses.dataclass
class BinaryExpr(Expr):
    op: str
    left: Expr
    right: Expr

@dataclasses.dataclass
class FuncExpr(Expr):
    name: str
    arg: Optional[Expr]

@dataclasses.dataclass
class Stmt:
    pass

@dataclasses.dataclass
class CreateTableStmt(Stmt):
    table: str
    columns: List[Tuple[str, str, bool]]

@dataclasses.dataclass
class DropTableStmt(Stmt):
    table: str

@dataclasses.dataclass
class InsertStmt(Stmt):
    table: str
    columns: Optional[List[str]]
    rows: List[List[Expr]]

@dataclasses.dataclass
class SelectStmt(Stmt):
    columns: List[Tuple[Expr, Optional[str]]]
    table: str
    where: Optional[Expr]
    order_by: Optional[Tuple[str, bool]]
    limit: Optional[int]
    explain: bool = False

@dataclasses.dataclass
class UpdateStmt(Stmt):
    table: str
    assignments: List[Tuple[str, Expr]]
    where: Optional[Expr]

@dataclasses.dataclass
class DeleteStmt(Stmt):
    table: str
    where: Optional[Expr]

@dataclasses.dataclass
class TxnStmt(Stmt):
    action: str


class Parser:
    """Recursive-descent SQL parser."""

    def __init__(self, tokens: List[Token]):
        self.tokens, self.idx = tokens, 0

    def peek(self) -> Token:
        return self.tokens[min(self.idx, len(self.tokens) - 1)]

    def advance(self) -> Token:
        t = self.tokens[self.idx]
        if t.kind != "EOF":
            self.idx += 1
        return t

    def match_kw(self, kw: str) -> bool:
        if self.peek().kind == "KW" and self.peek().value == kw:
            self.advance()
            return True
        return False

    def expect(self, kind: str, val: Optional[str] = None) -> Token:
        t = self.peek()
        if t.kind != kind or (val is not None and t.value != val):
            raise SQLSyntaxError(f"Expected {val or kind}, got {t.value!r} at {t.pos}")
        return self.advance()

    def _comma_list(self, item_fn: Callable[[], Any]) -> List[Any]:
        items = [item_fn()]
        while self.peek().kind == "PUNCT" and self.peek().value == ",":
            self.advance()
            items.append(item_fn())
        return items

    def parse_all(self) -> List[Stmt]:
        stmts = []
        while self.peek().kind != "EOF":
            while self.peek().kind == "PUNCT" and self.peek().value == ";":
                self.advance()
            if self.peek().kind == "EOF":
                break
            stmts.append(self.parse_stmt())
            while self.peek().kind == "PUNCT" and self.peek().value == ";":
                self.advance()
        return stmts

    def parse_stmt(self) -> Stmt:
        t = self.peek()
        if t.kind != "KW":
            raise SQLSyntaxError(f"Expected statement at {t.pos}")
        kw = t.value
        if kw == "EXPLAIN":
            self.advance()
            st = self.parse_select()
            st.explain = True
            return st
        if kw == "CREATE":
            return self.parse_create()
        if kw == "DROP":
            self.advance()
            self.expect("KW", "TABLE")
            return DropTableStmt(str(self.expect("IDENT").value))
        if kw == "INSERT":
            return self.parse_insert()
        if kw == "SELECT":
            return self.parse_select()
        if kw == "UPDATE":
            return self.parse_update()
        if kw == "DELETE":
            return self.parse_delete()
        if kw in ("BEGIN", "COMMIT", "ROLLBACK", "CHECKPOINT"):
            self.advance()
            return TxnStmt(kw)
        raise SQLSyntaxError(f"Unsupported keyword {kw}")

    def parse_create(self) -> CreateTableStmt:
        self.expect("KW", "CREATE")
        self.expect("KW", "TABLE")
        name = str(self.expect("IDENT").value)
        self.expect("PUNCT", "(")

        def col_def():
            cname = str(self.expect("IDENT").value)
            ct = self.advance()
            if ct.kind != "KW" or ct.value not in ("INT", "FLOAT", "TEXT", "BOOL"):
                raise SQLSyntaxError(f"Invalid column type {ct.value!r}")
            is_pk = False
            if self.match_kw("PRIMARY"):
                self.expect("KW", "KEY")
                is_pk = True
            return (cname, str(ct.value), is_pk)

        cols = self._comma_list(col_def)
        self.expect("PUNCT", ")")
        return CreateTableStmt(name, cols)

    def parse_insert(self) -> InsertStmt:
        self.expect("KW", "INSERT")
        self.expect("KW", "INTO")
        table = str(self.expect("IDENT").value)
        cols = None
        if self.peek().kind == "PUNCT" and self.peek().value == "(":
            self.advance()
            cols = self._comma_list(lambda: str(self.expect("IDENT").value))
            self.expect("PUNCT", ")")
        self.expect("KW", "VALUES")

        def parse_row():
            self.expect("PUNCT", "(")
            vals = self._comma_list(self.parse_expr)
            self.expect("PUNCT", ")")
            return vals

        return InsertStmt(table, cols, self._comma_list(parse_row))

    def parse_select(self) -> SelectStmt:
        self.expect("KW", "SELECT")
        cols = self._comma_list(
            lambda: (self.advance(), (ColRefExpr("*"), "*"))[1]
            if (self.peek().kind == "OP" and self.peek().value == "*")
            else (self.parse_expr(), None)
        )
        self.expect("KW", "FROM")
        table = str(self.expect("IDENT").value)
        where = self.parse_expr() if self.match_kw("WHERE") else None
        order_by = None
        if self.match_kw("ORDER"):
            self.expect("KW", "BY")
            oc = str(self.expect("IDENT").value)
            desc = True if self.match_kw("DESC") else (self.match_kw("ASC") and False)
            order_by = (oc, desc)
        limit = int(self.expect("INT").value) if self.match_kw("LIMIT") else None
        return SelectStmt(cols, table, where, order_by, limit)

    def parse_update(self) -> UpdateStmt:
        self.expect("KW", "UPDATE")
        table = str(self.expect("IDENT").value)
        self.expect("KW", "SET")

        def assign():
            c = str(self.expect("IDENT").value)
            self.expect("OP", "=")
            return (c, self.parse_expr())

        assigns = self._comma_list(assign)
        where = self.parse_expr() if self.match_kw("WHERE") else None
        return UpdateStmt(table, assigns, where)

    def parse_delete(self) -> DeleteStmt:
        self.expect("KW", "DELETE")
        self.expect("KW", "FROM")
        table = str(self.expect("IDENT").value)
        return DeleteStmt(table, self.parse_expr() if self.match_kw("WHERE") else None)

    def parse_expr(self) -> Expr:
        return self.parse_or()

    def parse_or(self) -> Expr:
        e = self.parse_and()
        while self.match_kw("OR"):
            e = BinaryExpr("OR", e, self.parse_and())
        return e

    def parse_and(self) -> Expr:
        e = self.parse_not()
        while self.match_kw("AND"):
            e = BinaryExpr("AND", e, self.parse_not())
        return e

    def parse_not(self) -> Expr:
        return UnaryExpr("NOT", self.parse_not()) if self.match_kw("NOT") else self.parse_cmp()

    def parse_cmp(self) -> Expr:
        left = self.parse_add()
        if self.peek().kind == "OP" and self.peek().value in ("=", "!=", "<", "<=", ">", ">="):
            return BinaryExpr(str(self.advance().value), left, self.parse_add())
        if self.match_kw("IS"):
            neg = self.match_kw("NOT")
            self.expect("KW", "NULL")
            return BinaryExpr("IS_NOT_NULL" if neg else "IS_NULL", left, LiteralExpr(None))
        return left

    def parse_add(self) -> Expr:
        e = self.parse_mul()
        while self.peek().kind == "OP" and self.peek().value in ("+", "-"):
            e = BinaryExpr(str(self.advance().value), e, self.parse_mul())
        return e

    def parse_mul(self) -> Expr:
        e = self.parse_primary()
        while self.peek().kind == "OP" and self.peek().value in ("*", "/"):
            e = BinaryExpr(str(self.advance().value), e, self.parse_primary())
        return e

    def parse_primary(self) -> Expr:
        t = self.peek()
        if t.kind == "OP" and t.value == "-":
            self.advance()
            return UnaryExpr("-", self.parse_primary())
        if t.kind in ("INT", "FLOAT", "STR"):
            return LiteralExpr(self.advance().value)
        if t.kind == "KW" and t.value in ("TRUE", "FALSE", "NULL"):
            v = self.advance().value
            return LiteralExpr(True if v == "TRUE" else False if v == "FALSE" else None)
        if t.kind == "IDENT":
            name = str(self.advance().value)
            if self.peek().kind == "PUNCT" and self.peek().value == "(":
                self.advance()
                arg = (self.advance(), None)[1] if (self.peek().kind == "OP" and self.peek().value == "*") else self.parse_expr()
                self.expect("PUNCT", ")")
                return FuncExpr(name.upper(), arg)
            return ColRefExpr(name)
        if t.kind == "PUNCT" and t.value == "(":
            self.advance()
            e = self.parse_expr()
            self.expect("PUNCT", ")")
            return e
        raise SQLSyntaxError(f"Unexpected token {t.value!r} at {t.pos}")


# ═══════════════════════════════════════════════════════════════════════════════
# 6. MVCC TRANSACTION MANAGER & SQL EXECUTION ENGINE
# ═══════════════════════════════════════════════════════════════════════════════

@dataclasses.dataclass
class TableSchema:
    name: str
    columns: List[Tuple[str, str, bool]]
    pk_index: Optional[int]
    root_page: int


@dataclasses.dataclass
class Transaction:
    txn_id: int
    snapshot_max: int
    active_at_start: Set[int]
    dirty_pages: Dict[int, bytearray]
    catalog: Dict[str, TableSchema]
    num_pages: int
    next_row_id: int
    active: bool = True


class MiniDB:
    """Crash-safe embedded SQL engine combining 4 KB B+ Trees, WAL, and MVCC."""

    def __init__(self, db_path: str, auto_checkpoint_txns: int = 64):
        self.pager = Pager(db_path)
        self.auto_checkpoint_txns = auto_checkpoint_txns
        self.active_txns: Dict[int, Transaction] = {}
        self.committed_txns: Set[int] = set(range(1, self.pager.next_txn_id))
        self.implicit_txn: Optional[Transaction] = None
        self.catalog: Dict[str, TableSchema] = self._load_catalog()

    def _load_catalog(self) -> Dict[str, TableSchema]:
        if self.pager.catalog_page == 0 or self.pager.catalog_len == 0:
            return {}
        chunks, pid, rem = [], self.pager.catalog_page, self.pager.catalog_len
        while pid != 0 and rem > 0:
            buf = self.pager.read_page(pid)
            ptype, _, dlen, next_pid, _ = OVF_HDR_STRUCT.unpack_from(buf, 0)
            if ptype != PAGE_CATALOG:
                raise CorruptionError(f"Bad catalog page type {ptype}")
            take = min(dlen, rem)
            chunks.append(bytes(buf[OVF_HDR_STRUCT.size : OVF_HDR_STRUCT.size + take]))
            rem -= take
            pid = next_pid
        obj = json.loads(b"".join(chunks).decode("utf-8"))
        return {
            t: TableSchema(t, [(c[0], c[1], bool(c[2])) for c in td["columns"]], td["pk_index"], td["root_page"])
            for t, td in obj.items()
        }

    def _save_catalog_to_overlay(self, txn: Transaction) -> Tuple[int, int]:
        payload = {
            t: {"columns": [list(c) for c in s.columns], "pk_index": s.pk_index, "root_page": s.root_page}
            for t, s in txn.catalog.items()
        }
        raw = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        step = PAGE_SIZE - OVF_HDR_STRUCT.size
        next_pid = 0
        for ch in reversed([raw[i : i + step] for i in range(0, len(raw), step)] or [b""]):
            pid = self._alloc_page(txn)
            buf = bytearray(PAGE_SIZE)
            OVF_HDR_STRUCT.pack_into(buf, 0, PAGE_CATALOG, 0, len(ch), next_pid, 0)
            buf[OVF_HDR_STRUCT.size : OVF_HDR_STRUCT.size + len(ch)] = ch
            txn.dirty_pages[pid] = buf
            next_pid = pid
        return next_pid, len(raw)

    def _alloc_page(self, txn: Transaction) -> int:
        pid = txn.num_pages
        txn.num_pages += 1
        return pid

    def begin(self) -> Transaction:
        tid = self.pager.next_txn_id
        self.pager.next_txn_id += 1
        txn = Transaction(
            txn_id=tid,
            snapshot_max=tid - 1,
            active_at_start=set(self.active_txns.keys()),
            dirty_pages={},
            catalog={k: dataclasses.replace(v, columns=list(v.columns)) for k, v in self.catalog.items()},
            num_pages=self.pager.num_pages,
            next_row_id=self.pager.next_row_id,
        )
        self.active_txns[tid] = txn
        return txn

    def _is_visible(self, xmin: int, xmax: int, txn: Transaction) -> bool:
        def ok(tid: int) -> bool:
            if tid == txn.txn_id:
                return True
            if tid > txn.snapshot_max or tid in txn.active_at_start:
                return False
            return tid in self.committed_txns or tid < txn.txn_id

        if not ok(xmin):
            return False
        if xmax == 0:
            return True
        if xmax == txn.txn_id:
            return False
        return not (xmax <= txn.snapshot_max and xmax not in txn.active_at_start and (xmax in self.committed_txns or xmax < txn.txn_id))

    def _prune_versions(self, vers: List[Tuple[int, int, bool, bytes]], cur_tid: int) -> List[Tuple[int, int, bool, bytes]]:
        """Drop dead MVCC versions invisible to all active and future snapshots."""
        if len(vers) <= 4:
            return vers
        horizon = cur_tid
        for t in self.active_txns.values():
            horizon = min(horizon, t.snapshot_max)
            if t.active_at_start:
                horizon = min(horizon, min(t.active_at_start))
        for idx, (xmin, _xmax, _d, _rb) in enumerate(vers):
            if xmin < horizon and xmin in self.committed_txns:
                return vers[: idx + 1]
        return vers

    def commit(self, txn: Transaction) -> None:
        if not txn.active:
            raise MiniDBError("Inactive transaction")
        try:
            if txn.dirty_pages or txn.catalog != self.catalog:
                if txn.catalog != self.catalog:
                    cpg, clen = self._save_catalog_to_overlay(txn)
                    self.pager.catalog_page, self.pager.catalog_len = cpg, clen
                self.pager.num_pages, self.pager.next_row_id = txn.num_pages, txn.next_row_id
                txn.dirty_pages[0] = self.pager._pack_header()
                self.pager.commit_pages(txn.txn_id, txn.dirty_pages)
                self.catalog = txn.catalog
            self.committed_txns.add(txn.txn_id)
        finally:
            txn.active = False
            self.active_txns.pop(txn.txn_id, None)
        if self.pager.committed_wal_txns >= self.auto_checkpoint_txns:
            self.pager.checkpoint()

    def rollback(self, txn: Transaction) -> None:
        if txn.active:
            txn.dirty_pages.clear()
            txn.active = False
            self.active_txns.pop(txn.txn_id, None)

    def checkpoint(self) -> int:
        return self.pager.checkpoint()

    def execute(self, sql: str, txn: Optional[Transaction] = None) -> List[Any]:
        return [self._exec_stmt(st, txn) for st in Parser(tokenize(sql)).parse_all()]

    def _exec_stmt(self, st: Stmt, explicit_txn: Optional[Transaction]) -> Any:
        if isinstance(st, TxnStmt):
            if st.action == "BEGIN":
                if self.implicit_txn is not None:
                    raise MiniDBError("Transaction already active")
                self.implicit_txn = self.begin()
                return {"status": "BEGIN", "txn_id": self.implicit_txn.txn_id}
            if st.action in ("COMMIT", "ROLLBACK"):
                if self.implicit_txn is None:
                    raise MiniDBError("No active transaction")
                tid = self.implicit_txn.txn_id
                (self.commit if st.action == "COMMIT" else self.rollback)(self.implicit_txn)
                self.implicit_txn = None
                return {"status": st.action, "txn_id": tid}
            return {"status": "CHECKPOINT", "pages_flushed": self.checkpoint()}

        txn = explicit_txn or self.implicit_txn
        own = txn is None
        if own:
            txn = self.begin()
        try:
            res = self._dispatch(st, txn)
            if own:
                self.commit(txn)
            return res
        except Exception:
            if own:
                self.rollback(txn)
            raise

    def _mutate_rows(
        self, btree: BPlusTree, sch: TableSchema, txn: Transaction, where: Optional[Expr],
        transform: Callable[[List[Any], Dict[str, Any]], Tuple[bool, bytes]]
    ) -> int:
        """Shared MVCC scan-and-mutate helper for UPDATE and DELETE."""
        pk_seek = self._extract_pk_seek(sch, where)
        col_names = [c[0] for c in sch.columns]
        pairs = [(pk_seek, btree.get(sch.root_page, pk_seek))] if pk_seek is not None else btree.scan_all(sch.root_page)
        count = 0
        for pk, cbytes in pairs:
            if cbytes is None:
                continue
            vers = decode_versions(cbytes)
            lidx = self._find_visible_idx(vers, txn)
            if lidx is None:
                continue
            row = decode_row(vers[lidx][3])
            env = dict(zip(col_names, row))
            if where is not None and not bool(self._eval(where, env)):
                continue
            self._check_write_conflict(vers, lidx, txn)
            deleted_flag, payload = transform(row, env)
            xmin0, _, del0, rb0 = vers[lidx]
            vers[lidx] = (xmin0, txn.txn_id, del0, rb0)
            vers.insert(0, (txn.txn_id, 0, deleted_flag, payload))
            vers = self._prune_versions(vers, txn.txn_id)
            sch.root_page = btree.put(sch.root_page, pk, encode_versions(vers))
            count += 1
        return count

    def _dispatch(self, st: Stmt, txn: Transaction) -> Any:
        btree = BPlusTree(self.pager, txn.dirty_pages, lambda: self._alloc_page(txn))

        if isinstance(st, CreateTableStmt):
            if st.table in txn.catalog:
                raise MiniDBError(f"Table {st.table!r} exists")
            pks = [i for i, c in enumerate(st.columns) if c[2]]
            if len(pks) > 1 or (pks and st.columns[pks[0]][1] != "INT"):
                raise MiniDBError("Table supports at most one INT PRIMARY KEY")
            root = btree.create_empty_tree()
            txn.catalog[st.table] = TableSchema(st.table, st.columns, pks[0] if pks else None, root)
            return {"status": "CREATE TABLE", "table": st.table, "root_page": root}

        if isinstance(st, DropTableStmt):
            if st.table not in txn.catalog:
                raise MiniDBError(f"Unknown table {st.table!r}")
            del txn.catalog[st.table]
            return {"status": "DROP TABLE", "table": st.table}

        if isinstance(st, InsertStmt):
            sch = self._get_schema(txn, st.table)
            for erow in st.rows:
                row = self._coerce_insert_row(sch, st.columns, [self._eval(e, {}) for e in erow])
                if sch.pk_index is not None:
                    pk = row[sch.pk_index]
                    if pk is None:
                        raise MiniDBError("PRIMARY KEY cannot be NULL")
                    existing = btree.get(sch.root_page, pk)
                    vers = decode_versions(existing) if existing is not None else []
                    for xmin, xmax, deleted, _ in vers:
                        if not deleted and self._is_visible(xmin, xmax, txn):
                            raise MiniDBError(f"Duplicate primary key {pk}")
                        if xmin != txn.txn_id and xmin not in self.committed_txns:
                            raise SerializationError(f"Write-write conflict on pk={pk}")
                    vers.insert(0, (txn.txn_id, 0, False, encode_row(row)))
                    sch.root_page = btree.put(sch.root_page, pk, encode_versions(vers))
                else:
                    pk = txn.next_row_id
                    txn.next_row_id += 1
                    sch.root_page = btree.put(sch.root_page, pk, encode_versions([(txn.txn_id, 0, False, encode_row(row))]))
            return {"status": "INSERT", "rows": len(st.rows)}

        if isinstance(st, SelectStmt):
            sch = self._get_schema(txn, st.table)
            pk_seek = self._extract_pk_seek(sch, st.where)
            if st.explain:
                return {"plan": f"BTREE_INDEX_SEEK(pk={pk_seek})" if pk_seek is not None else "BTREE_LEAF_SCAN", "table": st.table}
            cnames = [c[0] for c in sch.columns]
            filtered = []
            for _, rvals in self._scan_visible(btree, sch, txn, pk_seek):
                env = dict(zip(cnames, rvals))
                if st.where is None or bool(self._eval(st.where, env)):
                    filtered.append((rvals, env))
            if st.order_by is not None:
                oc, desc = st.order_by
                if oc not in cnames:
                    raise MiniDBError(f"Unknown ORDER BY column {oc!r}")
                filtered.sort(key=lambda x: (x[1][oc] is None, x[1][oc]), reverse=desc)
            if any(isinstance(e, FuncExpr) for e, _ in st.columns):
                return [tuple(self._eval_agg(e, [x[1] for x in filtered]) for e, _ in st.columns)]
            return [
                tuple(v for e, star in st.columns for v in (rvals if star == "*" else [self._eval(e, env)]))
                for rvals, env in filtered[: st.limit]
            ]

        if isinstance(st, UpdateStmt):
            sch = self._get_schema(txn, st.table)
            cidx = {c[0]: i for i, c in enumerate(sch.columns)}

            def do_update(old_row: List[Any], env: Dict[str, Any]) -> Tuple[bool, bytes]:
                nr = list(old_row)
                for cn, ce in st.assignments:
                    if cn not in cidx:
                        raise MiniDBError(f"Unknown column {cn!r}")
                    idx = cidx[cn]
                    if idx == sch.pk_index:
                        raise MiniDBError("Updating PRIMARY KEY is not supported")
                    nr[idx] = self._coerce_type(sch.columns[idx][1], self._eval(ce, env))
                return False, encode_row(nr)

            return {"status": "UPDATE", "rows": self._mutate_rows(btree, sch, txn, st.where, do_update)}

        if isinstance(st, DeleteStmt):
            sch = self._get_schema(txn, st.table)
            return {"status": "DELETE", "rows": self._mutate_rows(btree, sch, txn, st.where, lambda _r, _e: (True, b""))}

        raise MiniDBError(f"Unhandled {type(st).__name__}")

    def _get_schema(self, txn: Transaction, name: str) -> TableSchema:
        if name not in txn.catalog:
            raise MiniDBError(f"Unknown table {name!r}")
        return txn.catalog[name]

    def _coerce_type(self, typ: str, val: Any) -> Any:
        if val is None:
            return None
        return {"INT": int, "FLOAT": float, "TEXT": str, "BOOL": bool}.get(typ, lambda x: x)(val)

    def _coerce_insert_row(self, sch: TableSchema, cols: Optional[List[str]], vals: List[Any]) -> List[Any]:
        if cols is None:
            if len(vals) != len(sch.columns):
                raise MiniDBError(f"Expected {len(sch.columns)} values, got {len(vals)}")
            return [self._coerce_type(sch.columns[i][1], vals[i]) for i in range(len(vals))]
        if len(cols) != len(vals):
            raise MiniDBError("Column/value count mismatch")
        cimap = {c[0]: i for i, c in enumerate(sch.columns)}
        row = [None] * len(sch.columns)
        for cn, v in zip(cols, vals):
            if cn not in cimap:
                raise MiniDBError(f"Unknown column {cn!r}")
            idx = cimap[cn]
            row[idx] = self._coerce_type(sch.columns[idx][1], v)
        return row

    def _extract_pk_seek(self, sch: TableSchema, where: Optional[Expr]) -> Optional[int]:
        if sch.pk_index is None or not isinstance(where, BinaryExpr) or where.op != "=":
            return None
        pkn = sch.columns[sch.pk_index][0]
        for a, b in ((where.left, where.right), (where.right, where.left)):
            if isinstance(a, ColRefExpr) and a.name == pkn and isinstance(b, LiteralExpr) and isinstance(b.value, int):
                return b.value
        return None

    def _find_visible_idx(self, vers: List[Tuple[int, int, bool, bytes]], txn: Transaction) -> Optional[int]:
        for idx, (xmin, xmax, deleted, _) in enumerate(vers):
            if self._is_visible(xmin, xmax, txn):
                return None if deleted else idx
        return None

    def _check_write_conflict(self, vers: List[Tuple[int, int, bool, bytes]], lidx: int, txn: Transaction) -> None:
        if vers[0][0] != vers[lidx][0] and vers[0][0] != txn.txn_id:
            if vers[0][0] > txn.snapshot_max or vers[0][0] in txn.active_at_start:
                raise SerializationError("Write-write conflict")
        if vers[lidx][1] != 0 and vers[lidx][1] != txn.txn_id:
            raise SerializationError("Write-write conflict: tuple superseded")

    def _scan_visible(self, btree: BPlusTree, sch: TableSchema, txn: Transaction, pk_seek: Optional[int]) -> List[Tuple[int, List[Any]]]:
        pairs = [(pk_seek, btree.get(sch.root_page, pk_seek))] if pk_seek is not None else btree.scan_all(sch.root_page)
        out = []
        for pk, cbytes in pairs:
            if cbytes is not None:
                vers = decode_versions(cbytes)
                idx = self._find_visible_idx(vers, txn)
                if idx is not None:
                    out.append((pk, decode_row(vers[idx][3])))
        return out

    def _eval(self, expr: Expr, env: Dict[str, Any]) -> Any:
        if isinstance(expr, LiteralExpr):
            return expr.value
        if isinstance(expr, ColRefExpr):
            if expr.name not in env:
                raise MiniDBError(f"Unknown column {expr.name!r}")
            return env[expr.name]
        if isinstance(expr, UnaryExpr):
            v = self._eval(expr.expr, env)
            return (not bool(v)) if expr.op == "NOT" else -v
        if isinstance(expr, BinaryExpr):
            if expr.op == "AND":
                return bool(self._eval(expr.left, env)) and bool(self._eval(expr.right, env))
            if expr.op == "OR":
                return bool(self._eval(expr.left, env)) or bool(self._eval(expr.right, env))
            lv = self._eval(expr.left, env)
            if expr.op in ("IS_NULL", "IS_NOT_NULL"):
                return (lv is None) if expr.op == "IS_NULL" else (lv is not None)
            rv = self._eval(expr.right, env)
            if lv is None or rv is None:
                return False
            return {"=": lv == rv, "!=": lv != rv, "<": lv < rv, "<=": lv <= rv, ">": lv > rv, ">=": lv >= rv,
                    "+": lv + rv, "-": lv - rv, "*": lv * rv, "/": lv / rv if rv != 0 else None}[expr.op]
        raise MiniDBError(f"Cannot eval {type(expr).__name__}")

    def _eval_agg(self, expr: Expr, envs: List[Dict[str, Any]]) -> Any:
        if not isinstance(expr, FuncExpr):
            return self._eval(expr, envs[0]) if envs else None
        if expr.name == "COUNT":
            return len(envs) if expr.arg is None else sum(1 for e in envs if self._eval(expr.arg, e) is not None)
        vals = [v for v in (self._eval(expr.arg, e) for e in envs if expr.arg is not None) if v is not None]
        if not vals:
            return None
        return {"SUM": sum, "MIN": min, "MAX": max, "AVG": lambda xs: sum(xs) / len(xs)}[expr.name](vals)

    def verify_integrity(self) -> Dict[str, Any]:
        self.pager._unpack_header(self.pager.read_page(0))
        btree = BPlusTree(self.pager, {}, lambda: 0)
        tables = {}
        for tname, sch in self.catalog.items():
            h, leaves, keys = btree.verify_structure(sch.root_page)
            tables[tname] = {"height": h, "leaves": leaves, "keys": keys}
        return {"num_pages": self.pager.num_pages, "wal_txns": self.pager.committed_wal_txns, "tables": tables}


# ═══════════════════════════════════════════════════════════════════════════════
# 7. SELF-TEST, BENCHMARK & INTERACTIVE REPL
# ═══════════════════════════════════════════════════════════════════════════════

def run_self_tests() -> None:
    print("[minidb] Running B+ Tree split, MVCC isolation, and WAL crash recovery tests...")
    with tempfile.TemporaryDirectory() as tmp:
        db_path = os.path.join(tmp, "test.db")
        db = MiniDB(db_path, auto_checkpoint_txns=1000)
        db.execute("CREATE TABLE users (id INT PRIMARY KEY, name TEXT, bal FLOAT)")
        for i in range(600):
            db.execute(f"INSERT INTO users VALUES ({(i * 37) % 600}, 'user_{i}', {i * 1.5})")
        info = db.verify_integrity()
        assert info["tables"]["users"]["height"] >= 2 and info["tables"]["users"]["keys"] == 600
        assert "BTREE_INDEX_SEEK" in db.execute("EXPLAIN SELECT * FROM users WHERE id = 42")[0]["plan"]
        assert db.execute("SELECT COUNT(*) FROM users")[0][0][0] == 600

        t1, t2 = db.begin(), db.begin()
        db.execute("UPDATE users SET name = 'updated_by_t2' WHERE id = 10", txn=t2)
        db.commit(t2)
        assert db.execute("SELECT name FROM users WHERE id = 10", txn=t1)[0][0][0] != "updated_by_t2"
        try:
            db.execute("UPDATE users SET name = 'conflict' WHERE id = 10", txn=t1)
            raise AssertionError("Expected SerializationError")
        except SerializationError:
            db.rollback(t1)

        db.execute("INSERT INTO users VALUES (9999, 'committed_before_torn', 77.7)")
        with open(db_path + ".wal", "ab") as wf:
            wf.write(b"\xde\xad\xbe\xef" * 1050)
        restarted = MiniDB(db_path, auto_checkpoint_txns=1000)
        restarted.verify_integrity()
        assert restarted.execute("SELECT name FROM users WHERE id = 9999")[0] == [("committed_before_torn",)]
        assert restarted.checkpoint() > 0
        reloaded = MiniDB(db_path)
        reloaded.verify_integrity()
        assert reloaded.execute("SELECT COUNT(*) FROM users")[0][0][0] == 601
    print("[minidb] ALL SELF-TESTS PASSED.")


def run_benchmark() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        db = MiniDB(os.path.join(tmp, "bench.db"), auto_checkpoint_txns=5000)
        db.execute("CREATE TABLE kv (k INT PRIMARY KEY, v TEXT)")
        n = 2000
        t0 = time.perf_counter()
        txn = db.begin()
        for i in range(n):
            db.execute(f"INSERT INTO kv VALUES ({i}, 'payload_{i}_0123456789abcdef')", txn=txn)
        db.commit(txn)
        t1 = time.perf_counter()
        for i in range(n):
            assert len(db.execute(f"SELECT v FROM kv WHERE k = {i}")[0]) == 1
        t2 = time.perf_counter()
        info = db.verify_integrity()
        print(f"[minidb bench] Batch INSERT {n} rows (WAL+fsync): {n/(t1-t0):.1f} rows/s ({(t1-t0)*1000:.1f} ms)")
        print(f"[minidb bench] Point SELECT {n} queries (B+Tree):  {n/(t2-t1):.1f} ops/s ({(t2-t1)*1000:.1f} ms)")
        print(f"[minidb bench] Tree stats: {info['tables']['kv']}, pages={info['num_pages']}")


def run_repl(db_path: str) -> None:
    db = MiniDB(db_path)
    print(f"minidb 1.0 (4KB B+Tree + WAL + MVCC) opened {db_path}. Commands: SQL; | .verify | .checkpoint | .quit")
    buf: List[str] = []
    while True:
        try:
            line = input("minidb> " if not buf else "   ...> ")
        except EOFError:
            break
        s = line.strip()
        if not buf and s in (".quit", ".exit", "exit", "quit"):
            break
        if not buf and s == ".verify":
            print(json.dumps(db.verify_integrity(), indent=2))
            continue
        if not buf and s == ".checkpoint":
            print({"pages_flushed": db.checkpoint()})
            continue
        buf.append(line)
        joined = "\n".join(buf)
        if ";" in joined:
            buf.clear()
            try:
                for out in db.execute(joined):
                    print(out)
            except MiniDBError as e:
                print(f"Error: {e}")


def main() -> None:
    ap = argparse.ArgumentParser(description="minidb — crash-safe 4KB paged B+Tree SQL DB")
    ap.add_argument("db_path", nargs="?", default="minidb_data.db")
    ap.add_argument("--exec", dest="sql")
    ap.add_argument("--self-test", action="store_true")
    ap.add_argument("--bench", action="store_true")
    args = ap.parse_args()
    if args.self_test:
        run_self_tests()
    elif args.bench:
        run_benchmark()
    elif args.sql:
        print(json.dumps(MiniDB(args.db_path).execute(args.sql), default=str))
    else:
        run_repl(args.db_path)


if __name__ == "__main__":
    main()
