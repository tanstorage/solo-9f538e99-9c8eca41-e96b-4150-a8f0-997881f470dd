"""Spill-to-disk pending queue: batch segment files on a local temp disk.

Why this module exists
----------------------
Under full-load drilling with an egress paused, pending frames must still be
accepted up to each egress's configured frame limit, but the in-memory
footprint of the two pending queues plus the application's read/write buffers
must stay within ``MEMORY_BUDGET`` (2 MiB). Every accepted batch is therefore
streamed straight to a segment file under a local temp directory; only tiny
metadata records stay in RAM.

Disk-space contract
-------------------
Each accepted frame is one complete inner Ethernet frame whose length never
exceeds ``MAX_INNER_FRAME_LEN``. With per-egress frame limits ``cap_A`` and
``cap_B``, the total size of all temporary files -- including segments of
batches whose write has not finished yet -- is bounded by::

    (cap_A + cap_B) * MAX_INNER_FRAME_LEN + MEMORY_BUDGET

The extra ``MEMORY_BUDGET`` covers a still-uncommitted segment for a batch
that was reserved against frame-count capacity but has not been committed
yet (at most one such oversized reservation is possible because frame-count
capacity is reserved before the write starts).

Memory contract
---------------
Frame bodies never linger in RAM: they are built inside a worker thread,
written in chunks and dropped; the sender reads one frame body at a time,
sends it immediately and drops it. A bounded writer semaphore plus a global
byte gauge keep the sum of all read/write buffers (and any pending bodies)
at or below ``MEMORY_BUDGET``.

Failure contract
----------------
Any disk failure while writing a batch aborts the whole batch: the partial
segment file is removed, no frame is committed, no queue capacity and no
sequence number is consumed by the failed batch.
"""
from __future__ import annotations

import asyncio
import os
import shutil
import tempfile
import threading
import time
from dataclasses import dataclass
from typing import List, Optional, Tuple

from .vxlan import (
    MAX_INNER_FRAME_LEN,
    TEST_ETHERTYPE,
    build_ethernet_frame,
    build_test_payload,
)

#: Hard RAM ceiling for pending inner-frame bodies + all read/write buffers.
MEMORY_BUDGET = 2 * 1024 * 1024  # 2 MiB
#: Chunk size used while streaming a batch to disk.
WRITE_CHUNK = 8 * 1024
#: At most this many batches may be spilling to disk at the same time. Each
#: writer holds at most one chunk-sized write buffer, so the write-buffer
#: footprint is bounded up front (see writer_slot_bytes()).
MAX_SPOOL_WRITERS = 8


class SpoolError(Exception):
    """A segment could not be written to the spool disk; batch refused."""


class SpoolMemoryError(SpoolError):
    """The 2 MiB RAM budget for frame bodies and I/O buffers would be exceeded."""


def writer_slot_bytes() -> int:
    # One chunk-sized write buffer per concurrent writer.
    return WRITE_CHUNK


@dataclass
class FrameRef:
    """Location of one inner frame inside a committed segment file."""

    segment_id: int
    offset: int
    length: int
    vni: int
    dst_mac: str
    src_mac: str
    seq: int
    enqueued_at: float


@dataclass
class Segment:
    """One segment file = one accepted batch (possibly with multiple frames)."""

    seg_id: int
    path: str
    size: int
    egress_name: str  # accounting owner; updated when a destination rebounds
    refs: int = 0
    committed: bool = False


@dataclass
class _BatchSpec:
    vni: int
    dst_mac: str
    src_mac: str
    seqs: List[int]
    text: str
    enqueued_at: float
    slow_write_seconds: float = 0.0


def _write_segment_sync(
    path: str, spec: _BatchSpec, fault: "threading.Event"
) -> Tuple[List[Tuple[int, int]], int]:
    """Build and stream one batch to ``path``. Runs in a worker thread.

    Returns per-frame ``(offset, length)`` pairs and the final file size.
    Raises OSError on any disk failure; the caller is responsible for
    removing the partial file.
    """
    offsets: List[Tuple[int, int]] = []
    offset = 0
    # Deliberately opened without O_TRUNC assumptions: a fresh unique name is
    # allocated per attempt, so a failed retry never overwrites live data.
    with open(path, "wb") as fh:
        for seq in spec.seqs:
            frame = build_ethernet_frame(
                spec.dst_mac,
                spec.src_mac,
                TEST_ETHERTYPE,
                build_test_payload(seq, spec.text),
            )
            if len(frame) > MAX_INNER_FRAME_LEN:  # defensive: the API guards this
                raise SpoolError(f"inner frame of {len(frame)} B exceeds the legal maximum")
            offsets.append((offset, len(frame)))
            view = memoryview(frame)
            while view:
                if fault.is_set():
                    # Simulate a disk failure mid-write: flush nothing further.
                    raise OSError("injected spool write fault")
                step = WRITE_CHUNK if len(view) > WRITE_CHUNK else len(view)
                fh.write(view[:step])
                if spec.slow_write_seconds:
                    # Drill hook: widen the in-flight write window.
                    time.sleep(spec.slow_write_seconds)
                view = view[step:]
            offset += len(frame)
            del frame  # drop the body before building the next one
        fh.flush()
    return offsets, offset


class SpoolStore:
    """Owns the temp directory, segment lifecycle and RAM accounting."""

    def __init__(self, root: Optional[str], total_capacity: int) -> None:
        self._configured_root = root
        self._root_created = False
        self.root = root or os.path.join(tempfile.gettempdir(), "vxlan-drill-spool")
        self.total_capacity = total_capacity
        self._segments: dict[int, Segment] = {}
        self._next_seg_id = 1
        self._id_lock = threading.Lock()
        # Bounded writer concurrency => bounded write-buffer RAM.
        self._writer_slots = asyncio.Semaphore(MAX_SPOOL_WRITERS)
        # Global RAM gauge: read buffers + write buffers. Frame bodies are
        # streamed, never retained, so pending-body RAM is zero by design.
        self._ram_gauge = 0
        self._write_buffer_bytes = 0
        self._read_buffer_bytes = 0
        # Committed segment bytes attributed per egress (rebind moves them).
        self.spool_bytes: dict[str, int] = {"A": 0, "B": 0}
        # Bytes of segments still being written (uncommitted batches).
        self.partial_bytes = 0
        # High-water mark of committed + partial bytes observed at reserve time.
        self.high_water_bytes = 0
        self.fault = threading.Event()
        # Drill hook: when > 0, every chunk write sleeps this many seconds,
        # so tests can reliably observe batches still in flight.
        self.slow_write_seconds = 0.0
        # Per-egress one-shot test hooks: when an egress's gate is cleared,
        # segment reads started by its sender wait on it. Isolating the gate
        # per egress lets one egress block on disk while the other keeps
        # sending -- exactly the behavior under test.
        self._read_gates: dict[str, asyncio.Event] = {}
        self.read_waiters: dict[str, int] = {"A": 0, "B": 0}

    # -- lifecycle -----------------------------------------------------------
    async def start(self) -> None:
        os.makedirs(self.root, exist_ok=True)
        for name in ("A", "B"):
            os.makedirs(os.path.join(self.root, name), exist_ok=True)
            self._read_gates[name] = asyncio.Event()
            self._read_gates[name].set()
        self._root_created = True

    async def stop(self) -> None:
        if self._root_created and os.path.isdir(self.root):
            shutil.rmtree(self.root, ignore_errors=True)
            self._root_created = False
        self._segments.clear()
        self.spool_bytes = {"A": 0, "B": 0}
        self.partial_bytes = 0
        self._ram_gauge = 0
        self._write_buffer_bytes = 0
        self._read_buffer_bytes = 0

    # -- RAM accounting --------------------------------------------------------
    def _reserve_ram(self, amount: int) -> None:
        if self._ram_gauge + amount > MEMORY_BUDGET:
            raise SpoolMemoryError(
                f"spool RAM budget exhausted: {self._ram_gauge}+{amount} > {MEMORY_BUDGET}"
            )
        self._ram_gauge += amount

    def _release_ram(self, amount: int) -> None:
        self._ram_gauge -= amount
        assert self._ram_gauge >= 0

    def memory_snapshot(self) -> dict:
        return {
            "budget_bytes": MEMORY_BUDGET,
            "used_bytes": self._ram_gauge,
            "pending_body_bytes": 0,  # bodies are on disk, never retained
            "write_buffer_bytes": self._write_buffer_bytes,
            "read_buffer_bytes": self._read_buffer_bytes,
            "max_concurrent_writers": MAX_SPOOL_WRITERS,
        }

    # -- spool disk accounting --------------------------------------------------
    def disk_snapshot(self) -> dict:
        """Committed totals; call ``scan_disk_bytes`` for the on-disk truth."""
        return {
            "root": self.root,
            "committed_bytes_by_egress": dict(self.spool_bytes),
            "committed_bytes_total": sum(self.spool_bytes.values()),
            "uncommitted_partial_bytes": self.partial_bytes,
            "high_water_bytes": self.high_water_bytes,
            "quota_bytes": self.disk_quota_bytes(),
            "segment_files": len(self._segments),
        }

    def scan_disk_bytes_sync(self) -> int:
        total = 0
        for dirpath, _dirs, files in os.walk(self.root):
            for fname in files:
                try:
                    total += os.path.getsize(os.path.join(dirpath, fname))
                except OSError:
                    pass
        return total

    async def scan_disk_bytes(self) -> int:
        return await asyncio.to_thread(self.scan_disk_bytes_sync)

    def disk_quota_bytes(self) -> int:
        """Worst-case bound promised by the design."""
        return self.total_capacity * MAX_INNER_FRAME_LEN + MEMORY_BUDGET

    def reserve_partial(self, worst_case_bytes: int) -> None:
        """Reserve disk budget for a not-yet-committed batch.

        Enforced up front so the on-disk total (committed segments plus
        in-flight partial files) can never pass the design quota.
        """
        if self.partial_bytes + self.committed_total() + worst_case_bytes > self.disk_quota_bytes():
            raise SpoolError(
                f"spool disk quota would be exceeded: partial {self.partial_bytes} + "
                f"committed {self.committed_total()} + batch {worst_case_bytes} > "
                f"quota {self.disk_quota_bytes()}"
            )
        self.partial_bytes += worst_case_bytes

    def committed_total(self) -> int:
        return sum(self.spool_bytes.values())

    def _release_partial(self, worst_case_bytes: int) -> None:
        self.partial_bytes -= worst_case_bytes
        assert self.partial_bytes >= 0

    def _note_high_water(self) -> None:
        used = self.committed_total() + self.partial_bytes
        if used > self.high_water_bytes:
            self.high_water_bytes = used

    # -- faults / test hooks -----------------------------------------------------
    def set_fault(self, enabled: bool) -> None:
        if enabled:
            self.fault.set()
        else:
            self.fault.clear()

    def block_reads(self, egress_name: str) -> None:
        self._read_gates[egress_name].clear()

    def unblock_reads(self, egress_name: str) -> None:
        self._read_gates[egress_name].set()

    @property
    def total_read_waiters(self) -> int:
        return sum(self.read_waiters.values())

    # -- writes -------------------------------------------------------------------
    async def write_batch(
        self,
        egress_name: str,
        vni: int,
        dst_mac: str,
        src_mac: str,
        seqs: List[int],
        text: str,
        enqueued_at: float,
    ) -> List[FrameRef]:
        """Stream one accepted batch to a new segment and return its frame refs.

        Frame-count capacity and sequence numbers are reserved by the caller
        before invoking this method. On any failure nothing is committed:
        the partial file is removed and SpoolError propagates, leaving all
        reservations for the caller to roll back.
        """
        # Worst-case on-disk size of this batch, reserved before any I/O so
        # the quota (including uncommitted batches) can never be exceeded.
        worst_case = len(seqs) * MAX_INNER_FRAME_LEN
        self.reserve_partial(worst_case)
        async with self._writer_slots:
            with self._id_lock:
                seg_id = self._next_seg_id
                self._next_seg_id += 1
            egress_dir = os.path.join(self.root, egress_name)
            fd, tmp_path = tempfile.mkstemp(prefix=f"seg-{seg_id}-", suffix=".part", dir=egress_dir)
            os.close(fd)
            spec = _BatchSpec(
                vni, dst_mac, src_mac, list(seqs), text, enqueued_at,
                self.slow_write_seconds,
            )
            slot = writer_slot_bytes()
            self._reserve_ram(slot)
            self._write_buffer_bytes += slot
            try:
                try:
                    offsets, size = await asyncio.to_thread(
                        _write_segment_sync, tmp_path, spec, self.fault
                    )
                except (OSError, SpoolError) as exc:
                    # Whole batch refused: remove the partial file, release the
                    # disk reservation; queue capacity and sequence numbers are
                    # rolled back by the caller (nothing was committed).
                    self._safe_unlink(tmp_path)
                    self._release_partial(worst_case)
                    raise SpoolError(f"spool write failed for batch of {len(seqs)} frame(s): {exc}") from exc
            finally:
                self._write_buffer_bytes -= slot
                self._release_ram(slot)

            final_path = os.path.join(egress_dir, f"seg-{seg_id}.log")
            try:
                os.replace(tmp_path, final_path)
            except OSError as exc:
                self._safe_unlink(tmp_path)
                self._release_partial(worst_case)
                raise SpoolError(f"spool commit failed for segment {seg_id}: {exc}") from exc

            segment = Segment(seg_id=seg_id, path=final_path, size=size, egress_name=egress_name)
            self._segments[seg_id] = segment
            refs = [
                FrameRef(seg_id, off, length, vni, dst_mac, src_mac, seq, enqueued_at)
                for seq, (off, length) in zip(spec.seqs, offsets)
            ]
            self._commit_segment(segment, len(refs))
            # The batch now counts as committed real bytes rather than the
            # worst-case partial reservation.
            self._release_partial(worst_case)
            self._note_high_water()
            return refs

    def _commit_segment(self, segment: Segment, n_refs: int) -> None:
        segment.committed = True
        segment.refs = n_refs
        self.spool_bytes[segment.egress_name] += segment.size

    def reattribute_segment(self, seg_id: int, new_egress: str) -> None:
        """Move a segment's byte accounting to another egress (rebind)."""
        segment = self._segments.get(seg_id)
        if segment is None or segment.egress_name == new_egress:
            return
        self.spool_bytes[segment.egress_name] -= segment.size
        segment.egress_name = new_egress
        self.spool_bytes[new_egress] += segment.size
        # Physical relocation is unnecessary: the sender reads by absolute
        # path, and rebind must not touch frame bodies.

    # -- reads ---------------------------------------------------------------------
    async def read_frame(self, ref: FrameRef, egress_name: str) -> bytes:
        """Read one inner frame body back from its segment (bounded RAM)."""
        gate = self._read_gates[egress_name]
        if not gate.is_set():
            self.read_waiters[egress_name] += 1
            try:
                await gate.wait()
            finally:
                self.read_waiters[egress_name] -= 1
        self._reserve_ram(ref.length)
        self._read_buffer_bytes += ref.length
        try:
            return await asyncio.to_thread(self._read_frame_sync, ref)
        finally:
            self._read_buffer_bytes -= ref.length
            self._release_ram(ref.length)

    def _read_frame_sync(self, ref: FrameRef) -> bytes:
        segment = self._segments.get(ref.segment_id)
        if segment is None:
            raise SpoolError(f"segment {ref.segment_id} vanished before read")
        with open(segment.path, "rb") as fh:
            fh.seek(ref.offset)
            data = fh.read(ref.length)
        if len(data) != ref.length:
            raise SpoolError(
                f"short read in segment {ref.segment_id}: wanted {ref.length}, got {len(data)}"
            )
        return data

    # -- teardown of consumed frames -----------------------------------------------
    def release_ref(self, ref: FrameRef) -> None:
        """Drop one reference; unlink the segment file at the last reference."""
        segment = self._segments.get(ref.segment_id)
        if segment is None:
            return
        segment.refs -= 1
        if segment.refs <= 0:
            self.spool_bytes[segment.egress_name] -= segment.size
            assert self.spool_bytes[segment.egress_name] >= 0
            self._safe_unlink(segment.path)
            del self._segments[ref.segment_id]

    def release_ref_bulk(self, refs: List[FrameRef]) -> None:
        """Release every ref of a batch (one segment) without repeated unlinks."""
        if not refs:
            return
        seg_id = refs[0].segment_id
        segment = self._segments.get(seg_id)
        if segment is None:
            return
        segment.refs -= len(refs)
        if segment.refs <= 0:
            self.spool_bytes[segment.egress_name] -= segment.size
            assert self.spool_bytes[segment.egress_name] >= 0
            self._safe_unlink(segment.path)
            del self._segments[seg_id]

    @staticmethod
    def _safe_unlink(path: str) -> None:
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass
        except OSError:
            pass
