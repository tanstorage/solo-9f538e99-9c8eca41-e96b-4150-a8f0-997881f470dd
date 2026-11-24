"""Dual-egress VXLAN forwarding core with a spill-to-disk pending queue.

Design notes
------------
* Each egress keeps *per-destination* queues keyed by ``(vni, dst_mac)`` plus
  a round-robin list of the destinations that currently hold frames. A queue
  is a :class:`QueueState` holding only lightweight :class:`FrameRef`
  metadata; frame **bodies live in segment files on the local temp disk**
  (see :mod:`app.spool`).
* Rebinding moves the destination's :class:`QueueState` wholesale, O(1) in
  the number of frames. Frame bodies are never read or copied for a rebind:
  the spool segment keeps its absolute path and only its byte accounting is
  re-attributed to the new egress.
* One shared :class:`asyncio.Lock` serializes enqueue / dequeue / rebind.
* Each egress has its own sender task. A frame is read back from disk
  *outside* the lock, so one egress waiting on disk never blocks the other:
  already-prepared frames of the other egress keep going out over UDP.
* A frame leaves via the egress it is bound to **at send time**. If the
  destination is rebound while the frame body is being read, the read result
  is handed to the new egress's UDP transport. Ordering is still strict:
  while a destination has a frame in flight, its queue is marked and the new
  owner drains that in-flight frame before touching the rest, so every
  frame of the destination is sent exactly once, in enqueue order.
* A failed batch write rejects the whole batch: nothing is committed to a
  queue, the partial segment is removed, and neither frame-count capacity
  nor the destination's automatic sequence counter is consumed.
"""
from __future__ import annotations

import asyncio
import contextlib
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Deque, Dict, List, Optional, Tuple

from .config import Settings
from .spool import FrameRef, SpoolError, SpoolMemoryError, SpoolStore
from .vxlan import build_vxlan_packet, normalize_mac

Key = Tuple[int, str]  # (vni, dst_mac)

EGRESS_NAMES = ("A", "B")


class QueueFullError(Exception):
    """Egress cannot accept the batch (startup-configured capacity reached)."""


class RebindCapacityError(Exception):
    """Target egress cannot hold all pending frames of the destination."""


class UnknownBindingError(Exception):
    """No binding exists for (vni, dst_mac)."""


class SpoolWriteError(Exception):
    """The spool disk rejected the batch; the batch occupies no capacity."""


@dataclass
class Inflight:
    """A frame whose body has been dequeued and is being read from disk."""

    ref: FrameRef
    task: "asyncio.Task[bytes]"
    read_egress: str  # egress whose task started the read


@dataclass
class QueueState:
    """Per-destination queue on one egress: metadata only, bodies on disk."""

    key: Key
    entries: Deque[FrameRef] = field(default_factory=deque)
    # Frames dequeued for sending but not yet sent (disk read in progress).
    inflight: Optional[Inflight] = None
    # Frame-count slots reserved by batches still being written to disk.
    reservations: int = 0

    @property
    def held(self) -> int:
        """Frames occupying egress capacity: queued, in flight or reserved."""
        return len(self.entries) + (1 if self.inflight is not None else 0) + self.reservations


class Egress:
    """One tunnel egress: per-destination metadata queues plus a UDP sender."""

    def __init__(
        self,
        name: str,
        capacity: int,
        send_interval: float,
        forwarder: "Forwarder",
    ) -> None:
        self.name = name
        self.capacity = capacity
        self.send_interval = send_interval
        self.fwd = forwarder
        self.queues: Dict[Key, QueueState] = {}
        self.active: Deque[Key] = deque()  # destinations to visit, round-robin
        self.count = 0  # held frame slots (entries + inflight + reservations)
        self.paused = False
        self.sent = 0
        self.read_errors = 0
        self.target: Optional[Tuple[str, int]] = None
        # Created in start(), inside the running event loop.
        self._nonempty: Optional[asyncio.Event] = None
        self._resumed: Optional[asyncio.Event] = None
        self._task: "Optional[asyncio.Task[None]]" = None
        self._transport: Optional[asyncio.DatagramTransport] = None

    @property
    def lock(self) -> asyncio.Lock:
        return self.fwd.lock

    @property
    def spool(self) -> SpoolStore:
        return self.fwd.spool

    async def start(self) -> None:
        self._nonempty = asyncio.Event()
        self._resumed = asyncio.Event()
        self._resumed.set()
        loop = asyncio.get_running_loop()
        self._transport, _ = await loop.create_datagram_endpoint(
            asyncio.DatagramProtocol, remote_addr=self.target
        )
        self._task = asyncio.create_task(self._sender_loop(), name=f"egress-{self.name}")

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None
        if self._transport is not None:
            self._transport.close()
            self._transport = None

    # -- pause / resume -----------------------------------------------------
    def pause(self) -> None:
        self.paused = True
        assert self._resumed is not None
        self._resumed.clear()

    def resume(self) -> None:
        self.paused = False
        assert self._resumed is not None
        self._resumed.set()

    def signal_nonempty(self) -> None:
        assert self._nonempty is not None
        self._nonempty.set()

    def maybe_clear_nonempty(self) -> None:
        assert self._nonempty is not None
        if self.count == 0:
            self._nonempty.clear()

    # -- sender ---------------------------------------------------------------
    async def _sender_loop(self) -> None:
        assert self._resumed is not None and self._nonempty is not None
        while True:
            await self._resumed.wait()
            await self._nonempty.wait()
            async with self.lock:
                if self.paused:
                    continue
                action = self._plan_next_locked()
            if action is None:
                continue
            kind, payload = action
            if kind == "sleep":
                # All work here is blocked elsewhere (in-flight reads or
                # uncommitted batches): wake again shortly without busy-looping.
                await asyncio.sleep(0.005)
                continue
            if kind == "inflight_ready":
                inflight, qs, owner_name = payload
                await self._send_inflight(inflight, qs, owner_name)
                continue
            # kind == "start_read"
            ref, qs = payload
            await self._start_read_and_send(ref, qs)

    def _plan_next_locked(self) -> Optional[Tuple[str, object]]:
        """Decide the next action while holding the shared lock.

        A destination whose disk read is still in flight is rotated to the
        back of the round-robin list instead of blocking the whole egress:
        other destinations' ready frames keep going out while this one
        waits. Its own queued frames stay behind the in-flight one, so its
        enqueue order is still strict.
        """
        scanned = 0
        n_active = len(self.active)
        while self.active:
            key = self.active[0]
            qs = self.queues.get(key)
            if qs is None:
                # Stale entry left by a rebind: drop lazily, O(1).
                self.active.popleft()
                n_active -= 1
                continue
            if qs.inflight is not None:
                inflight = qs.inflight
                if inflight.task.done():
                    return ("inflight_ready", (inflight, qs, self.name))
                # Read still in flight (possibly owned by the old egress):
                # let other destinations take their turn first.
                self.active.rotate(-1)
                scanned += 1
                if scanned >= n_active:
                    # Every destination is waiting on disk or an uncommitted
                    # batch: nothing else to do right now.
                    return ("sleep", None)
                continue
            if qs.entries:
                ref = qs.entries.popleft()
                task = asyncio.create_task(self.spool.read_frame(ref, self.name))
                qs.inflight = Inflight(ref=ref, task=task, read_egress=self.name)
                return ("start_read", (ref, qs))
            if qs.reservations:
                # Batch still being written: rotate past it rather than
                # pinning the whole egress on this destination.
                self.active.rotate(-1)
                scanned += 1
                if scanned >= n_active:
                    return ("sleep", None)
                continue
            # Empty state with no reservations: the queue should have been
            # removed; clean up defensively.
            self.active.popleft()
            n_active -= 1
        self.maybe_clear_nonempty()
        return None

    async def _start_read_and_send(self, ref: FrameRef, qs: QueueState) -> None:
        """Await the disk read we just started, then send via the current owner."""
        try:
            inner = await qs.inflight.task
        except (SpoolError, SpoolMemoryError) as exc:
            await self._abort_inflight(qs, f"spool read failed: {exc}")
            return
        await self._deliver(qs, inner)

    async def _send_inflight(self, inflight: Inflight, qs: QueueState, owner_name: str) -> None:
        """A previously started read finished; send via the current owner."""
        try:
            inner = await inflight.task
        except (SpoolError, SpoolMemoryError) as exc:
            await self._abort_inflight(qs, f"spool read failed: {exc}")
            return
        await self._deliver(qs, inner)

    async def _abort_inflight(self, qs: QueueState, reason: str) -> None:
        """A disk read failed: drop the frame, release its slot and continue."""
        async with self.lock:
            inflight = qs.inflight
            if inflight is None:
                return
            ref = inflight.ref
            qs.inflight = None
            owner = self.fwd.egress_owner_of(qs.key)
            if owner is not None:
                owner.count -= 1
                owner.read_errors += 1
                owner.maybe_clear_nonempty()
                owner.signal_nonempty()
            self.spool.release_ref(ref)
        # The frame cannot be re-sent safely without breaking once-only
        # semantics; it is counted as a read error and skipped.

    async def _deliver(self, qs: QueueState, inner: bytes) -> None:
        """Send one read frame through the egress bound at *send* time."""
        async with self.lock:
            inflight = qs.inflight
            if inflight is None:
                return  # superseded (defensive; abort path owns this state)
            ref = inflight.ref
            owner = self.fwd.egress_owner_of(qs.key)
            if owner is None:
                # Destination vanished (should not happen while frames exist);
                # release and drop.
                qs.inflight = None
                self.spool.release_ref(ref)
                return
            packet = build_vxlan_packet(ref.vni, inner)
            # sendto() is synchronous: no other coroutine runs between the
            # owner lookup and the send, so a rebind never straddles a
            # half-sent frame. The body is dropped right after.
            assert owner._transport is not None
            owner._transport.sendto(packet)
            owner.sent += 1
            owner.count -= 1
            # Round-robin bookkeeping. The key may have been rotated away from
            # the front (other destinations took turns while this frame was
            # being read), so mutate the active list by key, not by position.
            if qs.entries:
                # Move this destination to the back only if it is currently at
                # the front; otherwise leave its rotated position untouched.
                if owner.active and owner.active[0] == qs.key:
                    owner.active.rotate(-1)
            elif qs.reservations:
                pass  # keep the key; the batch commit will fill its queue
            else:
                owner.queues.pop(qs.key, None)
                try:
                    owner.active.remove(qs.key)
                except ValueError:
                    pass
            qs.inflight = None
            owner.maybe_clear_nonempty()
            owner.signal_nonempty()
            self.spool.release_ref(ref)
            interval = owner.send_interval
        del inner
        if interval:
            await asyncio.sleep(interval)

    # -- introspection --------------------------------------------------------
    def snapshot(self) -> dict:
        return {
            "name": self.name,
            "capacity": self.capacity,
            "pending": self.count,
            "queued_frames": sum(len(q.entries) for q in self.queues.values()),
            "inflight_frames": sum(1 for q in self.queues.values() if q.inflight is not None),
            "reserved_frames": sum(q.reservations for q in self.queues.values()),
            "paused": self.paused,
            "sent": self.sent,
            "read_errors": self.read_errors,
            "target": f"{self.target[0]}:{self.target[1]}" if self.target else None,
            "memory": self._memory_snapshot(),
            "spool_committed_bytes": self.spool.spool_bytes[self.name],
            "destinations": [
                {
                    "vni": key[0],
                    "dst_mac": key[1],
                    "queued": len(q.entries),
                    "inflight": 1 if q.inflight is not None else 0,
                    "reserved": q.reservations,
                }
                for key, q in sorted(self.queues.items())
            ],
        }

    def _memory_snapshot(self) -> dict:
        mem = self.spool.memory_snapshot()
        # Read buffers are attributed to the egress whose task is reading.
        read_here = sum(
            q.inflight.ref.length
            for q in self.queues.values()
            if q.inflight is not None and q.inflight.read_egress == self.name
        )
        return {
            "budget_bytes": mem["budget_bytes"],
            "pending_body_bytes": mem["pending_body_bytes"],
            "read_buffer_bytes": read_here,
            "write_buffer_bytes_shared": mem["write_buffer_bytes"],
            "egress_total_bytes": read_here + mem["pending_body_bytes"],
            "global_used_bytes": mem["used_bytes"],
        }


class _ReceiverProtocol(asyncio.DatagramProtocol):
    def __init__(self, receiver: "Receiver") -> None:
        self.receiver = receiver

    def datagram_received(self, data: bytes, addr) -> None:  # noqa: ANN001
        self.receiver.on_datagram(data, addr)


class Receiver:
    """Local UDP endpoint that decapsulates VXLAN frames and records them."""

    def __init__(self, name: str, host: str, port: int, buffer_size: int) -> None:
        self.name = name
        self.host = host
        self.port = port
        self.frames: Deque[dict] = deque(maxlen=buffer_size)
        self.total = 0
        self.errors = 0
        self._transport: Optional[asyncio.DatagramTransport] = None

    async def start(self) -> None:
        loop = asyncio.get_running_loop()
        self._transport, _ = await loop.create_datagram_endpoint(
            lambda: _ReceiverProtocol(self), local_addr=(self.host, self.port)
        )
        # Resolve the real port (relevant when configured port is 0).
        self.port = self._transport.get_extra_info("sockname")[1]

    async def stop(self) -> None:
        if self._transport is not None:
            self._transport.close()
            self._transport = None

    def on_datagram(self, data: bytes, addr) -> None:  # noqa: ANN001
        self.total += 1
        record: dict = {
            "index": self.total,
            "receiver": self.name,
            "from": f"{addr[0]}:{addr[1]}",
            "received_at": time.time(),
        }
        try:
            from .vxlan import (
                parse_ethernet_frame,
                parse_test_payload,
                parse_vxlan_packet,
            )

            vni, inner = parse_vxlan_packet(data)
            dst, src, ethertype, payload = parse_ethernet_frame(inner)
            seq, text = parse_test_payload(payload)
            record.update(
                vni=vni,
                dst_mac=dst,
                src_mac=src,
                ethertype=f"0x{ethertype:04x}",
                seq=seq,
                payload=text,
            )
        except ValueError as exc:
            self.errors += 1
            record.update(error=str(exc), raw=data.hex())
        self.frames.append(record)

    def reset(self) -> None:
        self.frames.clear()
        self.total = 0
        self.errors = 0

    def snapshot(self, limit: int = 100) -> dict:
        frames = list(self.frames)[-limit:]
        return {
            "name": self.name,
            "listen": f"{self.host}:{self.port}",
            "total_received": self.total,
            "decode_errors": self.errors,
            "buffered": len(self.frames),
            "frames": frames,
        }


class Forwarder:
    """Binding table plus two egresses, two receivers and one spool store."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self._lock: Optional[asyncio.Lock] = None
        self.spool = SpoolStore(
            settings.spool_dir,
            settings.egress_a_capacity + settings.egress_b_capacity,
        )
        self.egresses: Dict[str, Egress] = {
            "A": Egress("A", settings.egress_a_capacity, settings.send_interval, self),
            "B": Egress("B", settings.egress_b_capacity, settings.send_interval, self),
        }
        self.receivers: Dict[str, Receiver] = {
            "A": Receiver("A", settings.receiver_host, settings.receiver_a_port, settings.received_buffer),
            "B": Receiver("B", settings.receiver_host, settings.receiver_b_port, settings.received_buffer),
        }
        self.bindings: Dict[Key, str] = {}
        self._next_seq: Dict[Key, int] = {}
        # Per-destination injection serialization: batches for the same
        # destination write and commit strictly in call order, which keeps
        # their frames in enqueue order. Different destinations still spill
        # concurrently, so the other egress never waits on this one's disk.
        self._inject_locks: Dict[Key, asyncio.Lock] = {}

    def _inject_lock(self, key: Key) -> asyncio.Lock:
        lock = self._inject_locks.get(key)
        if lock is None:
            lock = asyncio.Lock()
            self._inject_locks[key] = lock
        return lock

    @property
    def lock(self) -> asyncio.Lock:
        assert self._lock is not None
        return self._lock

    async def start(self) -> None:
        self._lock = asyncio.Lock()
        await self.spool.start()
        for receiver in self.receivers.values():
            await receiver.start()
        # Local drill: egress A tunnels to receiver A, egress B to receiver B.
        for name, egress in self.egresses.items():
            egress.target = (self.settings.send_host, self.receivers[name].port)
        for egress in self.egresses.values():
            await egress.start()

    async def stop(self) -> None:
        for egress in self.egresses.values():
            await egress.stop()
        for receiver in self.receivers.values():
            await receiver.stop()
        await self.spool.stop()

    def egress_owner_of(self, key: Key) -> Optional[Egress]:
        name = self.bindings.get(key)
        return self.egresses[name] if name is not None else None

    # -- binding / rebinding -------------------------------------------------
    async def bind(self, vni: int, dst_mac: str, egress_name: str) -> dict:
        """Bind (vni, dst_mac) to an egress, or rebind it, moving its backlog.

        The move is O(1) and never touches frame bodies on the spool disk:
        only the queue object and the segments' byte accounting move. If the
        target egress cannot hold every held frame (queued, in-flight or
        reserved) of the destination, RebindCapacityError is raised and
        nothing changes.
        """
        mac = normalize_mac(dst_mac)
        key = (vni, mac)
        async with self.lock:
            target = self.egresses[egress_name]
            current = self.bindings.get(key)
            if current == egress_name:
                return self._bind_result(key, mac, egress_name, current, False, 0, target)
            moved = 0
            if current is not None:
                source = self.egresses[current]
                qs = source.queues.get(key)
                n = qs.held if qs is not None else 0
                if target.count + n > target.capacity:
                    raise RebindCapacityError(
                        f"egress {egress_name} cannot hold {n} pending frame(s) of "
                        f"(vni={vni}, mac={mac}): free capacity "
                        f"{target.capacity - target.count}; "
                        f"binding and both queues left unchanged"
                    )
                if qs is not None:
                    # O(1) move of the whole destination state; other
                    # destinations' backlogs are never scanned. The stale key
                    # in source.active is dropped lazily by its sender.
                    del source.queues[key]
                    source.count -= n
                    source.maybe_clear_nonempty()
                    existing = target.queues.get(key)
                    if existing is None:
                        target.queues[key] = qs
                        target.active.append(key)
                    else:
                        existing.entries.extend(qs.entries)
                        existing.reservations += qs.reservations
                        if existing.inflight is None and qs.inflight is not None:
                            existing.inflight = qs.inflight
                    target.count += n
                    target.signal_nonempty()
                    # Re-attribute every backing segment's bytes. No body I/O.
                    for ref in qs.entries:
                        self.spool.reattribute_segment(ref.segment_id, egress_name)
                    if qs.inflight is not None:
                        self.spool.reattribute_segment(qs.inflight.ref.segment_id, egress_name)
                    moved = n
            self.bindings[key] = egress_name
            return self._bind_result(key, mac, egress_name, current, True, moved, target)

    @staticmethod
    def _bind_result(
        key: Key, mac: str, egress_name: str, previous: Optional[str],
        changed: bool, moved: int, target: Egress,
    ) -> dict:
        return {
            "vni": key[0],
            "dst_mac": mac,
            "egress": egress_name,
            "previous_egress": previous,
            "changed": changed,
            "moved_pending": moved,
            "target_pending": target.count,
            "target_capacity": target.capacity,
        }

    # -- injection -------------------------------------------------------------
    async def inject(
        self,
        vni: int,
        dst_mac: str,
        src_mac: str,
        count: int,
        seq_start: Optional[int],
        text: str,
    ) -> dict:
        """Enqueue ``count`` numbered test frames for (vni, dst_mac).

        The batch is atomic at every stage:

        * frame-count capacity and the destination's sequence range are
          reserved first;
        * the batch is streamed to one spool segment outside the lock;
        * on success the frame refs are committed to the queue;
        * on any disk failure the partial segment is removed and every
          reservation (capacity + sequence numbers) is rolled back, so the
          failed batch consumes neither queue capacity nor auto sequence ids.
        """
        mac = normalize_mac(dst_mac)
        src = normalize_mac(src_mac)
        key = (vni, mac)
        # Serialize whole batches of one destination so their spill writes
        # and queue commits happen in call (enqueue) order. Batches of other
        # destinations -- and the other egress entirely -- proceed in parallel.
        async with self._inject_lock(key):
            return await self._inject_locked(
                key, vni, mac, src, count, seq_start, text
            )

    async def _inject_locked(
        self,
        key: Key,
        vni: int,
        mac: str,
        src: str,
        count: int,
        seq_start: Optional[int],
        text: str,
    ) -> dict:
        # Phase 1: reserve capacity and sequence numbers under the lock.
        async with self.lock:
            egress_name = self.bindings.get(key)
            if egress_name is None:
                raise UnknownBindingError(
                    f"no binding for (vni={vni}, mac={mac}); "
                    f"create one via POST /api/bindings"
                )
            egress = self.egresses[egress_name]
            if egress.count + count > egress.capacity:
                raise QueueFullError(
                    f"egress {egress_name} full: pending {egress.count}/"
                    f"{egress.capacity}, refused {count} frame(s)"
                )
            start = seq_start if seq_start is not None else self._next_seq.get(key, 1)
            seqs = [start + i for i in range(count)]
            if seq_start is None:
                self._next_seq[key] = start + count
            qs = egress.queues.get(key)
            if qs is None:
                qs = QueueState(key=key)
                egress.queues[key] = qs
                egress.active.append(key)
            qs.reservations += count
            egress.count += count
            egress.signal_nonempty()
            rollback_auto = seq_start is None

        # Phase 2: stream to disk outside the lock. The other egress, and
        # even this egress's other destinations, keep sending meanwhile.
        enqueued_at = time.time()
        try:
            refs = await self.spool.write_batch(
                egress_name, vni, mac, src, seqs, text, enqueued_at
            )
        except SpoolError as exc:
            await self._rollback_injection(key, egress_name, count, start, rollback_auto)
            raise SpoolWriteError(str(exc)) from exc

        # Phase 3: commit the refs under the lock, against the current owner.
        # The reserved slots travel with the queue across any rebind that may
        # have happened during the disk write, so counts are never adjusted
        # twice: here we only convert reservations into queued frame refs.
        async with self.lock:
            owner = self.egress_owner_of(key)
            if owner is None:
                # Binding deleted concurrently (not exposed by the API today,
                # but keep the invariant): release everything cleanly.
                self.spool.release_ref_bulk(refs)
                egress.count -= count
                qs_local = egress.queues.get(key)
                if qs_local is not None:
                    qs_local.reservations -= count
                    if qs_local.held == 0:
                        egress.queues.pop(key, None)
                        try:
                            egress.active.remove(key)
                        except ValueError:
                            pass
                if rollback_auto:
                    self._next_seq[key] = start
                raise SpoolWriteError("binding vanished while the batch was being written")
            owner_qs = owner.queues.get(key)
            if owner_qs is None:  # pragma: no cover - defensive
                owner_qs = QueueState(key=key)
                owner.queues[key] = owner_qs
                owner.active.append(key)
            owner_qs.reservations -= count
            owner_qs.entries.extend(refs)
            if owner is not egress:
                # The destination rebounded while the batch was being written:
                # the reservation (and its capacity slots) already moved with
                # the queue; only the segment accounting follows the refs.
                for ref in refs:
                    self.spool.reattribute_segment(ref.segment_id, owner.name)
            owner.signal_nonempty()
            pending = owner.count
            capacity = owner.capacity
            owner_name = owner.name
        return {
            "vni": vni,
            "dst_mac": mac,
            "egress": owner_name,
            "enqueued": count,
            "seq_start": start,
            "seq_end": start + count - 1,
            "egress_pending": pending,
            "egress_capacity": capacity,
            "spool": "disk",
        }

    async def _rollback_injection(
        self, key: Key, egress_name: str, count: int, start: int, rollback_auto: bool
    ) -> None:
        async with self.lock:
            # A rebind may have moved the reserved queue while the write was
            # failing; settle against whichever egress holds it now.
            current_owner_name = self.bindings.get(key)
            holder = self.egresses.get(current_owner_name or egress_name)
            qs = holder.queues.get(key) if holder is not None else None
            if qs is not None:
                qs.reservations -= count
                if qs.held == 0:
                    holder.queues.pop(key, None)
                    try:
                        holder.active.remove(key)
                    except ValueError:
                        pass
            if holder is not None:
                holder.count -= count
                holder.maybe_clear_nonempty()
            # Failed batches do not consume automatic sequence numbers.
            if rollback_auto:
                current = self._next_seq.get(key)
                if current is not None and current == start + count:
                    self._next_seq[key] = start
                elif current is not None and current == start:
                    del self._next_seq[key]

    # -- pause / resume ----------------------------------------------------------
    def pause(self, name: str) -> dict:
        self.egresses[name].pause()
        return self.egresses[name].snapshot()

    def resume(self, name: str) -> dict:
        self.egresses[name].resume()
        return self.egresses[name].snapshot()

    # -- introspection -------------------------------------------------------------
    def bindings_snapshot(self) -> List[dict]:
        return [
            {"vni": key[0], "dst_mac": key[1], "egress": egress_name}
            for key, egress_name in sorted(self.bindings.items())
        ]

    async def snapshot(self) -> dict:
        disk_actual = await self.spool.scan_disk_bytes()
        return {
            "egresses": [e.snapshot() for e in self.egresses.values()],
            "receivers": [
                {k: v for k, v in r.snapshot(0).items() if k != "frames"}
                for r in self.receivers.values()
            ],
            "bindings": self.bindings_snapshot(),
            "spool": {**self.spool.disk_snapshot(), "actual_disk_bytes": disk_actual},
            "memory": self.spool.memory_snapshot(),
        }
