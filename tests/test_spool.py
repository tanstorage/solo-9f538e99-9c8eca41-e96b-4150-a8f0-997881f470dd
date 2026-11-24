"""Tests for the spill-to-disk pending queue.

Covers the new requirements on top of the original drill:

* frames accepted while an egress is paused (full-load backlog) land on the
  local temp-disk spool, not in RAM;
* rebinding while a frame body is being read from disk: the frame still
  leaves via the egress bound at *send time*, in enqueue order;
* while one egress waits on disk, the other egress keeps sending over UDP;
* a spool write failure rejects the whole batch: no queue capacity, no
  automatic sequence number and no temp file is consumed, and the batch can
  be re-injected unchanged;
* RAM stays within the 2 MiB budget and total temp-file size stays within
  ``(cap_A + cap_B) * MAX_INNER_FRAME_LEN + 2 MiB``.
"""
from __future__ import annotations

import asyncio
import time

from fastapi.testclient import TestClient

from app.config import Settings
from app.forwarder import Forwarder
from app.main import create_app
from app.spool import MEMORY_BUDGET
from app.vxlan import MAX_INNER_FRAME_LEN

MAC1 = "00:00:00:00:00:11"
MAC2 = "00:00:00:00:00:22"
MAC5 = "00:00:00:00:00:55"


def make_settings(tmp_path, **overrides) -> Settings:
    base = dict(
        receiver_host="127.0.0.1",
        receiver_a_port=0,
        receiver_b_port=0,
        egress_a_capacity=10,
        egress_b_capacity=10,
        send_interval=0.0,
        spool_dir=str(tmp_path / "spool"),
    )
    base.update(overrides)
    return Settings(**base)


def wait_until(predicate, timeout=5.0, interval=0.01) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return False


def received(client: TestClient, name: str) -> dict:
    return client.get(f"/api/receivers/{name}/frames", params={"limit": 5000}).json()


def egress_state(client: TestClient, name: str) -> dict:
    data = client.get("/api/egresses").json()["egresses"]
    return next(e for e in data if e["name"] == name)


def spool_state(client: TestClient) -> dict:
    return client.get("/api/spool").json()


# --------------------------------------------------------------------------
# Basic spill path: paused egress accepts up to capacity, bodies on disk
# --------------------------------------------------------------------------

def test_paused_egress_spills_bodies_to_temp_disk(tmp_path):
    with TestClient(create_app(make_settings(tmp_path))) as c:
        c.post("/api/bindings", json={"vni": 100, "dst_mac": MAC1, "egress": "A"})
        c.post("/api/egresses/A/pause")
        r = c.post("/api/frames", json={"vni": 100, "dst_mac": MAC1, "count": 10})
        assert r.status_code == 200
        body = r.json()
        assert body["enqueued"] == 10 and body["spool"] == "disk"

        # Pending bodies are not held in RAM...
        st = egress_state(c, "A")
        assert st["pending"] == 10
        assert st["memory"]["pending_body_bytes"] == 0
        # ...but segment files exist on the temp disk and hold all frames.
        sp = spool_state(c)
        assert sp["disk"]["actual_disk_bytes"] > 0
        assert sp["disk"]["committed_bytes_total"] == sp["disk"]["actual_disk_bytes"]
        files = list((tmp_path / "spool").rglob("*.log"))
        assert files and sum(f.stat().st_size for f in files) == sp["disk"]["actual_disk_bytes"]

        c.post("/api/egresses/A/resume")
        assert wait_until(lambda: received(c, "A")["total_received"] == 10)
        assert [f["seq"] for f in received(c, "A")["frames"]] == list(range(1, 11))
        # Segment files are unlinked once every frame has been sent.
        assert wait_until(lambda: spool_state(c)["disk"]["actual_disk_bytes"] == 0)
        assert not list((tmp_path / "spool").rglob("*.log"))


def test_disk_quota_equals_capacity_sum_times_max_frame_plus_budget(tmp_path):
    settings = make_settings(tmp_path, egress_a_capacity=7, egress_b_capacity=4)
    with TestClient(create_app(settings)) as c:
        sp = spool_state(c)
        assert sp["disk"]["quota_bytes"] == (7 + 4) * MAX_INNER_FRAME_LEN + MEMORY_BUDGET


def test_temp_files_never_exceed_the_design_quota(tmp_path):
    settings = make_settings(
        tmp_path, egress_a_capacity=40, egress_b_capacity=30, send_interval=0.002
    )
    with TestClient(create_app(settings)) as c:
        c.post("/api/bindings", json={"vni": 1, "dst_mac": MAC1, "egress": "A"})
        c.post("/api/bindings", json={"vni": 1, "dst_mac": MAC2, "egress": "B"})
        c.post("/api/egresses/A/pause")
        c.post("/api/egresses/B/pause")
        # Fill both egresses to their frame limits.
        assert c.post("/api/frames", json={"vni": 1, "dst_mac": MAC1, "count": 40}).status_code == 200
        assert c.post("/api/frames", json={"vni": 1, "dst_mac": MAC2, "count": 30}).status_code == 200
        sp = spool_state(c)
        quota = sp["disk"]["quota_bytes"]
        assert sp["disk"]["actual_disk_bytes"] <= quota
        assert sp["disk"]["committed_bytes_total"] <= (40 + 30) * MAX_INNER_FRAME_LEN
        # No .part leftovers once both batches committed.
        assert not list((tmp_path / "spool").rglob("*.part"))
        c.post("/api/egresses/A/resume")
        c.post("/api/egresses/B/resume")
        assert wait_until(
            lambda: received(c, "A")["total_received"] + received(c, "B")["total_received"] == 70
        )


# --------------------------------------------------------------------------
# Rebind while a frame body is being read from disk
# --------------------------------------------------------------------------

def test_rebind_during_disk_read_frame_uses_egress_bound_at_send_time(tmp_path):
    settings = make_settings(tmp_path, egress_a_capacity=10, egress_b_capacity=10)
    with TestClient(create_app(settings)) as c:
        c.post("/api/bindings", json={"vni": 100, "dst_mac": MAC1, "egress": "A"})
        c.post("/api/egresses/A/pause")
        assert c.post("/api/frames", json={"vni": 100, "dst_mac": MAC1, "count": 6}).status_code == 200

        # Freeze A's spool reads, then resume A: its sender dequeues frame 1
        # and blocks inside the disk read, holding an in-flight reference.
        c.post("/api/debug/read-gate/block", params={"name": "A"})
        c.post("/api/egresses/A/resume")
        assert wait_until(
            lambda: egress_state(c, "A")["inflight_frames"] == 1
            and c.app.state.forwarder.spool.read_waiters["A"] == 1
        )

        # Rebind while the read is in progress. The rebind does no body I/O.
        r = c.post("/api/bindings", json={"vni": 100, "dst_mac": MAC1, "egress": "B"})
        assert r.status_code == 200 and r.json()["moved_pending"] == 6
        assert egress_state(c, "A")["pending"] == 0
        b_state = egress_state(c, "B")
        assert b_state["pending"] == 6 and b_state["inflight_frames"] == 1

        # Release the read: the in-flight frame and the remaining five all
        # leave via B (the egress bound at send time), in enqueue order.
        c.post("/api/debug/read-gate/unblock", params={"name": "A"})
        assert wait_until(lambda: received(c, "B")["total_received"] == 6)
        assert [f["seq"] for f in received(c, "B")["frames"]] == [1, 2, 3, 4, 5, 6]
        time.sleep(0.2)
        assert received(c, "A")["total_received"] == 0


def test_one_egress_waiting_on_disk_does_not_block_the_other(tmp_path):
    settings = make_settings(
        tmp_path, egress_a_capacity=20, egress_b_capacity=20, send_interval=0.0
    )
    with TestClient(create_app(settings)) as c:
        c.post("/api/bindings", json={"vni": 1, "dst_mac": MAC1, "egress": "A"})
        c.post("/api/bindings", json={"vni": 1, "dst_mac": MAC2, "egress": "B"})
        c.post("/api/egresses/A/pause")
        c.post("/api/frames", json={"vni": 1, "dst_mac": MAC1, "count": 5})
        c.post("/api/frames", json={"vni": 1, "dst_mac": MAC2, "count": 4})
        # B drains its own backlog while A is merely paused.
        assert wait_until(lambda: received(c, "B")["total_received"] == 4)

        # Now block A's reads and resume A: A gets stuck in a disk read...
        c.post("/api/debug/read-gate/block", params={"name": "A"})
        c.post("/api/egresses/A/resume")
        assert wait_until(lambda: c.app.state.forwarder.spool.read_waiters["A"] == 1)
        # ...new frames for B (a different egress with its own sender and its
        # own read gate) still go out even though A's task is blocked.
        assert c.post("/api/frames", json={"vni": 1, "dst_mac": MAC2, "count": 3}).status_code == 200
        assert wait_until(lambda: received(c, "B")["total_received"] == 7)
        assert received(c, "A")["total_received"] == 0

        c.post("/api/debug/read-gate/unblock", params={"name": "A"})
        assert wait_until(lambda: received(c, "A")["total_received"] == 5)
        assert [f["seq"] for f in received(c, "A")["frames"]] == [1, 2, 3, 4, 5]


# --------------------------------------------------------------------------
# Spool write failure: whole batch refused, no capacity/seq consumed, retry
# --------------------------------------------------------------------------

def test_spool_write_failure_refuses_batch_and_reinject_works(tmp_path):
    with TestClient(create_app(make_settings(tmp_path))) as c:
        c.post("/api/bindings", json={"vni": 100, "dst_mac": MAC1, "egress": "A"})
        # First batch lands normally and establishes seq 1..3.
        assert c.post("/api/frames", json={"vni": 100, "dst_mac": MAC1, "count": 3}).status_code == 200
        assert wait_until(lambda: received(c, "A")["total_received"] == 3)

        # Arm the write fault: the next batch must be refused wholesale.
        assert c.post("/api/debug/spool-fault", params={"enabled": True}).status_code == 200
        r = c.post("/api/frames", json={"vni": 100, "dst_mac": MAC1, "count": 4})
        assert r.status_code == 507
        assert "batch refused atomically" in r.json()["detail"]
        c.post("/api/debug/spool-fault", params={"enabled": False})

        # The failed batch occupies no capacity...
        assert egress_state(c, "A")["pending"] == 0
        # ...left no temp file behind (no .part, no committed segment)...
        sp = spool_state(c)
        assert sp["disk"]["actual_disk_bytes"] == 0
        assert not list((tmp_path / "spool").rglob("*.part"))
        # ...and consumed no automatic sequence numbers: the retry reuses 4..7.
        r = c.post("/api/frames", json={"vni": 100, "dst_mac": MAC1, "count": 4})
        assert r.status_code == 200
        assert (r.json()["seq_start"], r.json()["seq_end"]) == (4, 7)
        assert wait_until(lambda: received(c, "A")["total_received"] == 7)
        assert [f["seq"] for f in received(c, "A")["frames"]] == [1, 2, 3, 4, 5, 6, 7]
        assert wait_until(lambda: spool_state(c)["disk"]["actual_disk_bytes"] == 0)


def test_failed_write_does_not_consume_capacity_when_paused(tmp_path):
    settings = make_settings(tmp_path, egress_a_capacity=5)
    with TestClient(create_app(settings)) as c:
        c.post("/api/egresses/A/pause")
        c.post("/api/bindings", json={"vni": 100, "dst_mac": MAC1, "egress": "A"})
        assert c.post("/api/frames", json={"vni": 100, "dst_mac": MAC1, "count": 3}).status_code == 200
        assert egress_state(c, "A")["pending"] == 3

        c.post("/api/debug/spool-fault", params={"enabled": True})
        # 2 slots are free, so the batch passes the capacity check and then
        # fails on disk: the reservation must be rolled back to 3/5 again.
        r = c.post("/api/frames", json={"vni": 100, "dst_mac": MAC1, "count": 2})
        assert r.status_code == 507
        assert egress_state(c, "A")["pending"] == 3
        c.post("/api/debug/spool-fault", params={"enabled": False})

        # The same batch is accepted on the retry and fills the egress.
        r = c.post("/api/frames", json={"vni": 100, "dst_mac": MAC1, "count": 2})
        assert r.status_code == 200 and egress_state(c, "A")["pending"] == 5
        # And the normal fullness check still behaves exactly as before.
        r = c.post("/api/frames", json={"vni": 100, "dst_mac": MAC1, "count": 1})
        assert r.status_code == 409 and "full" in r.json()["detail"]
        c.post("/api/egresses/A/resume")
        assert wait_until(lambda: received(c, "A")["total_received"] == 5)
        assert [f["seq"] for f in received(c, "A")["frames"]] == [1, 2, 3, 4, 5]


def test_explicit_seq_start_failure_then_retry_keeps_requested_numbers(tmp_path):
    with TestClient(create_app(make_settings(tmp_path))) as c:
        c.post("/api/bindings", json={"vni": 100, "dst_mac": MAC5, "egress": "B"})
        c.post("/api/debug/spool-fault", params={"enabled": True})
        r = c.post(
            "/api/frames",
            json={"vni": 100, "dst_mac": MAC5, "count": 2, "seq_start": 100},
        )
        assert r.status_code == 507
        c.post("/api/debug/spool-fault", params={"enabled": False})
        r = c.post(
            "/api/frames",
            json={"vni": 100, "dst_mac": MAC5, "count": 2, "seq_start": 100},
        )
        assert r.status_code == 200
        assert wait_until(lambda: received(c, "B")["total_received"] == 2)
        assert [f["seq"] for f in received(c, "B")["frames"]] == [100, 101]


# --------------------------------------------------------------------------
# RAM budget under concurrent producers (direct Forwarder, own event loop)
# --------------------------------------------------------------------------

async def _concurrent_producers_respect_budget(settings: Settings) -> None:
    fwd = Forwarder(settings)
    await fwd.start()
    try:
        await fwd.bind(1, MAC1, "A")
        await fwd.bind(1, MAC2, "B")
        fwd.pause("A")
        fwd.pause("B")

        async def producer(mac: str, batches: int) -> None:
            for _ in range(batches):
                await fwd.inject(1, mac, "02:00:00:00:00:01", 25, None, "x" * 1200)
                await asyncio.sleep(0)

        # Four concurrent producers (two per egress) -> overlapping spool
        # writes, the worst case for write-buffer RAM.
        await asyncio.gather(
            producer(MAC1, 8),
            producer(MAC1, 4),
            producer(MAC2, 8),
            producer(MAC2, 4),
        )
        assert fwd.egresses["A"].count == 300
        assert fwd.egresses["B"].count == 300
        mem = fwd.spool.memory_snapshot()
        assert mem["used_bytes"] <= MEMORY_BUDGET
        disk = fwd.spool.disk_snapshot()
        actual = await fwd.spool.scan_disk_bytes()
        assert disk["committed_bytes_total"] <= 600 * MAX_INNER_FRAME_LEN
        assert disk["committed_bytes_total"] == actual
        assert actual <= disk["quota_bytes"]

        fwd.resume("A")
        fwd.resume("B")
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            if fwd.receivers["A"].total + fwd.receivers["B"].total == 600:
                break
            assert fwd.spool.memory_snapshot()["used_bytes"] <= MEMORY_BUDGET
            await asyncio.sleep(0.02)
        assert fwd.receivers["A"].total + fwd.receivers["B"].total == 600
        # Every destination's frames arrive once, in strict enqueue order,
        # covering the whole automatic sequence range without gaps.
        for name in ("A", "B"):
            seqs = [f["seq"] for f in fwd.receivers[name].frames]
            assert seqs == list(range(1, 301))
        assert await fwd.spool.scan_disk_bytes() == 0
    finally:
        await fwd.stop()


def test_memory_budget_respected_under_concurrent_injection(tmp_path):
    settings = make_settings(
        tmp_path, egress_a_capacity=300, egress_b_capacity=300, send_interval=0.0005
    )
    asyncio.run(_concurrent_producers_respect_budget(settings))


def test_spool_directory_cleaned_on_shutdown(tmp_path):
    spool_dir = tmp_path / "spool"
    with TestClient(create_app(make_settings(tmp_path))) as c:
        c.post("/api/bindings", json={"vni": 1, "dst_mac": MAC1, "egress": "A"})
        c.post("/api/egresses/A/pause")
        c.post("/api/frames", json={"vni": 1, "dst_mac": MAC1, "count": 4})
        assert spool_dir.exists() and list(spool_dir.rglob("*.log"))
    # Clean shutdown removes the whole spool tree.
    assert not spool_dir.exists()


# --------------------------------------------------------------------------
# Rebind while a batch is still being written to disk
# --------------------------------------------------------------------------

def test_rebind_during_spool_write_uncommitted_batch_follows_new_egress(tmp_path):
    """A batch whose write is in flight keeps its reserved slots; when the
    destination rebounds mid-write, the committed frames land on the new
    egress and leave there, in enqueue order."""
    settings = make_settings(
        tmp_path, egress_a_capacity=60, egress_b_capacity=60, send_interval=0.002
    )
    with TestClient(create_app(settings)) as c:
        c.post("/api/bindings", json={"vni": 100, "dst_mac": MAC1, "egress": "A"})
        c.post("/api/egresses/A/pause")
        c.post("/api/egresses/B/pause")
        # First batch is fully committed on A (frames 1..5).
        assert c.post("/api/frames", json={"vni": 100, "dst_mac": MAC1, "count": 5}).status_code == 200

        # A large batch: its spill write takes long enough to rebind while it
        # is still in flight. Issue it from a worker thread so the test
        # thread can perform the rebind concurrently.
        import threading

        result = {}

        def inject_large():
            r = c.post("/api/frames", json={"vni": 100, "dst_mac": MAC1, "count": 40})
            result["status"] = r.status_code
            result["body"] = r.json()

        # A large batch with slow chunk writes so the rebind reliably lands
        # while the segment file is still being written.
        c.post("/api/debug/slow-write", params={"seconds": 0.02})
        t = threading.Thread(target=inject_large)
        t.start()
        # Wait until the batch reserved slots on A (pending jumps above 5).
        assert wait_until(lambda: egress_state(c, "A")["reserved_frames"] > 0)
        # Rebind while the segment file is still being written.
        r = c.post("/api/bindings", json={"vni": 100, "dst_mac": MAC1, "egress": "B"})
        assert r.status_code == 200
        t.join(timeout=30)
        c.post("/api/debug/slow-write", params={"seconds": 0.0})
        assert result["status"] == 200
        assert result["body"]["egress"] == "B"

        # All 45 frames are held by B now; A is empty.
        assert egress_state(c, "A")["pending"] == 0
        assert wait_until(lambda: egress_state(c, "B")["pending"] == 45)
        c.post("/api/egresses/B/resume")
        assert wait_until(lambda: received(c, "B")["total_received"] == 45, timeout=15)
        assert [f["seq"] for f in received(c, "B")["frames"]] == list(range(1, 46))
        time.sleep(0.2)
        assert received(c, "A")["total_received"] == 0
        # Spool bytes follow the frames: nothing remains attributed to A.
        sp = spool_state(c)
        assert sp["disk"]["committed_bytes_by_egress"]["A"] == 0
        assert sp["disk"]["uncommitted_partial_bytes"] == 0


def test_one_destination_waiting_on_disk_does_not_block_same_egress(tmp_path):
    """Within one egress, a destination stuck in a disk read must not pin
    the round-robin scheduler: other destinations' ready frames still go."""
    settings = make_settings(tmp_path, egress_a_capacity=30)
    with TestClient(create_app(settings)) as c:
        c.post("/api/bindings", json={"vni": 1, "dst_mac": MAC1, "egress": "A"})
        c.post("/api/bindings", json={"vni": 1, "dst_mac": MAC2, "egress": "A"})
        c.post("/api/egresses/A/pause")
        c.post("/api/frames", json={"vni": 1, "dst_mac": MAC1, "count": 4})
        c.post("/api/frames", json={"vni": 1, "dst_mac": MAC2, "count": 3})

        c.post("/api/debug/read-gate/block", params={"name": "A"})
        c.post("/api/egresses/A/resume")
        # MAC1's first frame is stuck in the read; MAC2 must not be starved.
        assert wait_until(lambda: egress_state(c, "A")["inflight_frames"] == 1)
        # MAC1 cannot make progress while reads are blocked...
        time.sleep(0.3)
        assert received(c, "A")["total_received"] == 0

        c.post("/api/debug/read-gate/unblock", params={"name": "A"})
        assert wait_until(lambda: received(c, "A")["total_received"] == 7)
        frames = received(c, "A")["frames"]
        # Each destination keeps strict enqueue order, every frame once.
        for mac in (MAC1, MAC2):
            seqs = [f["seq"] for f in frames if f["dst_mac"] == mac]
            assert seqs == list(range(1, 5)) if mac == MAC1 else seqs == list(range(1, 4))


def test_round_robin_and_rebind_interleave_keeps_per_destination_order(tmp_path):
    """Two destinations share one egress; while destination 1 is blocked in a
    disk read and rebounds, destination 2 keeps flowing and every destination
    retains strict enqueue order with no lost or duplicated frames."""
    settings = make_settings(
        tmp_path, egress_a_capacity=40, egress_b_capacity=40, send_interval=0.0
    )
    with TestClient(create_app(settings)) as c:
        c.post("/api/bindings", json={"vni": 1, "dst_mac": MAC1, "egress": "A"})
        c.post("/api/bindings", json={"vni": 1, "dst_mac": MAC2, "egress": "A"})
        c.post("/api/egresses/A/pause")
        c.post("/api/frames", json={"vni": 1, "dst_mac": MAC1, "count": 10})
        c.post("/api/frames", json={"vni": 1, "dst_mac": MAC2, "count": 8})

        c.post("/api/debug/read-gate/block", params={"name": "A"})
        c.post("/api/egresses/A/resume")
        # MAC1's first frame ends up in a blocked in-flight read.
        assert wait_until(lambda: egress_state(c, "A")["inflight_frames"] == 1)

        # Rebind MAC1 (with its in-flight frame) to B while the read is stuck.
        r = c.post("/api/bindings", json={"vni": 1, "dst_mac": MAC1, "egress": "B"})
        assert r.status_code == 200 and r.json()["moved_pending"] == 10
        c.post("/api/debug/read-gate/unblock", params={"name": "A"})

        assert wait_until(lambda: received(c, "B")["total_received"] == 10)
        assert wait_until(lambda: received(c, "A")["total_received"] == 8)
        b_mac1 = [f["seq"] for f in received(c, "B")["frames"] if f["dst_mac"] == MAC1]
        a_mac2 = [f["seq"] for f in received(c, "A")["frames"] if f["dst_mac"] == MAC2]
        assert b_mac1 == list(range(1, 11))
        assert a_mac2 == list(range(1, 9))
        # No cross-contamination between receivers.
        assert all(f["dst_mac"] == MAC1 for f in received(c, "B")["frames"])
        assert all(f["dst_mac"] == MAC2 for f in received(c, "A")["frames"])
        # Both egresses fully drain and spool files are reclaimed.
        assert wait_until(lambda: spool_state(c)["disk"]["actual_disk_bytes"] == 0)


def test_paused_egress_accepts_frames_up_to_configured_limit(tmp_path):
    settings = make_settings(tmp_path, egress_a_capacity=8)
    with TestClient(create_app(settings)) as c:
        c.post("/api/egresses/A/pause")
        c.post("/api/bindings", json={"vni": 100, "dst_mac": MAC1, "egress": "A"})
        r = c.post("/api/frames", json={"vni": 100, "dst_mac": MAC1, "count": 8})
        assert r.status_code == 200 and r.json()["egress_pending"] == 8
        # The frame-count limit still gates admission even under backlog.
        r = c.post("/api/frames", json={"vni": 100, "dst_mac": MAC1, "count": 1})
        assert r.status_code == 409 and "full" in r.json()["detail"]
        c.post("/api/egresses/A/resume")
        assert wait_until(lambda: received(c, "A")["total_received"] == 8)
