"""Live drill against a running server.

Classic scenarios:
  * rebind moves a destination's backlog to the new egress;
  * rebind refused when the new egress cannot hold the backlog;
  * a full egress refuses enqueue.

Spill-to-disk scenarios:
  * a paused, fully-loaded egress accepts frames onto the temp-disk spool
    while pending-body RAM stays at zero and total RAM stays <= 2 MiB;
  * a spool write fault rejects the whole batch (HTTP 507): no queue
    capacity and no automatic sequence number is consumed, and the same
    batch is re-injected successfully;
  * rebinding while a frame is being read from disk: the frame still leaves
    via the egress bound at send time, every frame once and in order;
  * while one egress is blocked on disk, the other egress keeps sending.

Usage:
    EGRESS_A_CAPACITY=20 EGRESS_B_CAPACITY=20 SEND_INTERVAL=0.002 \
        uvicorn app.main:app --port 8000 &
    python scripts/demo.py http://127.0.0.1:8000
"""
from __future__ import annotations

import sys
import time

import httpx

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
MAC1 = "00:00:00:00:00:11"
MAC2 = "00:00:00:00:00:22"
MAC3 = "00:00:00:00:00:33"
MAC4 = "00:00:00:00:00:44"
MAC6 = "00:00:00:00:00:66"
MAC7 = "00:00:00:00:00:77"

failures: list[str] = []


def check(label: str, ok: bool, detail: str = "") -> None:
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}" + (f" — {detail}" if detail else ""))
    if not ok:
        failures.append(label)


def wait_total(client: httpx.Client, name: str, total: int, timeout: float = 10.0) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        data = client.get(f"/api/receivers/{name}/frames", params={"limit": 5000}).json()
        if data["total_received"] >= total:
            return data
        time.sleep(0.02)
    return client.get(f"/api/receivers/{name}/frames", params={"limit": 5000}).json()


def wait_until(predicate, timeout: float = 10.0, interval: float = 0.02) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return False


def pending(client: httpx.Client, name: str) -> int:
    data = client.get("/api/egresses").json()["egresses"]
    return next(e["pending"] for e in data if e["name"] == name)


def egress(client: httpx.Client, name: str) -> dict:
    data = client.get("/api/egresses").json()["egresses"]
    return next(e for e in data if e["name"] == name)


def binding_of(client: httpx.Client, mac: str) -> str | None:
    for b in client.get("/api/bindings").json()["bindings"]:
        if b["dst_mac"] == mac:
            return b["egress"]
    return None


def spool(client: httpx.Client) -> dict:
    return client.get("/api/spool").json()


def main() -> int:
    with httpx.Client(base_url=BASE, timeout=30.0) as c:
        for _ in range(50):
            try:
                if c.get("/api/health").status_code == 200:
                    break
            except httpx.TransportError:
                time.sleep(0.1)
        else:
            print("server did not come up")
            return 1

        print(f"== drill against {BASE} ==")
        caps = {e["name"]: e["capacity"] for e in c.get("/api/egresses").json()["egresses"]}
        print(f"startup capacities: {caps}")
        c.post("/api/receivers/reset")

        print("\n-- scenario 1: rebind moves the destination's backlog to the new egress")
        c.post("/api/egresses/A/pause")
        c.post("/api/bindings", json={"vni": 100, "dst_mac": MAC1, "egress": "A"})
        c.post("/api/frames", json={"vni": 100, "dst_mac": MAC1, "count": 8})
        check("8 frames queued on paused A", pending(c, "A") == 8, f"A pending={pending(c, 'A')}")
        r = c.post("/api/bindings", json={"vni": 100, "dst_mac": MAC1, "egress": "B"})
        body = r.json()
        check("rebind accepted", r.status_code == 200, f"moved_pending={body.get('moved_pending')}")
        check("all 8 moved", body.get("moved_pending") == 8)
        check("old egress drained", pending(c, "A") == 0)
        recv_b = wait_total(c, "B", 8)
        seqs = [f["seq"] for f in recv_b["frames"]]
        check("B received all 8 in enqueue order", seqs == list(range(1, 9)), f"seqs={seqs}")
        c.post("/api/egresses/A/resume")
        time.sleep(0.3)
        recv_a = c.get("/api/receivers/A/frames").json()
        check("nothing leaked out of A", recv_a["total_received"] == 0)

        print("\n-- scenario 2: rebind refused when the new egress cannot hold the backlog")
        c.post("/api/egresses/A/pause")
        c.post("/api/egresses/B/pause")
        c.post("/api/bindings", json={"vni": 100, "dst_mac": MAC2, "egress": "B"})
        c.post("/api/frames", json={"vni": 100, "dst_mac": MAC2, "count": max(caps["B"] - 6, 1)})
        c.post("/api/bindings", json={"vni": 100, "dst_mac": MAC3, "egress": "A"})
        c.post("/api/frames", json={"vni": 100, "dst_mac": MAC3, "count": 7})
        print(f"  B pending={pending(c, 'B')}/{caps['B']} (free 6), A has 7 frames for {MAC3}")
        r = c.post("/api/bindings", json={"vni": 100, "dst_mac": MAC3, "egress": "B"})
        check("rebind refused with 409", r.status_code == 409, r.json().get("detail", ""))
        check("binding unchanged (still A)", binding_of(c, MAC3) == "A")
        r = c.post("/api/frames", json={"vni": 100, "dst_mac": MAC3, "count": 1})
        check("new frames still enqueue on A", r.status_code == 200 and r.json()["egress"] == "A")
        c.post("/api/egresses/A/resume")
        c.post("/api/egresses/B/resume")
        check("A delivered its 8 in order",
              [f["seq"] for f in wait_total(c, "A", 8)["frames"]] == list(range(1, 9)))

        print("\n-- scenario 3: full egress refuses enqueue")
        c.post("/api/egresses/A/pause")
        c.post("/api/bindings", json={"vni": 100, "dst_mac": MAC4, "egress": "A"})
        room = caps["A"] - pending(c, "A")
        if room > 0:
            c.post("/api/frames", json={"vni": 100, "dst_mac": MAC4, "count": room})
        check(f"A filled to capacity ({caps['A']})", pending(c, "A") == caps["A"])
        r = c.post("/api/frames", json={"vni": 100, "dst_mac": MAC4, "count": 1})
        check("overflow refused with 409", r.status_code == 409, r.json().get("detail", ""))
        c.post("/api/egresses/A/resume")
        check("A drained everything after resume",
              wait_until(lambda: pending(c, "A") == 0))

        print("\n-- scenario 4: paused full-load egress spills bodies to the temp disk")
        c.post("/api/receivers/reset")
        c.post("/api/egresses/A/pause")
        c.post("/api/bindings", json={"vni": 100, "dst_mac": MAC6, "egress": "A"})
        n = min(caps["A"], 12)
        r = c.post("/api/frames", json={"vni": 100, "dst_mac": MAC6, "count": n})
        check("batch accepted onto the spool", r.status_code == 200 and r.json().get("spool") == "disk")
        st = egress(c, "A")
        check("no pending frame bodies held in RAM", st["memory"]["pending_body_bytes"] == 0)
        check("RAM within the 2 MiB budget", st["memory"]["global_used_bytes"] <= 2 * 1024 * 1024)
        sp = spool(c)
        check("temp files exist on disk and match bookkeeping",
              sp["disk"]["actual_disk_bytes"] == sp["disk"]["committed_bytes_total"] > 0)
        check("temp files within the design quota",
              sp["disk"]["actual_disk_bytes"] <= sp["disk"]["quota_bytes"])
        c.post("/api/egresses/A/resume")
        recv = wait_total(c, "A", n)
        check("spooled frames delivered once, in order",
              [f["seq"] for f in recv["frames"]] == list(range(1, n + 1)))
        check("segment files removed after drain",
              wait_until(lambda: spool(c)["disk"]["actual_disk_bytes"] == 0))

        print("\n-- scenario 5: spool write failure rejects the batch; re-inject works")
        c.post("/api/receivers/reset")
        c.post("/api/bindings", json={"vni": 100, "dst_mac": MAC7, "egress": "B"})
        c.post("/api/frames", json={"vni": 100, "dst_mac": MAC7, "count": 3})
        wait_total(c, "B", 3)
        before = pending(c, "B")
        c.post("/api/debug/spool-fault", params={"enabled": True})
        r = c.post("/api/frames", json={"vni": 100, "dst_mac": MAC7, "count": 4})
        check("write failure refused with 507", r.status_code == 507, r.json().get("detail", ""))
        c.post("/api/debug/spool-fault", params={"enabled": False})
        check("failed batch occupies no capacity", pending(c, "B") == before)
        check("no partial temp file left behind",
              spool(c)["disk"]["uncommitted_partial_bytes"] == 0)
        r = c.post("/api/frames", json={"vni": 100, "dst_mac": MAC7, "count": 4})
        check("re-inject accepted and reuses the auto sequence numbers",
              r.status_code == 200 and (r.json()["seq_start"], r.json()["seq_end"]) == (4, 7))
        recv = wait_total(c, "B", 7)
        check("all seven frames present once, in order",
              [f["seq"] for f in recv["frames"]] == list(range(1, 8)))

        print("\n-- scenario 6: rebind during a disk read; other egress unaffected")
        c.post("/api/receivers/reset")
        c.post("/api/egresses/A/pause")
        c.post("/api/bindings", json={"vni": 100, "dst_mac": MAC1, "egress": "A"})
        c.post("/api/frames", json={"vni": 100, "dst_mac": MAC1, "count": 6})
        c.post("/api/debug/read-gate/block", params={"name": "A"})
        c.post("/api/egresses/A/resume")
        ok = wait_until(lambda: egress(c, "A")["inflight_frames"] == 1)
        check("A sender blocked inside a disk read", ok)
        r = c.post("/api/bindings", json={"vni": 100, "dst_mac": MAC1, "egress": "B"})
        check("rebind accepted mid-read without body I/O", r.status_code == 200)
        # B's own traffic continues while A's read is still blocked.
        r = c.post("/api/frames", json={"vni": 100, "dst_mac": MAC7, "count": 2})
        check("B keeps sending while A waits on disk",
              r.status_code == 200 and wait_total(c, "B", 2)["total_received"] == 2)
        c.post("/api/debug/read-gate/unblock", params={"name": "A"})
        recv = wait_total(c, "B", 8)
        mac1_seqs = [f["seq"] for f in recv["frames"] if f["dst_mac"] == MAC1]
        mac7_seqs = [f["seq"] for f in recv["frames"] if f["dst_mac"] == MAC7]
        check("mid-read frames leave via B in enqueue order",
              mac1_seqs == list(range(9, 15)), f"seqs={mac1_seqs}")
        check("the other destination's frames still went out via B",
              mac7_seqs == [8, 9], f"seqs={mac7_seqs}")
        time.sleep(0.2)
        check("nothing leaked out of A after the mid-read rebind",
              c.get("/api/receivers/A/frames").json()["total_received"] == 0)

        print("\n== summary ==")
        if failures:
            print(f"{len(failures)} check(s) FAILED: {failures}")
            return 1
        print("all checks passed")
        return 0


if __name__ == "__main__":
    sys.exit(main())
