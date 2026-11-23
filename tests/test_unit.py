# Unit tests executed without external infrastructure via pytest tests/test_unit.py.
import importlib
import os
import sys
import tempfile
import threading
import time
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urlparse

from fastapi.testclient import TestClient

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
from matching_service.matcher import distance_km, match_request  # noqa: E402


# Sharding and distance tests.
def test_shard_selection_is_deterministic_and_balanced():
    from coordinator.app import shard_of
    keys = [f"req:{uuid.uuid4()}" for _ in range(3000)]
    assert [shard_of(k) for k in keys] == [shard_of(k) for k in keys]
    counts = Counter(shard_of(k) for k in keys)
    assert set(counts) == {0, 1, 2}
    assert all(800 < c < 1200 for c in counts.values())


def test_distance():
    blr, mys = {"lat": 12.97, "lon": 77.59}, {"lat": 12.30, "lon": 76.64}
    assert 120 < distance_km(blr, mys) < 135
    assert distance_km("Bengaluru", " bengaluru ") == 0
    assert distance_km("Bengaluru", "Mysuru") is None
    assert distance_km({"name": "A"}, "a") == 0


# Matcher and orphan recovery tests.
class FakeStore:
    # Thread-safe in-memory stand-in used in place of CoordinatorClient.
    def __init__(self):
        self.d = {}
        self.lock = threading.Lock()

    def get(self, k):
        with self.lock:
            v = self.d.get(k)
            return dict(v) if v else None

    def put(self, k, v):
        with self.lock:
            self.d[k] = dict(v)
        return {"shard": 0}

    def scan(self, p):
        with self.lock:
            return [dict(v) for k, v in self.d.items() if k.startswith(p)], []

    def cas(self, k, expected, update):
        with self.lock:
            v = self.d.get(k)
            if v is None:
                return False, None
            for f, e in expected.items():
                if v.get(f) not in (e if isinstance(e, list) else [e]):
                    return False, dict(v)
            v.update(update)
            return True, dict(v)


def _res(store, rid, typ, loc, t="1"):
    store.d[f"res:{rid}"] = {"id": rid, "resourceId": rid, "type": typ, "location": loc, "availability": True,
                             "status": "AVAILABLE", "assigned_request": None, "created_at": t, "createdAt": t}


def _req(store, rid, typ, loc):
    store.d[f"req:{rid}"] = {"id": rid, "requestId": rid, "type": typ, "location": loc, "status": "PENDING",
                             "assigned_resource": None, "created_at": "1", "createdAt": "1"}


def test_matches_nearest_resource_of_same_type():
    s = FakeStore()
    _res(s, "far", "water", {"lat": 13.0, "lon": 77.9})
    _res(s, "near", "water", {"lat": 12.98, "lon": 77.6})
    _res(s, "wrongtype", "food", {"lat": 12.97, "lon": 77.59})
    _req(s, "r1", "water", {"lat": 12.97, "lon": 77.59})
    out = match_request(s, "r1", "w1")
    assert out["result"] == "matched" and s.d["req:r1"]["assigned_resource"] == "near"
    assert s.d["res:near"]["status"] == "ASSIGNED"


def test_resource_never_assigned_twice_and_no_match_when_out_of_range():
    s = FakeStore()
    _res(s, "only", "shelter", "Mysuru")
    _req(s, "r1", "shelter", "Mysuru")
    _req(s, "r2", "shelter", "Mysuru")
    assert match_request(s, "r1", "w")["result"] == "matched"
    assert match_request(s, "r2", "w")["result"] == "no_match"
    _res(s, "dist", "shelter", {"lat": 28.6, "lon": 77.2})
    _req(s, "r3", "shelter", {"lat": 12.97, "lon": 77.59})
    assert match_request(s, "r3", "w")["result"] == "no_match"


def test_matching_is_idempotent_and_recovers_orphaned_claim():
    s = FakeStore()
    _res(s, "a", "water", "X")
    _res(s, "b", "water", "X")
    _req(s, "r", "water", "X")
    # A crash after claiming 'a' and before updating 'r' is simulated.
    s.d["res:a"]["status"] = "ASSIGNED"
    s.d["res:a"]["availability"] = False
    s.d["res:a"]["assigned_request"] = "r"
    out = match_request(s, "r", "w")
    assert out["result"] == "matched"
    assert s.d["req:r"]["assigned_resource"] == "a"
    assert s.d["res:b"]["status"] == "AVAILABLE"    # Resource 'b' was not touched.
    assert match_request(s, "r", "w")["result"] == "already_matched"


def test_concurrent_matcher_workers_never_double_assign():
    s = FakeStore()
    for i in range(5):
        _res(s, f"res-{i}", "food", "Bengaluru")
    for i in range(10):
        _req(s, f"req-{i}", "food", "Bengaluru")
    with ThreadPoolExecutor(10) as ex:
        results = list(ex.map(lambda i: match_request(s, f"req-{i}", f"w-{i}"), range(10)))
    matched = [r["request"]["assigned_resource"] for r in results if r["result"] == "matched"]
    assert len(matched) == 5 and len(set(matched)) == 5


# In-process coordinator and storage node tests.
class FakeStorageNode:
    # In-memory storage node modeled after the storage/app.py HTTP contract.
    def __init__(self, node_id: str, shard: int, url: str):
        self.node_id = node_id
        self.shard = shard
        self.url = url
        self.boot_id = uuid.uuid4().hex
        self.kv = {}                # Records mapped by key to {key, value, version, deleted}.
        self.active = False
        self.online = True
        self.lock = threading.Lock()

    def wipe_and_restart(self):
        with self.lock:
            self.kv.clear()
            self.boot_id = uuid.uuid4().hex
            self.active = False
            self.online = True

    def max_version(self) -> int:
        with self.lock:
            return max((r["version"] for r in self.kv.values()), default=0)

    def upsert(self, key: str, value, version: int, deleted: bool) -> bool:
        with self.lock:
            cur = self.kv.get(key)
            if cur and cur["version"] >= version:
                return cur["version"] == version
            self.kv[key] = {"key": key, "value": value, "version": version, "deleted": bool(deleted)}
            return True


class _Resp:
    def __init__(self, status_code: int, body: dict):
        self.status_code = status_code
        self._body = body
        self.ok = 200 <= status_code < 300
        self.text = str(body)

    def json(self):
        return self._body

    def raise_for_status(self):
        if not self.ok:
            import requests
            raise requests.HTTPError(f"HTTP {self.status_code}")


def test_coordinator_quorum_reads_read_repair_and_two_way_sync(monkeypatch):
    import coordinator.app as coord
    import requests as req_lib

    monkeypatch.setattr(coord, "PEER_WAIT_S", 0.05)
    monkeypatch.setattr(coord, "STALE_GRACE_S", 0.1)
    coord.nodes.clear()
    coord.shard_max[:] = [0] * coord.SHARD_COUNT
    coord._last_ver = 0

    cluster: dict[str, FakeStorageNode] = {}
    for s in range(3):
        for suffix in ("a", "b"):
            nid = f"shard{s}-{suffix}"
            url = f"http://{nid}:8000"
            cluster[url] = FakeStorageNode(nid, s, url)

    def fake_http(method: str, url: str, **kw):
        parsed = urlparse(url)
        base = f"{parsed.scheme}://{parsed.netloc}"
        node = cluster.get(base)
        if not node or not node.online:
            raise req_lib.ConnectionError(f"{base} offline")
        path = parsed.path
        params = kw.get("params") or {}
        body = kw.get("json") or {}

        if path == "/internal/activate" and method == "POST":
            node.active = bool(body["active"])
            return _Resp(200, {"active": node.active, "node": node.node_id})
        if path == "/internal/stats" and method == "GET":
            return _Resp(200, {"node": node.node_id, "shard": node.shard, "requests": 0, "resources": 0,
                               "total": len([r for r in node.kv.values() if not r["deleted"]]),
                               "max_version": node.max_version(), "boot_id": node.boot_id, "active": node.active})
        if path == "/internal/dump" and method == "GET":
            since = int(params.get("since", 0))
            with node.lock:
                rows = [dict(r) for r in node.kv.values() if r["version"] > since]
            return _Resp(200, {"rows": rows})
        if path == "/internal/sync" and method == "POST":
            peer = cluster.get(body["peer_url"].rstrip("/"))
            if not peer or not peer.online:
                return _Resp(503, {"detail": "peer down"})
            with peer.lock:
                rows = [dict(r) for r in peer.kv.values()]
            applied = sum(node.upsert(r["key"], r["value"], r["version"], r["deleted"]) for r in rows)
            return _Resp(200, {"received": len(rows), "applied": applied, "max_version": node.max_version()})
        if path == "/internal/scan" and method == "GET":
            if not node.active:
                return _Resp(503, {"detail": "not active"})
            prefix = params.get("prefix", "")
            inc_del = str(params.get("include_deleted", "")).lower() == "true"
            with node.lock:
                items = [dict(r) for r in node.kv.values()
                         if r["key"].startswith(prefix) and (inc_del or not r["deleted"])]
            return _Resp(200, {"items": items})
        if path.startswith("/internal/data/"):
            key = path[len("/internal/data/"):]
            if method == "PUT":
                ap = node.upsert(key, body["value"], int(body["version"]), False)
                return _Resp(200, {"stored": True, "applied": ap, "node": node.node_id})
            if method == "DELETE":
                ap = node.upsert(key, None, int(params["version"]), True)
                return _Resp(200, {"deleted": True, "applied": ap, "node": node.node_id})
            if method == "GET":
                if not node.active:
                    return _Resp(503, {"detail": "not active"})
                inc_del = str(params.get("include_deleted", "")).lower() == "true"
                with node.lock:
                    row = node.kv.get(key)
                if not row or (row["deleted"] and not inc_del):
                    return _Resp(404, {"detail": "not found"})
                return _Resp(200, {**row, "node": node.node_id})
        return _Resp(404, {"detail": path})

    monkeypatch.setattr(coord, "_http", fake_http)
    c = TestClient(coord.app)

    # All 6 nodes are registered and awaited until alive.
    for n in cluster.values():
        r = c.post("/internal/nodes/register", json={"node_id": n.node_id, "shard": n.shard, "url": n.url,
                                                     "boot_id": n.boot_id, "max_version": n.max_version()})
        assert r.status_code == 200
    deadline = time.time() + 5
    while time.time() < deadline:
        if all(x["state"] == "alive" for x in c.get("/internal/nodes").json()["nodes"]):
            break
        time.sleep(0.05)
    assert all(x["state"] == "alive" for x in c.get("/internal/nodes").json()["nodes"])

    # A key is written and verified on both replicas.
    key = "req:test-1"
    s = coord.shard_of(key)
    na, nb = cluster[f"http://shard{s}-a:8000"], cluster[f"http://shard{s}-b:8000"]
    assert c.put(f"/internal/data/{key}", json={"value": {"status": "PENDING", "v": 1}}).status_code == 200
    assert key in na.kv and key in nb.kv

    # C1 check: after primary wipe/restart, the record must still be returned from replica b.
    na.wipe_and_restart()
    r = c.get(f"/internal/data/{key}")
    assert r.status_code == 200 and r.json()["value"]["v"] == 1

    # Even with an empty active primary, replica b's record is returned via version-aware read.
    na.active = True
    r = c.get(f"/internal/data/{key}")
    assert r.status_code == 200 and r.json()["value"]["v"] == 1
    time.sleep(0.1)
    assert key in na.kv                            # The key was restored on na by background read-repair.

    # Missed writes during downtime are restored when the failed node is re-registered.
    na.online = False
    assert c.put(f"/internal/data/{key}", json={"value": {"status": "MATCHED", "v": 2}}).status_code == 200
    assert c.get("/internal/nodes").json()["nodes"]
    na.wipe_and_restart()
    c.post("/internal/nodes/register", json={"node_id": na.node_id, "shard": na.shard, "url": na.url,
                                             "boot_id": na.boot_id, "max_version": 0})
    deadline = time.time() + 5
    while time.time() < deadline:
        st = {x["node_id"]: x["state"] for x in c.get("/internal/nodes").json()["nodes"]}
        if st[na.node_id] == "alive":
            break
        time.sleep(0.05)
    assert na.kv[key]["value"]["v"] == 2 and na.active

    # C3 check: CAS is tested when the primary is stale and the replica holds a newer version.
    nb.upsert(key, {"status": "ASSIGNED", "v": 3}, na.kv[key]["version"] + 100, False)
    cas_r = c.post(f"/internal/data/{key}/cas",
                   json={"expected": {"status": "MATCHED"}, "update": {"status": "COMPLETED"}})
    assert cas_r.status_code == 409                 # Version 3 ASSIGNED must be observed instead of stale MATCHED.


# Request-service API and status transition tests.
def test_request_service_models_validation_and_state_machine(monkeypatch):
    import request_service.app as rs

    fake_store = FakeStore()
    published = []
    monkeypatch.setattr(rs, "store", fake_store)
    monkeypatch.setattr(rs.publisher, "publish", lambda rk, payload, headers=None: published.append((rk, payload)))

    client = TestClient(rs.app)

    # A resource is created and both camelCase and snake_case fields are checked.
    r = client.post("/resources", json={"type": "water", "location": "Mysuru", "availability": True})
    assert r.status_code == 201
    res_doc = r.json()
    res_id = res_doc["id"]
    assert res_doc["resourceId"] == res_id and "createdAt" in res_doc and "created_at" in res_doc

    # A request is created and both camelCase and snake_case fields are checked.
    q = client.post("/requests", json={"type": "water", "location": "Mysuru", "details": "need water"})
    assert q.status_code == 201
    req_doc = q.json()
    req_id = req_doc["id"]
    assert req_doc["requestId"] == req_id and "createdAt" in req_doc and len(published) == 1

    # 400 is returned for an invalid UUID.
    assert client.get("/requests/not-a-uuid").status_code == 400
    # 404 is returned for an unknown UUID.
    assert client.get(f"/requests/{uuid.uuid4()}").status_code == 404

    # Manual transitions from PENDING to MATCHED or COMPLETED are rejected.
    assert client.put(f"/requests/{req_id}/status", json={"status": "MATCHED"}).status_code == 409
    assert client.put(f"/requests/{req_id}/status", json={"status": "COMPLETED"}).status_code == 409

    # Resource assignment by the matcher is simulated.
    match_request(fake_store, req_id, "test-worker")
    assert client.get(f"/requests/{req_id}").json()["status"] == "MATCHED"
    assert client.get(f"/resources/{res_id}").json()["status"] == "ASSIGNED"

    # H2 check: an ASSIGNED resource cannot be manually set to AVAILABLE while held.
    assert client.put(f"/resources/{res_id}/status", json={"status": "AVAILABLE"}).status_code == 409
    # Resources cannot be manually set to ASSIGNED.
    assert client.put(f"/resources/{res_id}/status", json={"status": "ASSIGNED"}).status_code == 409

    # The resource is freed after transitioning MATCHED -> IN_PROGRESS -> COMPLETED.
    assert client.put(f"/requests/{req_id}/status", json={"status": "IN_PROGRESS"}).status_code == 200
    assert client.put(f"/requests/{req_id}/status", json={"status": "COMPLETED"}).status_code == 200
    assert client.get(f"/resources/{res_id}").json()["status"] == "AVAILABLE"
    # Transitions from a terminal state back to PENDING are rejected.
    assert client.put(f"/requests/{req_id}/status", json={"status": "PENDING"}).status_code == 409


# Storage node FastAPI app tests.
def test_storage_node_gating_and_lww():
    with tempfile.TemporaryDirectory() as tmp:
        os.environ["NODE_ID"] = "test-node"
        os.environ["SHARD_ID"] = "0"
        os.environ["NODE_URL"] = "http://test-node:8000"
        os.environ["DATA_DIR"] = tmp
        import storage.app as st
        importlib.reload(st)

        c = TestClient(st.app)
        # Node is initialized inactive, so readiness and reads return 503.
        assert c.get("/internal/ready").status_code == 503
        assert c.put("/internal/data/k1", json={"value": {"a": 1}, "version": 10}).status_code == 200
        assert c.get("/internal/data/k1").status_code == 503

        # Once activated, reads are served and older versions are ignored.
        assert c.post("/internal/activate", json={"active": True}).status_code == 200
        assert c.get("/internal/ready").status_code == 200
        assert c.get("/internal/data/k1").json()["value"] == {"a": 1}
        stale = c.put("/internal/data/k1", json={"value": {"a": 0}, "version": 5}).json()
        assert stale["applied"] is False
        assert c.get("/internal/data/k1").json()["value"] == {"a": 1}
