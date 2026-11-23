"""Coordinator service for shard routing, node health tracking, replication, and recovery sync.
Writes are replicated synchronously with monotonic versions and serialized per key via CAS.
Reads are served version-aware across alive replicas with background read-repair."""
import hashlib
import logging
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager, contextmanager
from typing import Optional
from urllib.parse import quote

import anyio
import requests
from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

logging.basicConfig(level=logging.INFO, format="%(asctime)s [coordinator] %(message)s")
log = logging.getLogger("coordinator")

SHARD_COUNT = int(os.getenv("SHARD_COUNT", "3"))
HEARTBEAT_TIMEOUT = float(os.getenv("HEARTBEAT_TIMEOUT", "4"))
NODE_TIMEOUT = float(os.getenv("NODE_TIMEOUT", "3"))
NODE_RETRIES = int(os.getenv("NODE_RETRIES", "1"))
PEER_WAIT_S = float(os.getenv("PEER_WAIT_S", "3"))
STALE_GRACE_S = float(os.getenv("STALE_GRACE_S", "20"))
SYNC_TIMEOUT = float(os.getenv("SYNC_TIMEOUT", "60"))
THREADPOOL_SIZE = int(os.getenv("THREADPOOL_SIZE", "100"))


# Lock primitives.
class RWLock:
    # Writer-preferring RW lock used for concurrent writes and exclusive membership updates.

    def __init__(self):
        self._cond = threading.Condition()
        self._readers = 0
        self._writer = False
        self._waiting_writers = 0

    @contextmanager
    def shared(self):
        with self._cond:
            while self._writer or self._waiting_writers:
                self._cond.wait()
            self._readers += 1
        try:
            yield
        finally:
            with self._cond:
                self._readers -= 1
                self._cond.notify_all()

    @contextmanager
    def exclusive(self):
        with self._cond:
            self._waiting_writers += 1
            while self._writer or self._readers:
                self._cond.wait()
            self._waiting_writers -= 1
            self._writer = True
        try:
            yield
        finally:
            with self._cond:
                self._writer = False
                self._cond.notify_all()


nodes: dict[str, dict] = {}
nodes_lock = threading.RLock()
gates = [RWLock() for _ in range(SHARD_COUNT)]     # Shared for data writes; exclusive when marked syncing.
_key_locks = [threading.Lock() for _ in range(64)]
_ver_lock = threading.Lock()
_last_ver = 0
shard_max = [0] * SHARD_COUNT                      # Highest version known to be stored in each shard.
_pool = ThreadPoolExecutor(max_workers=32, thread_name_prefix="fanout")
_bg = ThreadPoolExecutor(max_workers=4, thread_name_prefix="repair")


def shard_of(key: str) -> int:
    return int(hashlib.md5(key.encode()).hexdigest(), 16) % SHARD_COUNT


def key_lock(key: str) -> threading.Lock:
    return _key_locks[hash(key) % len(_key_locks)]


def _k(key: str) -> str:
    return quote(key, safe=":")


def next_version() -> int:
    global _last_ver
    with _ver_lock:
        _last_ver = max(time.time_ns(), _last_ver + 1)
        return _last_ver


def _observe_version(shard: int, v: int):
    global _last_ver
    with _ver_lock:
        _last_ver = max(_last_ver, v)
        shard_max[shard] = max(shard_max[shard], v)


def shard_nodes(shard: int, states: set[str]) -> list[dict]:
    with nodes_lock:
        return sorted((dict(n) for n in nodes.values() if n["shard"] == shard and n["state"] in states),
                      key=lambda n: n["node_id"])


def mark_dead(node_id: str, reason: str, boot_id: Optional[str] = None):
    with nodes_lock:
        n = nodes.get(node_id)
        if n and n["state"] != "dead" and (boot_id is None or n["boot_id"] == boot_id):
            n["state"] = "dead"
            log.warning("node %s (shard %s) marked DEAD: %s", node_id, n["shard"], reason)


def _http(method: str, url: str, **kw):
    return requests.request(method, url, **kw)


def _rpc(node: dict, method: str, path: str, retries: int = NODE_RETRIES, timeout: float = NODE_TIMEOUT, **kw):
    # Storage node RPC; transport errors are retried and the node is marked dead if all attempts fail.
    last = None
    for attempt in range(retries + 1):
        try:
            return _http(method, node["url"] + path, timeout=timeout, **kw)
        except requests.RequestException as e:
            last = e
            if attempt < retries:
                time.sleep(0.2)
    mark_dead(node["node_id"], f"{method} {path} failed: {last.__class__.__name__}", node.get("boot_id"))
    return None


# Recovery sync.
def _begin_sync(node_id: str):
    with nodes_lock:
        n = nodes.get(node_id)
        if not n:
            return
        if n["state"] == "dead":
            n["state"] = "joining"
        if n["sync_running"]:
            n["resync"] = True
            return
        n["sync_running"], n["resync"] = True, False
    threading.Thread(target=_sync_loop, args=(node_id,), daemon=True, name=f"sync-{node_id}").start()


def _sync_loop(node_id: str):
    while True:
        try:
            _sync_once(node_id)
        except Exception as e:  # noqa: BLE001
            log.exception("sync of %s crashed", node_id)
            mark_dead(node_id, f"sync error: {e.__class__.__name__}")
        with nodes_lock:
            n = nodes.get(node_id)
            if n and n["resync"]:
                n["resync"] = False
                if n["state"] == "dead":
                    n["state"] = "joining"
                continue
            if n:
                n["sync_running"] = False
            return


def _sync_once(node_id: str):
    with nodes_lock:
        if node_id not in nodes:
            return
        me = dict(nodes[node_id])
    shard, boot = me["shard"], me["boot_id"]

    def current() -> Optional[dict]:
        with nodes_lock:
            n = nodes.get(node_id)
            return n if n and n["boot_id"] == boot and n["state"] != "dead" else None

    # Step 1: reads are disabled on the node.
    r = _rpc(me, "POST", "/internal/activate", json={"active": False})
    if r is None or not r.ok:
        return mark_dead(node_id, "could not deactivate for sync", boot)

    # Step 2: node is added as a write target after in-flight writes are drained.
    with gates[shard].exclusive():
        with nodes_lock:
            n = current()
            if not n:
                return
            n["state"] = "syncing"
    log.info("node %s (shard %s) SYNCING (boot %s)", node_id, shard, boot[:8])

    # Step 3: data is pulled from reachable peers after a brief wait for co-starting nodes.
    deadline = time.time() + PEER_WAIT_S
    while True:
        peers = [p for p in shard_nodes(shard, {"alive", "syncing", "joining"}) if p["node_id"] != node_id]
        if any(p["state"] == "alive" for p in peers) or time.time() >= deadline:
            break
        time.sleep(0.5)

    def pull_from(p) -> bool:
        r = _rpc(me, "POST", "/internal/sync", retries=0, timeout=SYNC_TIMEOUT, json={"peer_url": p["url"]})
        if r is None:
            return False                                   # Node was unreachable and marked dead.
        if r.ok:
            log.info("node %s pulled from %s: %s", node_id, p["node_id"], r.json())
        else:
            log.warning("node %s could not pull from %s (%s)", node_id, p["node_id"], r.status_code)
        return True

    for p in peers:
        if not pull_from(p) or not current():
            return

    # Step 4: two-way merge is performed so unique data is pulled by alive peers.
    for p in peers:
        if p["state"] == "alive":
            r = _rpc(p, "POST", "/internal/sync", retries=0, timeout=SYNC_TIMEOUT, json={"peer_url": me["url"]})
            if r is not None and r.ok:
                log.info("peer %s pulled from %s: %s", p["node_id"], node_id, r.json())

    # Step 5: promotion is delayed if the node is behind the newest known shard version.
    def my_max() -> Optional[int]:
        r = _rpc(me, "GET", "/internal/stats")
        return r.json()["max_version"] if r is not None and r.ok else None

    mine = my_max()
    if mine is None:
        return
    deadline = time.time() + STALE_GRACE_S
    while mine < shard_max[shard] and time.time() < deadline:
        log.warning("node %s is STALE (v%d < shard v%d); waiting for a fresher replica", node_id, mine, shard_max[shard])
        time.sleep(1)
        if not current():
            return
        for p in shard_nodes(shard, {"alive"}):
            if p["node_id"] != node_id and not pull_from(p):
                return
        mine = my_max()
        if mine is None:
            return
    if mine < shard_max[shard]:
        log.warning("node %s promoted while still behind (v%d < v%d): newest writes are on an unavailable replica",
                    node_id, mine, shard_max[shard])
    _observe_version(shard, mine)

    # Step 6: reads are re-enabled and the node is marked alive.
    r = _rpc(me, "POST", "/internal/activate", json={"active": True})
    if r is None or not r.ok:
        return mark_dead(node_id, "could not activate", boot)
    with nodes_lock:
        n = current()
        if n and n["state"] == "syncing":
            n["state"] = "alive"
            log.info("node %s (shard %s) is ALIVE", node_id, shard)


def _monitor():
    while True:
        time.sleep(0.5)
        now = time.time()
        with nodes_lock:
            for n in nodes.values():
                if n["state"] != "dead" and now - n["last_seen"] > HEARTBEAT_TIMEOUT:
                    n["state"] = "dead"
                    log.warning("node %s (shard %s) DEAD: no heartbeat for %.1fs", n["node_id"], n["shard"],
                                now - n["last_seen"])


@asynccontextmanager
async def lifespan(_):
    anyio.to_thread.current_default_thread_limiter().total_tokens = THREADPOOL_SIZE
    threading.Thread(target=_monitor, daemon=True, name="monitor").start()
    yield


app = FastAPI(title="Coordinator", lifespan=lifespan)


# Node registry.
class RegisterBody(BaseModel):
    node_id: str
    shard: int = Field(ge=0)
    url: str
    boot_id: str = ""
    max_version: int = 0


class HeartbeatBody(BaseModel):
    node_id: str
    boot_id: str = ""


@app.post("/internal/nodes/register")
def register(b: RegisterBody):
    if b.shard >= SHARD_COUNT:
        raise HTTPException(400, f"shard must be < {SHARD_COUNT}")
    with nodes_lock:
        prev = nodes.get(b.node_id)
        if prev and prev["shard"] != b.shard:
            raise HTTPException(409, f"node {b.node_id} is registered for shard {prev['shard']}")
        nodes[b.node_id] = {"node_id": b.node_id, "shard": b.shard, "url": b.url.rstrip("/"),
                            "boot_id": b.boot_id, "state": "joining", "last_seen": time.time(),
                            "registered_at": time.time(),
                            "sync_running": prev["sync_running"] if prev else False,
                            "resync": prev["resync"] if prev else False}
    _observe_version(b.shard, b.max_version)
    log.info("node %s registered for shard %s at %s (boot %s, max v%d)", b.node_id, b.shard, b.url,
             b.boot_id[:8], b.max_version)
    _begin_sync(b.node_id)
    return {"status": "registered", "shard": b.shard}


@app.post("/internal/nodes/heartbeat")
def heartbeat(b: HeartbeatBody):
    with nodes_lock:
        n = nodes.get(b.node_id)
        if not n:
            raise HTTPException(404, "unknown node - register first")
        if b.boot_id and n["boot_id"] and b.boot_id != n["boot_id"]:
            raise HTTPException(409, "unknown incarnation - register again")
        n["last_seen"] = time.time()
        recovered = n["state"] == "dead"
    if recovered:
        log.info("node %s is back (heartbeat) - starting resync", b.node_id)
        _begin_sync(b.node_id)
    return {"ok": True}


@app.get("/internal/nodes")
def list_nodes():
    now = time.time()
    with nodes_lock:
        out = [{"node_id": n["node_id"], "shard": n["shard"], "url": n["url"], "state": n["state"],
                "boot_id": n["boot_id"][:8], "heartbeat_age_s": round(now - n["last_seen"], 1)}
               for n in nodes.values()]
    out.sort(key=lambda n: (n["shard"], n["node_id"]))
    primary = {}
    for n in out:
        if n["state"] == "alive":
            primary.setdefault(n["shard"], n["node_id"])
    for n in out:
        n["role"] = "primary" if primary.get(n["shard"]) == n["node_id"] else "replica"
    return {"shard_count": SHARD_COUNT, "nodes": out}


# Data plane.
class PutBody(BaseModel):
    value: dict


class CasBody(BaseModel):
    expected: dict = {}
    update: dict


def _send(t: dict, key: str, value: Optional[dict], version: int, deleted: bool, retries: int = NODE_RETRIES):
    if deleted:
        return _rpc(t, "DELETE", f"/internal/data/{_k(key)}", retries=retries, params={"version": version})
    return _rpc(t, "PUT", f"/internal/data/{_k(key)}", retries=retries, json={"value": value, "version": version})


def _write(key: str, value: Optional[dict], deleted: bool = False) -> dict:
    shard = shard_of(key)
    with gates[shard].shared():
        version = next_version()
        targets = shard_nodes(shard, {"alive", "syncing"})
        if not targets:
            raise HTTPException(503, f"no available storage node for shard {shard}")
        responses = list(_pool.map(lambda t: _send(t, key, value, version, deleted), targets))
        ok = applied = 0
        for t, r in zip(targets, responses):
            if r is None:
                continue
            if r.status_code != 200:
                mark_dead(t["node_id"], f"write rejected ({r.status_code})", t["boot_id"])
                continue
            ok += 1
            applied += bool(r.json().get("applied", True))
        if ok == 0:
            raise HTTPException(503, f"all nodes of shard {shard} failed during write")
        if applied == 0:
            log.error("write %s v%d ignored by every replica as older than stored data", key, version)
            raise HTTPException(503, "write rejected as stale by storage (version/clock problem)")
        _observe_version(shard, version)
    return {"shard": shard, "replicas_written": ok, "replicas_targeted": len(targets), "version": version}


def _repair(key: str, best: dict, stale: list[dict]):
    for t in stale:
        r = _send(t, key, best["value"], best["version"], best["deleted"], retries=0)
        if r is not None and r.ok:
            log.info("read-repair %s on %s -> v%d", key, t["node_id"], best["version"])


def _read(key: str) -> Optional[dict]:
    # Version-aware read across alive replicas; the newest live record or None is returned.
    shard = shard_of(key)
    candidates = shard_nodes(shard, {"alive"})
    if not candidates:
        raise HTTPException(503, f"no available storage node for shard {shard}")
    path = f"/internal/data/{_k(key)}"
    responses = list(_pool.map(lambda t: _rpc(t, "GET", path, params={"include_deleted": "true"}), candidates))
    results = []
    for t, r in zip(candidates, responses):
        if r is None:
            continue
        if r.status_code == 200:
            results.append((t, r.json()))
        elif r.status_code == 404:
            results.append((t, None))
        else:   # Non-active responses (e.g. 503 after restart) are ignored until re-registration.
            log.info("ignoring read answer %s from %s", r.status_code, t["node_id"])
    if not results:
        raise HTTPException(503, f"no storage node of shard {shard} answered the read")
    best = max((rec for _, rec in results if rec), key=lambda rec: rec["version"], default=None)
    if best:
        stale = [t for t, rec in results if rec is None or rec["version"] < best["version"]]
        if stale:
            _bg.submit(_repair, key, best, stale)
    if best is None or best.get("deleted"):
        return None
    return best


@app.put("/internal/data/{key}")
def put_data(key: str, body: PutBody):
    with key_lock(key):
        return _write(key, body.value)


@app.get("/internal/data/{key}")
def get_data(key: str):
    rec = _read(key)
    if rec is None:
        raise HTTPException(404, "key not found")
    return {"key": key, "value": rec["value"], "version": rec["version"], "node": rec.get("node"),
            "shard": shard_of(key)}


@app.delete("/internal/data/{key}")
def delete_data(key: str):
    with key_lock(key):
        if _read(key) is None:
            raise HTTPException(404, "key not found")
        return _write(key, None, deleted=True)


@app.post("/internal/data/{key}/cas")
def cas(key: str, body: CasBody):
    with key_lock(key):
        cur = _read(key)
        if cur is None:
            raise HTTPException(404, "key not found")
        val = cur["value"]
        for field, exp in body.expected.items():
            allowed = exp if isinstance(exp, list) else [exp]
            if val.get(field) not in allowed:
                return JSONResponse(status_code=409, content={"applied": False, "value": val})
        new = {**val, **body.update}
        info = _write(key, new)
        return {"applied": True, "value": new, **info}


@app.get("/internal/scan")
def scan(prefix: str = ""):
    # All shards are scanned in parallel and alive replicas are merged by newest version.
    targets = [(s, t) for s in range(SHARD_COUNT) for t in shard_nodes(s, {"alive"})]
    responses = list(_pool.map(
        lambda st: (st[0], _rpc(st[1], "GET", "/internal/scan", timeout=NODE_TIMEOUT * 2,
                                params={"prefix": prefix, "include_deleted": "true"})),
        targets,
    ))
    by_shard: dict[int, list] = {s: [] for s in range(SHARD_COUNT)}
    for s, r in responses:
        by_shard[s].append(r)

    items, unavailable = [], []
    for s in range(SHARD_COUNT):
        merged, got = {}, False
        for r in by_shard[s]:
            if r is None or r.status_code != 200:
                continue
            got = True
            for it in r.json()["items"]:
                if it["key"] not in merged or it["version"] > merged[it["key"]]["version"]:
                    merged[it["key"]] = it
        if not got:
            unavailable.append(s)
        items.extend({"key": it["key"], "value": it["value"], "version": it["version"]}
                     for it in merged.values() if not it.get("deleted"))
    return {"items": items, "unavailable_shards": unavailable}


# Observability helpers.
@app.get("/internal/route/{key}")
def route(key: str):
    s = shard_of(key)
    with nodes_lock:
        ns = [{"node_id": n["node_id"], "state": n["state"]} for n in nodes.values() if n["shard"] == s]
    return {"key": key, "hash_mod": s, "nodes": sorted(ns, key=lambda n: n["node_id"])}


@app.get("/internal/shards")
def shards():
    all_nodes = [(s, n) for s in range(SHARD_COUNT) for n in shard_nodes(s, {"alive", "syncing", "joining", "dead"})]

    def _fetch_stats(item):
        s, n = item
        info = {"node_id": n["node_id"], "state": n["state"], "stats": None}
        if n["state"] != "dead":
            try:
                info["stats"] = _http("GET", n["url"] + "/internal/stats", timeout=NODE_TIMEOUT).json()
            except (requests.RequestException, ValueError):
                pass
        return s, info

    results = list(_pool.map(_fetch_stats, all_nodes))
    by_shard: dict[int, list] = {s: [] for s in range(SHARD_COUNT)}
    for s, info in results:
        by_shard[s].append(info)
    return {"shards": [{"shard": s, "nodes": by_shard[s]} for s in range(SHARD_COUNT)]}


@app.get("/ready")
async def ready():
    return {"ready": True}


@app.get("/health")
async def health():
    # Async liveness check so responses are not blocked by worker threads.
    return {"status": "ok"}
