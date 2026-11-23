"""SQLite-backed versioned key/value storage node for a single shard replica.
Older writes are ignored (last-write-wins) and deletes are stored as tombstones.
Reads are gated with 503 until the node is synced and activated by the coordinator."""
import json
import logging
import os
import socket
import sqlite3
import threading
import time
import uuid
from contextlib import asynccontextmanager

import requests
from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel

NODE_ID = os.getenv("NODE_ID", socket.gethostname())
SHARD_ID = int(os.environ["SHARD_ID"])
NODE_URL = os.environ["NODE_URL"]
COORD = os.getenv("COORDINATOR_URL", "http://coordinator:8000").rstrip("/")
HB_INTERVAL = float(os.getenv("HEARTBEAT_INTERVAL", "1"))
DATA_DIR = os.getenv("DATA_DIR", "/data")
BOOT_ID = uuid.uuid4().hex

logging.basicConfig(level=logging.INFO, format=f"%(asctime)s [{NODE_ID}] %(message)s")
log = logging.getLogger("storage")

os.makedirs(DATA_DIR, exist_ok=True)
db = sqlite3.connect(os.path.join(DATA_DIR, "shard.db"), check_same_thread=False)
db.execute("PRAGMA journal_mode=WAL")
db.execute("PRAGMA synchronous=NORMAL")
db.execute("CREATE TABLE IF NOT EXISTS kv (key TEXT PRIMARY KEY, value TEXT, "
           "version INTEGER NOT NULL, deleted INTEGER NOT NULL DEFAULT 0)")
db.commit()
lock = threading.Lock()
active = threading.Event()          # Set by the coordinator once this node is synced.


def upsert(key: str, value: dict | None, version: int, deleted: bool) -> bool:
    # Stored unless older than the existing version; True is returned if applied.
    with lock:
        row = db.execute("SELECT version FROM kv WHERE key=?", (key,)).fetchone()
        if row and row[0] >= version:
            return row[0] == version
        db.execute("INSERT OR REPLACE INTO kv(key,value,version,deleted) VALUES(?,?,?,?)",
                   (key, json.dumps(value) if value is not None else None, version, int(deleted)))
        db.commit()
        return True


def max_version() -> int:
    with lock:
        return db.execute("SELECT COALESCE(MAX(version), 0) FROM kv").fetchone()[0]


def _register():
    while True:
        try:
            r = requests.post(f"{COORD}/internal/nodes/register",
                              json={"node_id": NODE_ID, "shard": SHARD_ID, "url": NODE_URL,
                                    "boot_id": BOOT_ID, "max_version": max_version()}, timeout=3)
            if r.ok:
                log.info("registered with coordinator (boot %s)", BOOT_ID[:8])
                return
            log.warning("register rejected: %s %s", r.status_code, r.text)
        except requests.RequestException:
            pass
        time.sleep(2)


def _heartbeat_loop():
    _register()
    while True:
        time.sleep(HB_INTERVAL)
        try:
            r = requests.post(f"{COORD}/internal/nodes/heartbeat",
                              json={"node_id": NODE_ID, "boot_id": BOOT_ID}, timeout=3)
            if r.status_code in (404, 409):   # Re-registration is triggered if the coordinator restarted or boot ID is stale.
                active.clear()
                _register()
        except requests.RequestException:
            pass


@asynccontextmanager
async def lifespan(_):
    threading.Thread(target=_heartbeat_loop, daemon=True).start()
    yield


app = FastAPI(title=f"Storage {NODE_ID}", lifespan=lifespan)


class PutBody(BaseModel):
    value: dict
    version: int


class SyncBody(BaseModel):
    peer_url: str
    since: int = 0


class ActivateBody(BaseModel):
    active: bool


def _require_active():
    if not active.is_set():
        raise HTTPException(503, "node not active (syncing or not registered)")


def _row(k, v, ver, d):
    return {"key": k, "value": json.loads(v) if v else None, "version": ver, "deleted": bool(d)}


@app.put("/internal/data/{key}")
def put(key: str, b: PutBody):
    applied = upsert(key, b.value, b.version, False)
    return {"stored": True, "applied": applied, "node": NODE_ID}


@app.get("/internal/data/{key}")
def get(key: str, include_deleted: bool = False):
    _require_active()
    with lock:
        row = db.execute("SELECT key, value, version, deleted FROM kv WHERE key=?", (key,)).fetchone()
    if not row or (row[3] and not include_deleted):
        raise HTTPException(404, "not found")
    return {**_row(*row), "node": NODE_ID}


@app.delete("/internal/data/{key}")
def delete(key: str, version: int):
    applied = upsert(key, None, version, True)
    return {"deleted": True, "applied": applied, "node": NODE_ID}


@app.get("/internal/scan")
def scan(prefix: str = "", include_deleted: bool = False):
    _require_active()
    like = prefix.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
    with lock:
        rows = db.execute("SELECT key, value, version, deleted FROM kv WHERE key LIKE ? ESCAPE '\\'"
                          + ("" if include_deleted else " AND deleted=0"), (like,)).fetchall()
    return {"items": [_row(*r) for r in rows]}


@app.get("/internal/dump")
def dump(since: int = 0):
    with lock:
        rows = db.execute("SELECT key, value, version, deleted FROM kv WHERE version > ?", (since,)).fetchall()
    return {"rows": [_row(*r) for r in rows]}


@app.post("/internal/sync")
def sync(b: SyncBody):
    # Snapshot or delta is pulled from a peer replica and merged using last-write-wins.
    r = requests.get(b.peer_url.rstrip("/") + "/internal/dump", params={"since": b.since}, timeout=60)
    r.raise_for_status()
    rows = r.json()["rows"]
    changed = 0
    with lock:
        try:
            for x in rows:
                cur = db.execute("SELECT version FROM kv WHERE key=?", (x["key"],)).fetchone()
                if cur is None or cur[0] < x["version"]:
                    val = json.dumps(x["value"]) if x["value"] is not None else None
                    db.execute("INSERT OR REPLACE INTO kv(key,value,version,deleted) VALUES(?,?,?,?)",
                               (x["key"], val, x["version"], int(x["deleted"])))
                    changed += 1
            if changed:
                db.commit()
        except Exception:
            db.rollback()
            raise
    log.info("sync from %s: %d rows received, %d applied", b.peer_url, len(rows), changed)
    return {"received": len(rows), "applied": changed, "max_version": max_version()}


@app.post("/internal/activate")
def activate(b: ActivateBody):
    if b.active:
        active.set()
    else:
        active.clear()
    log.info("node %s", "ACTIVE (serving reads)" if b.active else "inactive (syncing)")
    return {"active": active.is_set(), "node": NODE_ID}


@app.get("/internal/stats")
def stats():
    with lock:
        reqs, ress, total, mver = db.execute(
            "SELECT "
            "COALESCE(SUM(CASE WHEN deleted=0 AND key LIKE 'req:%' THEN 1 ELSE 0 END), 0), "
            "COALESCE(SUM(CASE WHEN deleted=0 AND key LIKE 'res:%' THEN 1 ELSE 0 END), 0), "
            "COALESCE(SUM(CASE WHEN deleted=0 THEN 1 ELSE 0 END), 0), "
            "COALESCE(MAX(version), 0) "
            "FROM kv"
        ).fetchone()
    return {"node": NODE_ID, "shard": SHARD_ID, "requests": reqs, "resources": ress,
            "total": total, "max_version": mver, "boot_id": BOOT_ID, "active": active.is_set()}


@app.get("/internal/ready")
async def ready():
    # Readiness is reported only after the node is synced and activated.
    if not active.is_set():
        return JSONResponse(status_code=503, content={"ready": False, "node": NODE_ID})
    return {"ready": True, "node": NODE_ID}


@app.get("/health")
async def health():
    # Liveness probe indicating the process is running.
    return {"status": "ok", "node": NODE_ID, "shard": SHARD_ID, "active": active.is_set()}
