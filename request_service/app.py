"""Client-facing REST API for emergency requests and resources.
Records are stored through the coordinator, new requests are queued to RabbitMQ,
and synchronous match calls are proxied to the matching service."""
import logging
import os
import socket
import uuid
from typing import Optional, Union
from urllib.parse import quote

import requests
from fastapi import FastAPI, HTTPException
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from pydantic import BaseModel, field_validator

from common.coordinator_client import CoordinatorClient, StorageError, StorageUnavailable
from common.mq import MQUnavailable, Publisher, RK_MATCH
from common.util import (HOLDING_STATUSES, MANUAL_RESOURCE_STATUSES, REQUEST_STATUSES,
                         REQUEST_TRANSITIONS, RESOURCE_STATUSES, VALID_TYPES, is_uuid, now_iso)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [request-service] %(message)s")
log = logging.getLogger("request-service")

POD = socket.gethostname()
MATCHING_URL = os.getenv("MATCHING_URL", "http://matching-service:8000").rstrip("/")
COORD_URL = os.getenv("COORDINATOR_URL", "http://coordinator:8000").rstrip("/")
SHARD_COUNT = int(os.getenv("SHARD_COUNT", "3"))
store = CoordinatorClient()
publisher = Publisher()

app = FastAPI(title="Emergency Request Service")


# Validation and normalization.
def _check_location(v):
    if isinstance(v, str):
        if not v.strip():
            raise ValueError("location must not be empty")
        return v.strip()
    if isinstance(v, dict):
        if "lat" in v or "lon" in v:
            try:
                lat, lon = float(v["lat"]), float(v["lon"])
            except (KeyError, TypeError, ValueError):
                raise ValueError("geo location needs numeric lat and lon")
            if not (-90 <= lat <= 90 and -180 <= lon <= 180):
                raise ValueError("lat/lon out of range")
            v = {**v, "lat": lat, "lon": lon}
        elif not str(v.get("name", "")).strip():
            raise ValueError("location object needs lat+lon or a name")
        return v
    raise ValueError("location must be a string or an object {lat, lon, name?}")


def _check_type(v: str):
    v = v.strip().lower()
    if v not in VALID_TYPES:
        raise ValueError(f"type must be one of {sorted(VALID_TYPES)}")
    return v


def _check_uuid(val: str, name: str = "id") -> str:
    if not is_uuid(val):
        raise HTTPException(400, f"invalid {name} format (expected UUID)")
    return val


def _enrich_request(doc: Optional[dict]) -> Optional[dict]:
    if doc is None:
        return None
    rid = doc.get("id") or doc.get("requestId")
    created = doc.get("created_at") or doc.get("createdAt")
    return {**doc, "id": rid, "requestId": rid, "created_at": created, "createdAt": created}


def _enrich_resource(doc: Optional[dict]) -> Optional[dict]:
    if doc is None:
        return None
    rid = doc.get("id") or doc.get("resourceId")
    created = doc.get("created_at") or doc.get("createdAt")
    return {**doc, "id": rid, "resourceId": rid, "created_at": created, "createdAt": created}


class RequestIn(BaseModel):
    type: str
    location: Union[str, dict]
    details: str = ""

    _t = field_validator("type")(_check_type)
    _l = field_validator("location")(_check_location)


class ResourceIn(BaseModel):
    type: str
    location: Union[str, dict]
    availability: bool = True
    name: Optional[str] = None

    _t = field_validator("type")(_check_type)
    _l = field_validator("location")(_check_location)


class StatusIn(BaseModel):
    status: str


@app.exception_handler(RequestValidationError)
async def _validation(_, exc: RequestValidationError):
    return JSONResponse(status_code=400, content={"detail": [
        {"field": ".".join(str(x) for x in e["loc"][1:]), "message": e["msg"]} for e in exc.errors()]})


@app.exception_handler(StorageUnavailable)
async def _storage_down(_, exc: StorageUnavailable):
    return JSONResponse(status_code=503, content={"detail": f"storage unavailable: {exc}"})


@app.exception_handler(StorageError)
async def _storage_err(_, exc: StorageError):
    return JSONResponse(status_code=502, content={"detail": f"storage error: {exc}"})


# Request endpoints.
@app.post("/requests", status_code=201)
def create_request(body: RequestIn):
    rid = str(uuid.uuid4())
    ts = now_iso()
    doc = {"id": rid, "requestId": rid, "type": body.type, "location": body.location, "details": body.details,
           "status": "PENDING", "created_at": ts, "createdAt": ts, "assigned_resource": None}
    store.put(f"req:{rid}", doc)
    try:
        publisher.publish(RK_MATCH, {"request_id": rid, "type": body.type}, headers={"x-attempts": 0})
    except MQUnavailable as e:
        log.error("publish failed for %s: %s", rid, e)
        return JSONResponse(status_code=503, content={
            "detail": "request stored but message broker unavailable; background reconciler or POST /match/{id} will process it",
            "id": rid, "request_id": rid, "requestId": rid})
    log.info("request %s (%s) created and queued", rid, body.type)
    return doc


@app.get("/requests/{rid}")
def get_request(rid: str):
    _check_uuid(rid, "requestId")
    doc = store.get(f"req:{rid}")
    if doc is None:
        raise HTTPException(404, "request not found")
    return _enrich_request(doc)


@app.get("/requests")
def list_requests(response: Response, status: Optional[str] = None, type: Optional[str] = None):
    items, unavailable = store.scan("req:")
    if len(unavailable) >= SHARD_COUNT and not items:
        raise StorageUnavailable("all storage shards unavailable")
    items = [_enrich_request(i) for i in items]
    if status:
        items = [i for i in items if i["status"] == status.upper()]
    if type:
        items = [i for i in items if i["type"] == type.lower()]
    if unavailable:
        response.headers["X-Unavailable-Shards"] = ",".join(map(str, unavailable))
    return sorted(items, key=lambda i: i.get("created_at") or "")


@app.put("/requests/{rid}/status")
def update_request_status(rid: str, body: StatusIn):
    _check_uuid(rid, "requestId")
    target = body.status.strip().upper()
    if target not in REQUEST_STATUSES:
        raise HTTPException(400, f"status must be one of {sorted(REQUEST_STATUSES)}")
    if target in ("MATCHED", "UNMATCHED"):
        raise HTTPException(409, f"status {target} is managed by the matching service")

    for _ in range(5):
        cur = store.get(f"req:{rid}")
        if cur is None:
            raise HTTPException(404, "request not found")
        cur_status = cur["status"]
        if cur_status == target:
            return _enrich_request(cur)
        allowed = REQUEST_TRANSITIONS.get(cur_status, set())
        if target not in allowed:
            raise HTTPException(409, f"invalid status transition {cur_status} -> {target}")

        prev_res = cur.get("assigned_resource")
        ts = now_iso()
        update = {"status": target, "updated_at": ts}
        if target == "PENDING":
            update["assigned_resource"] = None
        ok, doc = store.cas(f"req:{rid}", {"status": cur_status}, update)
        if not ok:
            continue

        # The assigned resource is freed when a holding request is completed, cancelled, or re-queued.
        if cur_status in HOLDING_STATUSES and prev_res and target in ("COMPLETED", "CANCELLED", "PENDING"):
            store.cas(f"res:{prev_res}", {"assigned_request": rid},
                      {"status": "AVAILABLE", "availability": True, "assigned_request": None, "updated_at": ts})

        # The request is re-queued for matching when moved back to PENDING.
        if target == "PENDING":
            try:
                publisher.publish(RK_MATCH, {"request_id": rid, "type": doc.get("type")}, headers={"x-attempts": 0})
            except MQUnavailable as e:
                log.warning("re-publish on PENDING transition failed for %s: %s (reconciler will retry)", rid, e)
        return _enrich_request(doc)
    raise HTTPException(409, "concurrent status modification; retry")


# Resource endpoints.
@app.post("/resources", status_code=201)
def register_resource(body: ResourceIn):
    rid = str(uuid.uuid4())
    ts = now_iso()
    doc = {"id": rid, "resourceId": rid, "type": body.type, "location": body.location, "name": body.name,
           "availability": body.availability, "status": "AVAILABLE" if body.availability else "UNAVAILABLE",
           "assigned_request": None, "created_at": ts, "createdAt": ts}
    store.put(f"res:{rid}", doc)
    return doc


@app.get("/resources")
def list_resources(response: Response, status: Optional[str] = None, type: Optional[str] = None):
    items, unavailable = store.scan("res:")
    if len(unavailable) >= SHARD_COUNT and not items:
        raise StorageUnavailable("all storage shards unavailable")
    items = [_enrich_resource(i) for i in items]
    if status:
        items = [i for i in items if i["status"] == status.upper()]
    if type:
        items = [i for i in items if i["type"] == type.lower()]
    if unavailable:
        response.headers["X-Unavailable-Shards"] = ",".join(map(str, unavailable))
    return sorted(items, key=lambda i: i.get("created_at") or "")


@app.get("/resources/{rid}")
def get_resource(rid: str):
    _check_uuid(rid, "resourceId")
    doc = store.get(f"res:{rid}")
    if doc is None:
        raise HTTPException(404, "resource not found")
    return _enrich_resource(doc)


@app.put("/resources/{rid}/status")
def update_resource_status(rid: str, body: StatusIn):
    _check_uuid(rid, "resourceId")
    status = body.status.strip().upper()
    if status not in RESOURCE_STATUSES:
        raise HTTPException(400, f"status must be one of {sorted(RESOURCE_STATUSES)}")
    if status not in MANUAL_RESOURCE_STATUSES:
        raise HTTPException(409, "status ASSIGNED cannot be set manually; use POST /match/{requestId}")
    update = {"status": status, "availability": status == "AVAILABLE", "assigned_request": None,
              "updated_at": now_iso()}
    ok, doc = store.cas(f"res:{rid}", {"status": sorted(MANUAL_RESOURCE_STATUSES)}, update)
    if doc is None:
        raise HTTPException(404, "resource not found")
    if not ok:
        raise HTTPException(409, f"resource is currently ASSIGNED to request {doc.get('assigned_request')}; "
                                 "complete or cancel the request first")
    return _enrich_resource(doc)


# Matching proxy endpoint.
@app.post("/match/{request_id}")
def match(request_id: str):
    _check_uuid(request_id, "requestId")
    try:
        r = requests.post(f"{MATCHING_URL}/match/{quote(request_id, safe='')}", timeout=20)
    except requests.RequestException as e:
        raise HTTPException(503, f"matching service unavailable: {e.__class__.__name__}")
    try:
        payload = r.json()
    except ValueError:
        raise HTTPException(502, f"invalid response from matching service (HTTP {r.status_code})")
    if isinstance(payload, dict):
        if "request" in payload and isinstance(payload["request"], dict):
            payload["request"] = _enrich_request(payload["request"])
        if "resource" in payload and isinstance(payload["resource"], dict):
            payload["resource"] = _enrich_resource(payload["resource"])
    return JSONResponse(status_code=r.status_code, content=payload)


# Operational and demo helpers.
def _proxy(path: str):
    try:
        r = requests.get(COORD_URL + path, timeout=10)
        r.raise_for_status()
        return r.json()
    except requests.RequestException as e:
        raise HTTPException(503, f"coordinator unavailable: {e.__class__.__name__}")
    except ValueError:
        raise HTTPException(502, "invalid response from coordinator")


@app.get("/admin/nodes")
def admin_nodes():
    return _proxy("/internal/nodes")


@app.get("/admin/shards")
def admin_shards():
    return _proxy("/internal/shards")


@app.get("/admin/route/{key}")
def admin_route(key: str):
    return _proxy(f"/internal/route/{quote(key, safe=':')}")


@app.get("/ready")
async def ready():
    return {"ready": True, "pod": POD}


@app.get("/health")
async def health():
    return {"status": "ok", "pod": POD}
