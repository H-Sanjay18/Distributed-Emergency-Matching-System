"""Nearest available resource of the same type is matched and claimed atomically via CAS.
Orphaned claims are finalized first, candidates beyond MAX_DISTANCE_KM are excluded,
and claimed resources are released if another worker wins the request update."""
import math
import os
from typing import Optional

from common.coordinator_client import CoordinatorClient
from common.util import now_iso

MAX_DISTANCE_KM = float(os.getenv("MAX_DISTANCE_KM", "100"))


class NotFound(Exception):
    pass


def _norm(loc) -> dict:
    if isinstance(loc, str):
        return {"name": loc.strip().lower()}
    d = dict(loc)
    if d.get("name"):
        d["name"] = str(d["name"]).strip().lower()
    return d


def haversine_km(lat1, lon1, lat2, lon2) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dphi, dlmb = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dphi / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dlmb / 2) ** 2
    return 6371.0 * 2 * math.asin(math.sqrt(a))


def distance_km(a, b) -> Optional[float]:
    a, b = _norm(a), _norm(b)
    if all(k in x for x in (a, b) for k in ("lat", "lon")):
        return haversine_km(a["lat"], a["lon"], b["lat"], b["lon"])
    if a.get("name") and a.get("name") == b.get("name"):
        return 0.0
    return None


def _finalize_request(client: CoordinatorClient, rkey: str, skey: str, request_id: str, r: dict, d: float,
                      worker: str) -> dict:
    ts = now_iso()
    ok, cur = client.cas(rkey, {"status": ["PENDING", "UNMATCHED"]},
                         {"status": "MATCHED", "assigned_resource": r["id"], "matched_at": ts,
                          "matched_by": worker, "match_distance_km": round(d, 2), "updated_at": ts})
    if ok:
        return {"result": "matched", "request": cur,
                "resource": {**r, "status": "ASSIGNED", "availability": False, "assigned_request": request_id},
                "distance_km": round(d, 2)}
    client.cas(skey, {"assigned_request": request_id},
               {"status": "AVAILABLE", "availability": True, "assigned_request": None, "updated_at": ts})
    if cur and cur.get("status") == "CANCELLED":
        return {"result": "cancelled", "request": cur}
    return {"result": "already_matched", "request": cur}


def match_request(client: CoordinatorClient, request_id: str, worker: str) -> dict:
    rkey = f"req:{request_id}"
    req = client.get(rkey)
    if req is None:
        raise NotFound(request_id)
    if req["status"] in ("MATCHED", "IN_PROGRESS", "COMPLETED"):
        return {"result": "already_matched", "request": req}
    if req["status"] == "CANCELLED":
        return {"result": "cancelled", "request": req}

    resources, _ = client.scan("res:")

    # Step 1: any orphaned claim from a prior interrupted attempt is finalized first.
    for r in resources:
        if r.get("status") == "ASSIGNED" and r.get("assigned_request") == request_id:
            d = distance_km(req["location"], r["location"]) or 0.0
            return _finalize_request(client, rkey, f"res:{r['id']}", request_id, r, d, worker)

    # Step 2: available candidates within range are gathered and sorted.
    cands = []
    for r in resources:
        if r.get("type") != req["type"] or r.get("status") != "AVAILABLE" or not r.get("availability"):
            continue
        d = distance_km(req["location"], r["location"])
        if d is None or d > MAX_DISTANCE_KM:
            continue
        cands.append((d, r.get("created_at", ""), r))
    cands.sort(key=lambda c: (c[0], c[1]))

    # Step 3: a resource is claimed atomically via CAS and bound to the request.
    for d, _, r in cands:
        skey = f"res:{r['id']}"
        claimed, _ = client.cas(skey, {"status": "AVAILABLE"},
                                {"status": "ASSIGNED", "availability": False,
                                 "assigned_request": request_id, "updated_at": now_iso()})
        if not claimed:
            continue                                  # Already claimed by another worker; next candidate is tried.
        return _finalize_request(client, rkey, skey, request_id, r, d, worker)
    return {"result": "no_match", "request": req}
