"""Integration tests run against a live stack via BASE=http://localhost:8080 pytest tests/test_integration.py.
Failure and scaling scenarios are driven separately by scripts/demo_failure_*.sh."""
import os
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

import pytest
import requests

BASE = os.getenv("BASE", "http://localhost:8080")
try:
    requests.get(BASE + "/health", timeout=2)
except Exception:  # noqa: BLE001
    pytest.skip("system not running", allow_module_level=True)

J = {"content-type": "application/json"}


def post(p, body):
    return requests.post(BASE + p, json=body, headers=J, timeout=20)


def wait_status(rid, want, secs=30):
    end = time.time() + secs
    d = {}
    while time.time() < end:
        d = requests.get(f"{BASE}/requests/{rid}").json()
        if d["status"] in want:
            return d
        time.sleep(0.5)
    return d


def test_create_get_update_and_errors():
    loc = f"TestTown-A-{uuid.uuid4().hex[:8]}"
    r = post("/requests", {"type": "medicine", "location": loc, "details": "insulin"})
    assert r.status_code == 201
    body = r.json()
    rid = body["id"]
    assert body["requestId"] == rid and "createdAt" in body
    assert requests.get(f"{BASE}/requests/{rid}").status_code == 200
    u = requests.put(f"{BASE}/requests/{rid}/status", json={"status": "cancelled"})
    assert u.status_code == 200 and u.json()["status"] == "CANCELLED"
    assert requests.put(f"{BASE}/requests/{rid}/status", json={"status": "bogus"}).status_code == 400
    assert requests.get(BASE + "/requests/not-a-uuid").status_code == 400
    assert requests.get(f"{BASE}/requests/{uuid.uuid4()}").status_code == 404
    assert post("/requests", {"type": "pizza", "location": "x"}).status_code == 400
    assert requests.put(f"{BASE}/requests/{uuid.uuid4()}/status", json={"status": "CANCELLED"}).status_code == 404


def test_resource_register_list_update():
    loc = f"TestTown-B-{uuid.uuid4().hex[:8]}"
    r = post("/resources", {"type": "shelter", "location": loc, "availability": True})
    assert r.status_code == 201
    body = r.json()
    rid = body["id"]
    assert body["resourceId"] == rid and "createdAt" in body
    assert rid in [x["id"] for x in requests.get(BASE + "/resources?type=shelter").json()]
    u = requests.put(f"{BASE}/resources/{rid}/status", json={"status": "UNAVAILABLE"}).json()
    assert u["availability"] is False


def test_async_match_and_completion_frees_resource():
    loc = f"TestTown-C-{uuid.uuid4().hex[:8]}"
    res = post("/resources", {"type": "water", "location": loc}).json()
    req = post("/requests", {"type": "water", "location": loc}).json()
    d = wait_status(req["id"], {"MATCHED"})
    assert d["status"] == "MATCHED" and d["assigned_resource"] == res["id"]
    # An assigned resource cannot be manually marked AVAILABLE while the request is MATCHED.
    assert requests.put(f"{BASE}/resources/{res['id']}/status", json={"status": "AVAILABLE"}).status_code == 409
    requests.put(f"{BASE}/requests/{req['id']}/status", json={"status": "COMPLETED"})
    assert requests.get(f"{BASE}/resources/{res['id']}").json()["status"] == "AVAILABLE"


def test_concurrent_requests_never_share_a_resource():
    loc = f"TestTown-D-{uuid.uuid4().hex[:8]}"
    for _ in range(5):
        post("/resources", {"type": "food", "location": loc})
    with ThreadPoolExecutor(10) as ex:
        ids = list(ex.map(lambda _: post("/requests", {"type": "food", "location": loc}).json()["id"], range(10)))
    docs = [wait_status(i, {"MATCHED", "UNMATCHED"}, 40) for i in ids]
    matched = [d["assigned_resource"] for d in docs if d["status"] == "MATCHED"]
    assert len(matched) == len(set(matched)) == 5


def test_unmatched_request_gets_matched_once_resource_appears():
    loc = f"TestTown-E-{uuid.uuid4().hex[:8]}"
    rid = post("/requests", {"type": "transportation", "location": loc}).json()["id"]
    time.sleep(1)
    assert requests.post(f"{BASE}/match/{rid}").status_code == 409      # 409 is returned when no resource is available.
    assert requests.post(f"{BASE}/match/{uuid.uuid4()}").status_code == 404  # 404 is returned only for missing request IDs.
    post("/resources", {"type": "transportation", "location": loc})
    assert wait_status(rid, {"MATCHED"}, 30)["status"] == "MATCHED"     # Matched via the retry queue or reconciler.
