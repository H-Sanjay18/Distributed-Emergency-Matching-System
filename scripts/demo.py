#!/usr/bin/env python3
"""Demo driver run via: BASE=http://localhost:8080 python scripts/demo.py <command>.
Supported commands: basic, burst [N], distribution, seed [N], and check."""
import json
import os
import sys
import time
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

import requests

BASE = os.getenv("BASE", "http://localhost:8080").rstrip("/")
IDS = "/tmp/seed_ids.json"
TYPES = ["water", "food", "medicine", "transportation", "shelter"]
CITIES = [{"name": "Bengaluru", "lat": 12.97, "lon": 77.59}, {"name": "Mysuru", "lat": 12.30, "lon": 76.64},
          {"name": "Chennai", "lat": 13.08, "lon": 80.27}]


def api(method, path, **kw):
    r = requests.request(method, BASE + path, timeout=30, **kw)
    return r.status_code, (r.json() if r.content else None)


def show(title, code, body):
    print(f"\n== {title}  [HTTP {code}]\n{json.dumps(body, indent=2)[:1200]}")


def basic():
    code, res = api("POST", "/resources", json={"type": "water", "location": {"name": "Bengaluru", "lat": 12.96, "lon": 77.60},
                                               "availability": True, "name": "NGO water tanker"})
    show("registerResource", code, res)
    code, req = api("POST", "/requests", json={"type": "water", "location": {"name": "Bengaluru", "lat": 12.97, "lon": 77.59},
                                              "details": "Flooded street, 20 people need drinking water"})
    show("createRequest", code, req)
    show("getRequest", *api("GET", f"/requests/{req['id']}"))
    time.sleep(2)
    show("getRequest after async matching", *api("GET", f"/requests/{req['id']}"))
    show("match (sync) - already matched is idempotent", *api("POST", f"/match/{req['id']}"))
    show("updateStatus IN_PROGRESS", *api("PUT", f"/requests/{req['id']}/status", json={"status": "IN_PROGRESS"}))
    show("updateStatus COMPLETED (frees the resource)", *api("PUT", f"/requests/{req['id']}/status", json={"status": "COMPLETED"}))
    show("resource after completion", *api("GET", f"/resources/{res['id']}"))
    show("invalid request -> 400", *api("POST", "/requests", json={"type": "pizza", "location": ""}))
    show("unknown id -> 404", *api("GET", f"/requests/{uuid.uuid4()}"))


def distribution():
    _, d = api("GET", "/admin/shards")
    print("\nshard  node         state    requests resources")
    for s in d["shards"]:
        for n in s["nodes"]:
            st = n["stats"] or {}
            print(f"  {s['shard']}    {n['node_id']:<12} {n['state']:<8} {st.get('requests','-'):>8} {st.get('resources','-'):>9}")


def burst(n=30):
    with ThreadPoolExecutor(10) as ex:
        list(ex.map(lambda i: api("POST", "/resources", json={"type": "water", "location": CITIES[i % 3]}), range(n)))
    t0 = time.time()
    with ThreadPoolExecutor(10) as ex:
        reqs = list(ex.map(lambda i: api("POST", "/requests", json={"type": "water", "location": CITIES[i % 3],
                                                                    "details": f"burst {i}"})[1], range(n)))
    print(f"submitted {n} requests in {time.time()-t0:.2f}s (HTTP returns before matching - asynchronous)")
    ids = [r["id"] for r in reqs]
    while time.time() - t0 < 60:
        docs = [api("GET", f"/requests/{i}")[1] for i in ids]
        c = Counter(d["status"] for d in docs)
        print(f"  t={time.time()-t0:5.1f}s {dict(c)}")
        if c.get("PENDING", 0) == 0:
            break
        time.sleep(2)
    print("processed by matcher pods:", dict(Counter(d.get("matched_by") for d in docs)))
    assigned = [d["assigned_resource"] for d in docs if d["status"] == "MATCHED"]
    print("distinct resources assigned:", len(set(assigned)), "of", len(assigned), "matched (must be equal)")
    assert len(set(assigned)) == len(assigned), "double assignment detected!"
    distribution()


def seed(n=30):
    ids = {"requests": [], "resources": []}
    for i in range(n):
        ids["resources"].append(api("POST", "/resources", json={"type": TYPES[i % 5], "location": CITIES[i % 3]})[1]["id"])
        ids["requests"].append(api("POST", "/requests", json={"type": TYPES[i % 5], "location": CITIES[i % 3]})[1]["id"])
    with open(IDS, "w") as f:
        json.dump(ids, f)
    print(f"seeded {n} requests and {n} resources -> {IDS}")
    distribution()


def check():
    with open(IDS) as f:
        ids = json.load(f)
    bad = 0
    for kind, path in (("requests", "/requests/"), ("resources", "/resources/")):
        for i in ids[kind]:
            try:
                code, _ = api("GET", path + i)
            except Exception as e:  # noqa: BLE001
                code = str(e)
            if code != 200:
                bad += 1
                print("  FAIL", kind, i, code)
    total = len(ids["requests"]) + len(ids["resources"])
    print(f"readable: {total-bad}/{total}")
    distribution()
    if bad:
        sys.exit(1)


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "basic"
    arg = [int(sys.argv[2])] if len(sys.argv) > 2 else []
    {"basic": basic, "burst": burst, "distribution": distribution, "seed": seed, "check": check}[cmd](*arg)
