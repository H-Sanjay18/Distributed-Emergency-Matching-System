# Matching service: RabbitMQ consumer, background reconciler, and synchronous /match endpoint.
import json
import logging
import os
import socket
import threading
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse

from common.coordinator_client import CoordinatorClient, StorageError, StorageUnavailable
from common.mq import (EXCHANGE, MQUnavailable, Publisher, RK_DEAD, RK_MATCH, RK_RETRY,
                       consume_forever, consumer_connected, props)
from common.util import HOLDING_STATUSES, is_uuid, now_iso, older_than
from matching_service.matcher import NotFound, distance_km, match_request

logging.basicConfig(level=logging.INFO, format="%(asctime)s [matching-service] %(message)s")
log = logging.getLogger("matching-service")

WORKER = socket.gethostname()
MAX_ATTEMPTS = int(os.getenv("MAX_MATCH_ATTEMPTS", "5"))
MATCH_DELAY_MS = int(os.getenv("MATCH_DELAY_MS", "0"))   # Artificial delay added for demos.
RECONCILE_INTERVAL_S = float(os.getenv("RECONCILE_INTERVAL_S", "10"))
STUCK_PENDING_S = float(os.getenv("STUCK_PENDING_S", "40"))

client = CoordinatorClient()
publisher = Publisher()


def _republish_or_dlq(ch, body: bytes, attempts: int, reason: str, rid: str | None = None):
    if attempts + 1 >= MAX_ATTEMPTS:
        log.warning("request %s exhausted %d attempts (%s) -> DLQ", rid or "?", attempts + 1, reason)
        if rid and reason == "no_match":
            try:
                client.cas(f"req:{rid}", {"status": "PENDING"}, {"status": "UNMATCHED", "updated_at": now_iso()})
            except (StorageUnavailable, StorageError):
                pass
        ch.basic_publish(EXCHANGE, RK_DEAD, body,
                         props({"x-attempts": attempts + 1, "x-reason": reason}))
    else:
        ch.basic_publish(EXCHANGE, RK_RETRY, body,
                         props({"x-attempts": attempts + 1, "x-reason": reason}))


def on_message(ch, method, msg_props, body):
    attempts = int(((msg_props and msg_props.headers) or {}).get("x-attempts", 0))
    try:
        payload = json.loads(body)
        rid = payload["request_id"]
        if not isinstance(rid, str) or not rid.strip():
            raise ValueError("empty request_id")
    except Exception as e:  # noqa: BLE001
        log.error("malformed message %r (%s) -> DLQ", body, e)
        try:
            ch.basic_publish(EXCHANGE, RK_DEAD, body, props({"x-attempts": attempts + 1, "x-reason": "malformed"}))
        except Exception:  # noqa: BLE001
            pass
        return ch.basic_ack(method.delivery_tag)

    if MATCH_DELAY_MS:
        time.sleep(MATCH_DELAY_MS / 1000)

    try:
        res = match_request(client, rid, WORKER)
    except NotFound:
        log.warning("request %s not found - dropping", rid)
        return ch.basic_ack(method.delivery_tag)
    except StorageUnavailable as e:
        log.warning("storage unavailable (%s) - requeueing %s", e, rid)
        time.sleep(2)
        return ch.basic_nack(method.delivery_tag, requeue=True)
    except Exception as e:  # noqa: BLE001
        log.exception("unexpected error matching %s (attempt %d)", rid, attempts + 1)
        try:
            _republish_or_dlq(ch, body, attempts, f"error:{e.__class__.__name__}", rid)
            return ch.basic_ack(method.delivery_tag)
        except Exception:  # noqa: BLE001
            time.sleep(2)
            return ch.basic_nack(method.delivery_tag, requeue=True)

    log.info("request %s -> %s (attempt %d)", rid, res["result"], attempts + 1)
    if res["result"] == "no_match":
        try:
            _republish_or_dlq(ch, body, attempts, "no_match", rid)
        except Exception:  # noqa: BLE001
            time.sleep(1)
            return ch.basic_nack(method.delivery_tag, requeue=True)
    ch.basic_ack(method.delivery_tag)


def reconcile_once() -> dict:
    """Stuck PENDING requests are recovered, UNMATCHED requests are re-queued when resources appear,
    and orphaned ASSIGNED resources are released if no longer held."""
    reqs, _ = client.scan("req:")
    ress, _ = client.scan("res:")
    req_by_id = {r["id"]: r for r in reqs if "id" in r}
    available = [r for r in ress if r.get("status") == "AVAILABLE" and r.get("availability")]

    requeued = released = 0

    # Step 1: orphaned ASSIGNED resources are released if the owning request is missing or terminal.
    for r in ress:
        if r.get("status") != "ASSIGNED":
            continue
        arid = r.get("assigned_request")
        owner = req_by_id.get(arid) if arid else None
        if owner is None:
            if older_than(r.get("updated_at") or r.get("created_at"), STUCK_PENDING_S):
                ok, _ = client.cas(f"res:{r['id']}", {"status": "ASSIGNED", "assigned_request": arid},
                                   {"status": "AVAILABLE", "availability": True,
                                    "assigned_request": None, "updated_at": now_iso()})
                if ok:
                    released += 1
        elif owner.get("status") not in HOLDING_STATUSES and not older_than(r.get("updated_at"), 5):
            continue
        elif owner.get("status") in ("COMPLETED", "CANCELLED") or (
            owner.get("status") in HOLDING_STATUSES and owner.get("assigned_resource") not in (None, r["id"])
        ):
            ok, _ = client.cas(f"res:{r['id']}", {"status": "ASSIGNED", "assigned_request": arid},
                               {"status": "AVAILABLE", "availability": True,
                                "assigned_request": None, "updated_at": now_iso()})
            if ok:
                released += 1

    # Step 2: stuck PENDING requests and eligible UNMATCHED requests are re-published.
    for req in reqs:
        st = req.get("status")
        rid = req.get("id")
        if not rid:
            continue
        if st == "PENDING" and older_than(req.get("updated_at") or req.get("created_at"), STUCK_PENDING_S):
            try:
                publisher.publish(RK_MATCH, {"request_id": rid, "type": req.get("type")}, headers={"x-attempts": 0})
                requeued += 1
            except MQUnavailable:
                pass
        elif st == "UNMATCHED":
            has_cand = any(
                r.get("type") == req.get("type") and (distance_km(req.get("location"), r.get("location")) is not None)
                for r in available
            )
            if has_cand:
                ok, _ = client.cas(f"req:{rid}", {"status": "UNMATCHED"},
                                   {"status": "PENDING", "updated_at": now_iso()})
                if ok:
                    try:
                        publisher.publish(RK_MATCH, {"request_id": rid, "type": req.get("type")},
                                          headers={"x-attempts": 0})
                        requeued += 1
                    except MQUnavailable:
                        pass
    if requeued or released:
        log.info("reconciler: requeued=%d released_orphans=%d", requeued, released)
    return {"requeued": requeued, "released": released}


def _reconcile_loop():
    while True:
        time.sleep(RECONCILE_INTERVAL_S)
        try:
            reconcile_once()
        except Exception as e:  # noqa: BLE001
            log.debug("reconcile skipped: %s", e)


@asynccontextmanager
async def lifespan(_):
    threading.Thread(target=consume_forever, args=(on_message,), daemon=True, name="mq-consumer").start()
    if RECONCILE_INTERVAL_S > 0:
        threading.Thread(target=_reconcile_loop, daemon=True, name="reconciler").start()
    yield


app = FastAPI(title="Matching Service", lifespan=lifespan)


@app.post("/match/{request_id}")
def match(request_id: str):
    if not is_uuid(request_id):
        raise HTTPException(400, "invalid requestId format (expected UUID)")
    try:
        res = match_request(client, request_id, WORKER)
    except NotFound:
        raise HTTPException(404, "request not found")
    except StorageUnavailable as e:
        raise HTTPException(503, f"storage unavailable: {e}")
    if res["result"] == "no_match":
        return JSONResponse(status_code=409, content={"detail": "no suitable available resource found",
                                                      "result": "no_match", "request": res["request"]})
    if res["result"] == "cancelled":
        return JSONResponse(status_code=409, content={"detail": "request is cancelled",
                                                      "result": "cancelled", "request": res["request"]})
    return res


@app.get("/ready")
async def ready():
    if not consumer_connected.is_set():
        return JSONResponse(status_code=503, content={"ready": False, "pod": WORKER, "mq_connected": False})
    return {"ready": True, "pod": WORKER, "mq_connected": True}


@app.get("/health")
async def health():
    return {"status": "ok", "pod": WORKER, "mq_connected": consumer_connected.is_set()}
