# Thin HTTP client used by microservices so shard and node details are hidden behind the coordinator.
import os
from typing import Optional
from urllib.parse import quote

import requests


class StorageUnavailable(Exception):
    """Raised when the coordinator cannot be reached
    or no live node is found for the shard."""


class StorageError(Exception):
    """Raised when a request is rejected
    by the coordinator with an unexpected 4xx status."""


def _detail(r) -> str:
    try:
        return str(r.json().get("detail", r.text))
    except Exception:  # noqa: BLE001
        return r.text


def _k(key: str) -> str:
    return quote(key, safe=":")


class CoordinatorClient:
    def __init__(self, base_url: Optional[str] = None, timeout: float = 10.0):
        self.base = (base_url or os.getenv("COORDINATOR_URL", "http://coordinator:8000")).rstrip("/")
        self.timeout = timeout

    def _call(self, method: str, path: str, ok=(200,), **kw):
        try:
            r = requests.request(method, self.base + path, timeout=self.timeout, **kw)
        except requests.RequestException as e:
            raise StorageUnavailable(f"coordinator unreachable: {e.__class__.__name__}")
        if r.status_code >= 500:
            raise StorageUnavailable(_detail(r))
        if r.status_code not in ok:
            raise StorageError(f"{method} {path} -> {r.status_code}: {_detail(r)}")
        return r

    def put(self, key: str, value: dict) -> dict:
        return self._call("PUT", f"/internal/data/{_k(key)}", json={"value": value}).json()

    def get(self, key: str) -> Optional[dict]:
        r = self._call("GET", f"/internal/data/{_k(key)}", ok=(200, 404))
        return None if r.status_code == 404 else r.json()["value"]

    def delete(self, key: str) -> None:
        self._call("DELETE", f"/internal/data/{_k(key)}", ok=(200, 404))

    def cas(self, key: str, expected: dict, update: dict):
        """Atomic conditional update where (applied, value) is returned, or None if missing.
        Expected field values or allowed value lists are matched before the update is written."""
        r = self._call("POST", f"/internal/data/{_k(key)}/cas", ok=(200, 404, 409),
                       json={"expected": expected, "update": update})
        if r.status_code == 404:
            return False, None
        if r.status_code == 409:
            return False, r.json()["value"]
        return True, r.json()["value"]

    def scan(self, prefix: str):
        # All shards are scanned and (values, unavailable_shards) is returned.
        j = self._call("GET", "/internal/scan", params={"prefix": prefix}).json()
        return [i["value"] for i in j["items"]], j["unavailable_shards"]
