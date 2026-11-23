import uuid
from datetime import datetime, timedelta, timezone
from typing import Optional

VALID_TYPES = {"water", "food", "medicine", "transportation", "shelter"}
REQUEST_STATUSES = {"PENDING", "MATCHED", "IN_PROGRESS", "COMPLETED", "CANCELLED", "UNMATCHED"}
RESOURCE_STATUSES = {"AVAILABLE", "ASSIGNED", "UNAVAILABLE"}

# Client-allowed status transitions; MATCHED and UNMATCHED are set only by the matching service.
REQUEST_TRANSITIONS = {
    "PENDING": {"CANCELLED"},
    "UNMATCHED": {"PENDING", "CANCELLED"},
    "MATCHED": {"IN_PROGRESS", "COMPLETED", "CANCELLED", "PENDING"},
    "IN_PROGRESS": {"COMPLETED", "CANCELLED"},
    "COMPLETED": set(),
    "CANCELLED": set(),
}
# Request statuses by which a resource is held.
HOLDING_STATUSES = {"MATCHED", "IN_PROGRESS"}
# Resource statuses allowed for client updates; ASSIGNED is set only by the matching service.
MANUAL_RESOURCE_STATUSES = {"AVAILABLE", "UNAVAILABLE"}


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def parse_iso(s: Optional[str]) -> Optional[datetime]:
    if not s:
        return None
    try:
        return datetime.fromisoformat(s)
    except (TypeError, ValueError):
        return None


def older_than(s: Optional[str], seconds: float) -> bool:
    # True is returned if the timestamp is missing, invalid, or older than the threshold.
    t = parse_iso(s)
    return t is None or datetime.now(timezone.utc) - t > timedelta(seconds=seconds)


def is_uuid(s: str) -> bool:
    try:
        uuid.UUID(s)
        return True
    except (ValueError, AttributeError, TypeError):
        return False
