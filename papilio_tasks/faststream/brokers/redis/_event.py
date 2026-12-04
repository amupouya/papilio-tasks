from collections.abc import Mapping
from typing import TypeVar

from ..._events import EVENT_NAME_HEADER, TRANSPORT_HEADER
from ._native import SendableMessage

Payload = TypeVar("Payload", bound=SendableMessage)
_DESTINATION_HEADER = "papilio-redis-destination"
_DESTINATION_TYPE_HEADER = "papilio-redis-destination-type"


def event_headers(name: str, headers: Mapping[str, object] | None) -> dict[str, object]:
    result = dict(headers) if headers is not None else {}
    result["event_type"] = name
    return result


def outbox_headers(name: str, destination: str, kind: str) -> dict[str, str]:
    return {
        EVENT_NAME_HEADER: name,
        TRANSPORT_HEADER: "redis",
        _DESTINATION_HEADER: destination,
        _DESTINATION_TYPE_HEADER: kind,
    }


def stored_message(
    headers: Mapping[str, str], content_type: str | None, kind: str
) -> tuple[str, dict[str, object]]:
    if (
        headers.get(TRANSPORT_HEADER) != "redis"
        or headers.get(_DESTINATION_TYPE_HEADER) != kind
    ):
        raise ValueError(f"This outbox queue requires Redis {kind} events.")
    message_headers: dict[str, object] = {
        "content-type": content_type,
        "event_id": headers["correlation_id"],
        "event_type": headers[EVENT_NAME_HEADER],
    }
    return headers[_DESTINATION_HEADER], message_headers
