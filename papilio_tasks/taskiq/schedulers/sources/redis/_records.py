from hashlib import sha256
from typing import cast
from uuid import uuid4

from taskiq import ScheduledTask
from taskiq.abc.serializer import TaskiqSerializer

from ..._managed import StoredSchedule
from .._payload import PAUSED_FIELD, park_trigger, restore_trigger

_REVISION = "_papilio_schedule_revision"


def new_record(task: ScheduledTask, *, paused: bool) -> StoredSchedule:
    return StoredSchedule.from_record(dict(task), uuid4().hex, paused=paused)


def read_record(serializer: TaskiqSerializer, encoded: bytes) -> StoredSchedule:
    decoded: object = serializer.loadb(encoded)
    if not isinstance(decoded, dict):
        raise TypeError("A Redis schedule must contain a record.")
    fields = cast("dict[str, object]", decoded)
    revision = fields.get(_REVISION)
    if not isinstance(revision, str):
        # Native Taskiq writes carry no token. Its serialized data is the snapshot.
        revision = f"legacy:{sha256(encoded).hexdigest()}"
    paused = restore_trigger(fields)
    return StoredSchedule.from_record(fields, revision, paused=paused)


def record_payload(record: StoredSchedule) -> dict[str, object]:
    payload = record.model_dump(mode="json")
    payload.update({_REVISION: record.revision, PAUSED_FIELD: record.paused})
    return payload


def parked_payload(record: StoredSchedule) -> dict[str, object]:
    payload = record_payload(record)
    if record.paused:
        park_trigger(payload)
    return payload
