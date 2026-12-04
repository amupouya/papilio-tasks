from datetime import UTC, datetime
from hashlib import sha256
from typing import cast
from uuid import uuid4

from taskiq import ScheduledTask
from taskiq.abc.serializer import TaskiqSerializer

from ..._managed import StoredSchedule

_REVISION = "_papilio_schedule_revision"
_PAUSED = "_papilio_schedule_paused"
_PAUSED_TRIGGER = "_papilio_paused_trigger"
_TIMING = ("time", "cron", "cron_offset", "interval")
_PAUSED_TIME = datetime.max.replace(tzinfo=UTC).isoformat()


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
    paused = fields.get(_PAUSED) is True
    if paused and _PAUSED_TRIGGER in fields:
        trigger = fields[_PAUSED_TRIGGER]
        if not isinstance(trigger, dict):
            raise TypeError(
                "A paused Redis schedule must contain its original trigger."
            )
        original = cast("dict[str, object]", trigger)
        fields = {**fields, **{key: original[key] for key in _TIMING}}
    return StoredSchedule.from_record(fields, revision, paused=paused)


def record_payload(record: StoredSchedule) -> dict[str, object]:
    payload = record.model_dump(mode="json")
    payload.update({_REVISION: record.revision, _PAUSED: record.paused})
    return payload


def parked_payload(record: StoredSchedule) -> dict[str, object]:
    payload = record_payload(record)
    if record.paused:
        payload[_PAUSED_TRIGGER] = {field: payload[field] for field in _TIMING}
        # A Taskiq-native reader sees a valid one-time record parked in the future.
        payload.update(time=_PAUSED_TIME, cron=None, cron_offset=None, interval=None)
    return payload
