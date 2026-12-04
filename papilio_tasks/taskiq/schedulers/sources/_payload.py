from datetime import UTC, datetime
from typing import cast

_PAUSED_TRIGGER = "_papilio_paused_trigger"
_TIMING_FIELDS = ("time", "cron", "cron_offset", "interval")
_PAUSED_TIME = datetime.max.replace(tzinfo=UTC).isoformat()

PAUSED_FIELD = "_papilio_schedule_paused"


def park_trigger(
    fields: dict[str, object], *, metadata: dict[str, object] | None = None
) -> None:
    target = fields if metadata is None else metadata
    target[_PAUSED_TRIGGER] = {field: fields[field] for field in _TIMING_FIELDS}
    # A Taskiq-native reader sees a valid one-time record parked in the future.
    fields.update(time=_PAUSED_TIME, cron=None, cron_offset=None, interval=None)


def restore_trigger(fields: dict[str, object]) -> bool:
    paused = fields.get(PAUSED_FIELD) is True
    if paused and _PAUSED_TRIGGER in fields:
        trigger = fields[_PAUSED_TRIGGER]
        if not isinstance(trigger, dict):
            raise TypeError("A paused schedule must contain its original trigger.")
        original = cast("dict[str, object]", trigger)
        fields.update({key: original[key] for key in _TIMING_FIELDS})
    return paused
