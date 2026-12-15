from hashlib import sha256
from io import BytesIO
from pickle import load
from typing import Self, cast
from uuid import uuid4

from pydantic import PrivateAttr
from taskiq import ScheduledTask
from taskiq.serializers import PickleSerializer

from ..._managed import StoredSchedule
from .._payload import PAUSED_FIELD, park_trigger, restore_trigger

_SERIALIZER = PickleSerializer()
_TRAILER = b"PAPILIO-SCHEDULE\x01"
_REVISION_FIELD = "_papilio_schedule_revision"


class ScheduleRecord(StoredSchedule):
    _payload: bytes = PrivateAttr()

    @property
    def payload(self) -> bytes:
        return self._payload

    @classmethod
    def from_payload(cls, payload: bytes) -> Self:
        stream = BytesIO(payload)
        task: object = load(stream)
        if not isinstance(task, ScheduledTask):
            raise TypeError("YDB schedule records must contain a ScheduledTask.")
        fields = dict(task)
        trailer = stream.read()
        if trailer.startswith(_TRAILER):
            metadata: object = _SERIALIZER.loadb(trailer[len(_TRAILER) :])
            if not isinstance(metadata, dict):
                raise TypeError("Invalid YDB schedule metadata.")
            details = cast("dict[str, object]", metadata)
            revision = details.get(_REVISION_FIELD)
            if not isinstance(revision, str):
                raise TypeError("Invalid YDB schedule revision.")
            fields.update(details)
        else:
            revision = f"legacy:{sha256(payload).hexdigest()}"
        paused = restore_trigger(fields)
        record = cls.from_record(fields, revision, paused=paused)
        record._payload = payload
        return record

    @classmethod
    def from_task(cls, task: ScheduledTask, *, paused: bool) -> Self:
        revision = uuid4().hex
        metadata: dict[str, object] = {_REVISION_FIELD: revision}
        fields = dict(task)
        if paused:
            metadata[PAUSED_FIELD] = True
            park_trigger(fields, metadata=metadata)
        native = ScheduledTask.model_validate(fields)
        # Native Taskiq readers load the first object and ignore trailing bytes.
        payload = _SERIALIZER.dumpb(native) + _TRAILER + _SERIALIZER.dumpb(metadata)
        mapping = dict(task)
        record = cls.from_record(mapping, revision, paused=paused)
        record._payload = payload
        return record
