from collections.abc import AsyncIterator
from datetime import UTC, datetime
from typing import cast

try:
    from nats.aio.client import Client
    from nats.js import JetStreamContext
    from nats.js.errors import (
        BadRequestError,
        BucketNotFoundError,
        KeyNotFoundError,
        KeyWrongLastSequenceError,
    )
    from nats.js.kv import KeyValue
    from taskiq import ScheduledTask
    from taskiq.exceptions import ScheduledTaskCancelledError
    from taskiq_nats.schedule_source import NATSKeyValueScheduleSource as _NativeSource
except ModuleNotFoundError as error:
    if error.name not in {"nats", "taskiq", "taskiq_nats"}:
        raise
    raise ModuleNotFoundError(
        "The NATS schedule source requires the Taskiq NATS adapter. "
        "Install papilio-tasks[taskiq-nats].",
        name=error.name,
    ) from error

from ..._managed import ManagedScheduleSource, ScheduleConflictError, StoredSchedule

_PAUSED_TRIGGER = "_papilio_paused_trigger"
_TRIGGER_FIELDS = ("time", "cron", "cron_offset", "interval")
_PAUSED_TIME = datetime.max.replace(tzinfo=UTC).isoformat()


class NATSKeyValueScheduleSource(_NativeSource, ManagedScheduleSource):
    """Read and manage Taskiq schedule records in a JetStream KV bucket."""

    async def startup(self) -> None:
        """Connect to JetStream and open or create the bucket."""
        client = Client()
        self.nats_client = client
        try:
            await client.connect(servers=self.servers, **self.connect_options)
            jetstream = JetStreamContext(client)
            self.nats_jetstream = jetstream
            try:
                self.kv = await jetstream.key_value(self.bucket_name)
            except BucketNotFoundError:
                self.kv = await jetstream.create_key_value(bucket=self.bucket_name)  # pyright: ignore[reportUnknownMemberType]
        except BaseException:
            await client.close()
            raise

    async def get_schedules(self) -> list[ScheduledTask]:
        """Read the latest live value for each schedule in the prefix."""
        watcher = await self.kv.watch(f"{self.prefix}.>")  # pyright: ignore[reportUnknownMemberType]
        entries = cast("AsyncIterator[KeyValue.Entry | None]", watcher)
        schedules: dict[str, ScheduledTask] = {}
        try:
            async for entry in entries:
                if entry is None:
                    break
                if entry.value:
                    schedule = self._decode(entry)
                    if schedule.paused:
                        schedules.pop(entry.key, None)
                    else:
                        schedules[entry.key] = schedule
                else:
                    schedules.pop(entry.key, None)
        finally:
            await watcher.stop()  # pyright: ignore[reportUnknownMemberType]
        values = schedules.values()
        return list(values)

    def _decode(self, entry: KeyValue.Entry) -> StoredSchedule:
        if entry.value is None or entry.revision is None:
            raise ValueError(f"Incomplete NATS KV schedule {entry.key!r}.")
        revision = str(entry.revision)
        decoded: object = self.serializer.loadb(entry.value)
        if not isinstance(decoded, dict):
            return StoredSchedule.from_record(decoded, revision)
        fields = cast("dict[str, object]", decoded)
        if _PAUSED_TRIGGER in fields:
            trigger = fields[_PAUSED_TRIGGER]
            if not isinstance(trigger, dict):
                raise ValueError(f"Invalid paused trigger for schedule {entry.key!r}.")
            timing = cast("dict[str, object]", trigger)
            payload = {**fields, **{key: timing[key] for key in _TRIGGER_FIELDS}}
            return StoredSchedule.from_record(payload, revision, paused=True)
        return StoredSchedule.from_record(fields, revision)

    async def read_schedule(self, schedule_id: str) -> StoredSchedule | None:
        try:
            entry = await self.kv.get(f"{self.prefix}.{schedule_id}")
        except KeyNotFoundError:
            return None
        return self._decode(entry)

    async def write_schedule(
        self, task: ScheduledTask, *, revision: str | None = None, paused: bool = False
    ) -> StoredSchedule:
        key = f"{self.prefix}.{task.schedule_id}"
        payload = task.model_dump(mode="json")
        if paused:
            payload[_PAUSED_TRIGGER] = {name: payload[name] for name in _TRIGGER_FIELDS}
            # Native Taskiq readers can decode the record with a due date far in the future.
            payload.update(
                time=_PAUSED_TIME, cron=None, cron_offset=None, interval=None
            )
        encoded = self.serializer.dumpb(payload)
        if revision is None:
            new_revision = await self.kv.put(key, encoded)
        else:
            try:
                revision_number = int(revision)
                new_revision = await self.kv.update(key, encoded, last=revision_number)
            except KeyWrongLastSequenceError as error:
                raise ScheduleConflictError(
                    f"Schedule {task.schedule_id!r} changed."
                ) from error
        new_revision_text = str(new_revision)
        task_data = task.model_dump()
        return StoredSchedule.from_record(task_data, new_revision_text, paused=paused)

    async def remove_schedule(self, schedule_id: str, revision: str) -> None:
        try:
            revision_number = int(revision)
            await self.kv.delete(f"{self.prefix}.{schedule_id}", last=revision_number)
        except BadRequestError as error:
            if error.err_code not in (10071, 10164):
                raise
            raise ScheduleConflictError(f"Schedule {schedule_id!r} changed.") from error

    async def pre_send(self, task: ScheduledTask) -> None:
        if not isinstance(task, StoredSchedule):
            return
        try:
            entry = await self.kv.get(f"{self.prefix}.{task.schedule_id}")
        except KeyNotFoundError as error:
            raise ScheduledTaskCancelledError from error
        if task.paused or str(entry.revision) != task.revision:
            raise ScheduledTaskCancelledError

    async def post_send(self, task: ScheduledTask) -> None:
        if not isinstance(task, StoredSchedule):
            await super().post_send(task)
            return
        if task.time is None:
            return
        try:
            await self.remove_schedule(task.schedule_id, task.revision)
        except ScheduleConflictError:
            # The schedule was replaced or cancelled while dispatch was in flight.
            pass
