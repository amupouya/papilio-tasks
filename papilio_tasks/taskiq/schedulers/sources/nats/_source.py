from collections.abc import AsyncIterator
from typing import Self, cast

try:
    from nats.aio.client import Client
    from nats.js import JetStreamContext
    from nats.js.errors import BadRequestError, BucketNotFoundError
    from nats.js.kv import KeyValue
    from pydantic import PrivateAttr
    from taskiq import ScheduledTask
    from taskiq_nats.schedule_source import NATSKeyValueScheduleSource as _NativeSource
except ModuleNotFoundError as error:
    if error.name not in {"nats", "taskiq", "taskiq_nats"}:
        raise
    raise ModuleNotFoundError(
        "The NATS schedule source requires the Taskiq NATS adapter. "
        "Install papilio-tasks[taskiq-nats].",
        name=error.name,
    ) from error


class _StoredSchedule(ScheduledTask):
    _revision: int | None = PrivateAttr(default=None)

    @classmethod
    def from_record(cls, payload: object, revision: int | None) -> Self:
        schedule = cls.model_validate(payload)
        schedule._revision = revision
        return schedule

    @property
    def revision(self) -> int | None:
        return self._revision


class NATSKeyValueScheduleSource(_NativeSource):
    """Read current Taskiq schedule records from a JetStream KV bucket."""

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
                    payload = self.serializer.loadb(entry.value)
                    schedule = _StoredSchedule.from_record(payload, entry.revision)
                    schedules[entry.key] = schedule
                else:
                    schedules.pop(entry.key, None)
        finally:
            await watcher.stop()  # pyright: ignore[reportUnknownMemberType]
        return list(schedules.values())

    async def post_send(self, task: ScheduledTask) -> None:
        if not isinstance(task, _StoredSchedule):
            await super().post_send(task)
            return
        revision = task.revision
        if task.time is None or revision is None:
            return
        try:
            await self.kv.delete(f"{self.prefix}.{task.schedule_id}", last=revision)
        except BadRequestError as error:
            # The schedule was replaced or cancelled while dispatch was in flight.
            if error.err_code not in (10071, 10164):
                raise
