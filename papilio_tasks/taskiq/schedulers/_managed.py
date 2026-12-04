from abc import abstractmethod
from typing import Self
from uuid import NAMESPACE_URL, uuid5

try:
    from taskiq import ScheduledTask, ScheduleSource
except ModuleNotFoundError as error:
    if error.name != "taskiq":
        raise
    raise ModuleNotFoundError(
        "Taskiq scheduling requires papilio-tasks[taskiq].", name=error.name
    ) from error

from pydantic import PrivateAttr


class ScheduleConflictError(RuntimeError):
    """The stored schedule changed or was removed before the write."""


class StoredSchedule(ScheduledTask):
    _revision: str = PrivateAttr()
    _paused: bool = PrivateAttr(default=False)

    @classmethod
    def from_record(
        cls, payload: object, revision: str, *, paused: bool = False
    ) -> Self:
        record = cls.model_validate(payload)
        record._revision = revision
        record._paused = paused
        return record

    @property
    def revision(self) -> str:
        return self._revision

    @property
    def paused(self) -> bool:
        return self._paused


class ManagedScheduleSource(ScheduleSource):
    @abstractmethod
    async def read_schedule(self, schedule_id: str) -> StoredSchedule | None:
        """Read an active or paused schedule by ID."""

    @abstractmethod
    async def write_schedule(
        self, task: ScheduledTask, *, revision: str | None = None, paused: bool = False
    ) -> StoredSchedule:
        """Write a record, requiring the supplied revision for a managed update."""

    @abstractmethod
    async def remove_schedule(self, schedule_id: str, revision: str) -> None:
        """Delete only the supplied revision."""


class DispatchRecord(ScheduledTask):
    _stored: StoredSchedule = PrivateAttr()

    @classmethod
    def from_revision(cls, stored: StoredSchedule) -> Self:
        # Taskiq keys its dispatch state by schedule ID. A new revision has a new cadence.
        name = f"papilio-taskiq/dispatch/{stored.schedule_id}/{stored.revision}"
        key = uuid5(NAMESPACE_URL, name)
        fields = dict(stored)
        fields["schedule_id"] = key.hex
        record = cls.model_construct(**fields)
        record._stored = stored
        return record

    @property
    def stored(self) -> StoredSchedule:
        return self._stored


class DispatchSource(ScheduleSource):
    """Expose storage revisions independently to Taskiq's dispatch loop."""

    def __init__(self, source: ManagedScheduleSource) -> None:
        self.source = source

    async def startup(self) -> None:
        await self.source.startup()

    async def shutdown(self) -> None:
        await self.source.shutdown()

    async def get_schedules(self) -> list[ScheduledTask]:
        records: list[ScheduledTask] = []
        for task in await self.source.get_schedules():
            if isinstance(task, StoredSchedule):
                if task.paused:
                    continue
                task = DispatchRecord.from_revision(task)
            records.append(task)
        return records

    async def add_schedule(self, schedule: ScheduledTask) -> None:
        await self.source.add_schedule(schedule)

    async def delete_schedule(self, schedule_id: str) -> None:
        await self.source.delete_schedule(schedule_id)
