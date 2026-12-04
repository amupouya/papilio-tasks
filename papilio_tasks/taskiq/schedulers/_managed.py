from abc import abstractmethod
from typing import Self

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
