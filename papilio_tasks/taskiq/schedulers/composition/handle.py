from typing import Literal, TypeVar

from taskiq import ScheduledTask
from taskiq.scheduler.created_schedule import CreatedSchedule

from .._managed import ManagedScheduleSource, ScheduleConflictError, StoredSchedule
from ..triggers import At, Cron, Interval, Trigger
from ._records import apply_trigger

__all__ = ["ScheduleHandle"]

_Result = TypeVar("_Result")


class ScheduleHandle(CreatedSchedule[_Result]):
    """A dynamic schedule and the operations available through its source."""

    task: ScheduledTask

    @property
    def status(self) -> Literal["active", "paused"]:
        return (
            "paused"
            if isinstance(self.task, StoredSchedule) and self.task.paused
            else "active"
        )

    @property
    def trigger(self) -> Trigger:
        """Return the trigger from the last read or successful write."""
        task = self.task
        if task.cron is not None:
            return Cron(task.cron, offset=task.cron_offset)
        if task.interval is not None:
            return Interval(task.interval)
        if task.time is not None:
            return At(task.time)
        raise ValueError(f"Schedule {self.schedule_id!r} has no trigger.")

    async def reschedule(self, trigger: Trigger, /) -> None:
        """Replace the trigger and preserve the ID, arguments and pause status."""
        if trigger.schedule_id not in {None, self.schedule_id}:
            raise ValueError("Rescheduling must keep the original schedule ID.")
        payload = self.task.model_dump()
        replacement = apply_trigger(payload, trigger)
        await self._write(replacement, paused=self.status == "paused")

    async def pause(self) -> None:
        """Keep the stored schedule pending while beat skips it."""
        await self._write(self.task, paused=True)

    async def resume(self) -> None:
        """Enable dispatch with the current trigger."""
        await self._write(self.task, paused=False)

    async def unschedule(self) -> None:
        source, task = self.source, self.task
        if isinstance(source, ManagedScheduleSource) and isinstance(
            task, StoredSchedule
        ):
            await source.remove_schedule(self.schedule_id, task.revision)
        else:
            await super().unschedule()

    async def _write(self, replacement: ScheduledTask, *, paused: bool) -> None:
        source, task = self.source, self.task
        if not isinstance(source, ManagedScheduleSource) or not isinstance(
            task, StoredSchedule
        ):
            raise NotImplementedError(
                f"The source {type(source).__name__} does not support schedule management."
            )
        if replacement is task and paused == task.paused:
            current = await source.read_schedule(self.schedule_id)
            if current is None or current.revision != task.revision:
                raise ScheduleConflictError(f"Schedule {self.schedule_id!r} changed.")
            return
        self.task = await source.write_schedule(
            replacement, revision=task.revision, paused=paused
        )
