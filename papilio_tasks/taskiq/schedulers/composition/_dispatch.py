from asyncio import CancelledError
from dataclasses import dataclass
from logging import getLogger
from typing import Self
from uuid import NAMESPACE_URL, uuid5

from pydantic import PrivateAttr
from taskiq import AsyncBroker, ScheduledTask, ScheduleSource
from taskiq.exceptions import ScheduledTaskCancelledError
from taskiq.kicker import AsyncKicker
from taskiq.utils import maybe_awaitable

from ..._tools._publication import TrackedPublication
from ..._tools.retry import log_retry_handoff
from .._managed import ManagedScheduleSource, StoredSchedule

_logger = getLogger(__name__)


@dataclass
class _Attempt:
    task: StoredSchedule
    number: int = 0
    running: bool = False
    confirmed: bool = False
    finished: bool = False


class DispatchRecord(ScheduledTask):
    _stored: StoredSchedule = PrivateAttr()
    _attempt: _Attempt | None = PrivateAttr()
    _number: int = PrivateAttr()

    @classmethod
    def from_revision(cls, stored: StoredSchedule, attempt: _Attempt | None) -> Self:
        # Taskiq remembers one-time sends by ID before attempting publication.
        number = attempt.number if attempt is not None else 0
        name = f"papilio-taskiq/dispatch/{stored.schedule_id}/{stored.revision}"
        if number:
            name = f"{name}/{number}"
        key = uuid5(NAMESPACE_URL, name)
        fields = dict(stored)
        fields["schedule_id"] = key.hex
        record = cls.model_construct(**fields)
        record._stored = stored
        record._attempt = attempt
        record._number = number
        return record

    @property
    def stored(self) -> StoredSchedule:
        return self._stored

    @property
    def one_time(self) -> bool:
        return self._attempt is not None

    async def dispatch_once(
        self, source: ManagedScheduleSource, broker: AsyncBroker
    ) -> None:
        attempt = self._attempt
        if (
            attempt is None
            or attempt.running
            or attempt.finished
            or attempt.number != self._number
        ):
            return
        task = self._stored
        attempt.running = True
        try:
            if not attempt.confirmed:
                try:
                    before_send = source.pre_send(task)
                    await maybe_awaitable(before_send)
                except ScheduledTaskCancelledError:
                    return
                await self._publish(broker, attempt)
            notification = source.post_send(task)
            await maybe_awaitable(notification)
            attempt.finished = True
        except CancelledError:
            attempt.number += 1
            raise
        except Exception:
            attempt.number += 1
            operation = "remove" if attempt.confirmed else "send"
            _logger.exception("Could not %s schedule %s", operation, task.schedule_id)
        finally:
            attempt.running = False

    async def _publish(self, broker: AsyncBroker, attempt: _Attempt) -> None:
        task = self._stored
        publication = TrackedPublication(broker)
        mapping = dict(task.labels)
        kicker: AsyncKicker[..., object] = AsyncKicker(
            task.task_name, publication, mapping
        )
        kicker.with_labels(schedule_id=task.schedule_id).with_task_id(task.task_id)
        send_error: Exception | None = None
        try:
            await kicker.kiq(*task.args, **task.kwargs)
        except Exception as error:
            send_error = error
            if not publication.confirmed:
                raise
            _logger.exception(
                "A send hook failed after schedule %s was sent", task.schedule_id
            )
        finally:
            attempt.confirmed = publication.confirmed
            retries = task.labels.get("_retries")
            log_retry_handoff(
                task_id=task.task_id,
                task_name=task.task_name,
                attempt=retries,
                phase="dispatch",
                confirmed=publication.confirmed,
                error=send_error,
            )


class DispatchSource(ScheduleSource):
    """Expose storage revisions independently to Taskiq's dispatch loop."""

    def __init__(self, source: ManagedScheduleSource) -> None:
        self.source = source
        self._attempts: dict[tuple[str, str], _Attempt] = {}

    async def startup(self) -> None:
        await self.source.startup()

    async def shutdown(self) -> None:
        await self.source.shutdown()

    async def get_schedules(self) -> list[ScheduledTask]:
        schedules = await self.source.get_schedules()
        attempts: dict[tuple[str, str], _Attempt] = {}
        records: list[ScheduledTask] = []
        for task in schedules:
            if isinstance(task, StoredSchedule):
                if task.paused:
                    continue
                attempt = None
                if (
                    task.time is not None
                    and task.cron is None
                    and task.interval is None
                ):
                    key = (task.schedule_id, task.revision)
                    attempt = attempts.get(key) or self._attempts.get(key)
                    if attempt is None:
                        attempt = _Attempt(task)
                    attempts[key] = attempt
                task = DispatchRecord.from_revision(task, attempt)
            records.append(task)
        for key in self._attempts.keys() - attempts.keys():
            attempt = self._attempts[key]
            if attempt.confirmed and not attempt.finished:
                # Cleanup still needs to run if a refresh no longer exposes the row.
                record = DispatchRecord.from_revision(attempt.task, attempt)
                records.append(record)
                attempts[key] = attempt
            elif attempt.running:
                attempts[key] = attempt
        self._attempts = attempts
        return records

    async def add_schedule(self, schedule: ScheduledTask) -> None:
        await self.source.add_schedule(schedule)

    async def delete_schedule(self, schedule_id: str) -> None:
        await self.source.delete_schedule(schedule_id)
