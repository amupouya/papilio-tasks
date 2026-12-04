from collections.abc import Callable, Sequence
from typing import ParamSpec, TypeVar, cast
from uuid import NAMESPACE_URL, uuid5

from taskiq import AsyncBroker, ScheduledTask, ScheduleSource, TaskiqScheduler
from taskiq.kicker import AsyncKicker
from taskiq.schedule_sources import LabelScheduleSource
from taskiq.scheduler.created_schedule import CreatedSchedule

from .._inline import inline_schedules
from ..triggers import Trigger
from ._records import inline_record, resolve_task, schedule_record, task_labels
from ._router import ScheduleRouter
from ._source import RouterScheduleSource

_Parameters = ParamSpec("_Parameters")
_Result = TypeVar("_Result")


class Scheduler(TaskiqScheduler):
    """Compose module schedules and native sources on a Taskiq sending broker."""

    def __init__(
        self,
        broker: AsyncBroker,
        *,
        sources: Sequence[ScheduleSource] = (),
        labels: bool = False,
    ) -> None:
        if broker.is_worker_process:
            raise ValueError("Scheduler requires a broker configured for sending.")
        self._router_source = RouterScheduleSource()
        self._routers: set[ScheduleRouter] = set()
        self._task_counts: dict[str, int] = {}
        declarations = self._router_source.declarations
        for name, trigger in inline_schedules(broker).items():
            task = broker.local_task_registry.get(name)
            if task is None:
                raise ValueError(f"Task {name!r} is missing for its inline schedule.")
            schedule_id = (
                trigger.schedule_id
                or uuid5(NAMESPACE_URL, f"papilio-taskiq/{name}/inline").hex
            )
            if schedule_id in declarations:
                raise ValueError(f"Schedule ID {schedule_id!r} is already declared.")
            declarations[schedule_id] = inline_record(task, trigger, schedule_id)
        configured_sources: list[ScheduleSource] = [self._router_source]
        if labels:
            configured_sources.append(LabelScheduleSource(broker))
        configured_sources.extend(sources)
        super().__init__(broker, configured_sources)

    def include_router(self, router: ScheduleRouter) -> None:
        """Resolve and snapshot a feature's schedules before starting the scheduler."""
        if self._router_source.started:
            raise RuntimeError(
                "Include schedule routers before starting the scheduler."
            )
        if router in self._routers:
            raise ValueError("This schedule router is already included.")

        existing = self._router_source.declarations
        records: dict[str, ScheduledTask] = {}
        counts = self._task_counts.copy()
        for declaration in router.declarations:
            task = resolve_task(self.broker, declaration.task)
            schedule_id = declaration.trigger.schedule_id
            if schedule_id is None:
                index = counts.get(task.task_name, 0)
                counts[task.task_name] = index + 1
                schedule_id = uuid5(
                    NAMESPACE_URL, f"papilio-taskiq/{task.task_name}/{index}"
                ).hex
            if schedule_id in existing or schedule_id in records:
                raise ValueError(f"Schedule ID {schedule_id!r} is already declared.")
            records[schedule_id] = schedule_record(
                task,
                declaration.trigger,
                schedule_id,
                declaration.args,
                declaration.kwargs,
            )

        existing.update(records)
        self._task_counts = counts
        self._routers.add(router)

    async def schedule(
        self,
        source: ScheduleSource,
        task: Callable[_Parameters, _Result],
        trigger: Trigger,
        /,
        *args: _Parameters.args,
        **kwargs: _Parameters.kwargs,
    ) -> CreatedSchedule[_Result]:
        """Write a task schedule to a caller-managed writable source."""
        target = resolve_task(self.broker, task)
        schedule_id = trigger.schedule_id or self.broker.id_generator()
        record = schedule_record(target, trigger, schedule_id, args, kwargs)
        kicker: AsyncKicker[_Parameters, _Result] = AsyncKicker(
            target.task_name,
            self.broker,
            task_labels(target),
            cast("type[_Result] | None", target.return_type),
        )
        await source.add_schedule(record)
        return CreatedSchedule(kicker, source, record)
