from collections.abc import Callable, Mapping
from dataclasses import asdict, dataclass, is_dataclass
from datetime import UTC, datetime, timedelta
from inspect import signature, unwrap
from typing import Annotated, cast, get_args, get_origin, get_type_hints
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import BaseModel
from taskiq import AsyncBroker, ScheduledTask, TaskiqDepends
from taskiq.decor import AsyncTaskiqDecoratedTask

from ..._tools.wire import validate_wire_arguments
from ..triggers import Cron, Interval, Trigger

_DEPENDENCY = type(TaskiqDepends())


@dataclass(frozen=True, slots=True, eq=False)
class _Registration:
    task: AsyncTaskiqDecoratedTask[..., object]
    handler: Callable[..., object]
    original: Callable[..., object]


class TaskResolver:
    def __init__(self, broker: AsyncBroker) -> None:
        self._broker = broker
        self._registrations: dict[str, _Registration] = {}
        self._origins: dict[int, list[AsyncTaskiqDecoratedTask[..., object]]] = {}

    def resolve(
        self, handler: Callable[..., object]
    ) -> AsyncTaskiqDecoratedTask[..., object]:
        broker = self._broker
        if isinstance(handler, AsyncTaskiqDecoratedTask):
            if (
                broker.find_task(handler.task_name) is handler
                and handler.broker is broker
            ):
                return cast("AsyncTaskiqDecoratedTask[..., object]", handler)
            raise ValueError(f"Task {handler!r} is not registered with this scheduler.")

        # Native registration and Dishka binding can change the broker after
        # the scheduler is constructed. Only unwrap new or replaced handlers.
        registrations: dict[str, _Registration] = {}
        for name, task in broker.get_all_tasks().items():
            if task.broker is not broker:
                continue
            source = task.original_func
            entry = self._registrations.get(name)
            if entry is None or entry.task is not task or entry.handler is not source:
                original = unwrap(source)
                entry = _Registration(task, source, original)
            registrations[name] = entry

        if registrations != self._registrations:
            origins: dict[int, list[AsyncTaskiqDecoratedTask[..., object]]] = {}
            for entry in registrations.values():
                identity = id(entry.original)
                origins.setdefault(identity, []).append(entry.task)
            self._registrations = registrations
            self._origins = origins

        handler_id = id(handler)
        matches = self._origins.get(handler_id)
        if matches is None:
            original = unwrap(handler)
            original_id = id(original)
            matches = self._origins.get(original_id)
        if matches is None or len(matches) != 1:
            raise ValueError(
                f"Task {handler!r} must have exactly one registration with this scheduler."
            )
        return matches[0]


def task_labels(task: AsyncTaskiqDecoratedTask[..., object]) -> dict[str, object]:
    return {
        key: value
        for key, value in task.labels.items()
        if key not in {"schedule", "types_of_exceptions"}
    }


def inline_record(
    task: AsyncTaskiqDecoratedTask[..., object],
    trigger: Cron | Interval,
    schedule_id: str,
) -> ScheduledTask:
    handler = task.original_func
    call = signature(handler)
    try:
        call.bind()
    except TypeError:
        hints = get_type_hints(handler, include_extras=True)
        injected = {
            name: None
            for name in call.parameters
            if get_origin(hint := hints.get(name)) is Annotated
            and any(isinstance(item, _DEPENDENCY) for item in get_args(hint)[1:])
        }
        try:
            call.bind(**injected)
        except TypeError as error:
            raise TypeError(
                f"Inline schedule for {task.task_name!r} requires a task callable "
                "with no message arguments. Use ScheduleRouter.add() to pass arguments."
            ) from error

    if isinstance(trigger, Cron) and isinstance(trigger.offset, str):
        try:
            ZoneInfo(trigger.offset)
        except (ValueError, ZoneInfoNotFoundError) as error:
            raise ValueError(f"Invalid cron timezone {trigger.offset!r}.") from error

    return schedule_record(task, trigger, schedule_id, (), {})


def _wire_argument(value: object) -> object:
    # Match Taskiq's public kicker argument format for persisted records.
    if isinstance(value, BaseModel):
        return value.model_dump(mode="json")
    if is_dataclass(value):
        if isinstance(value, type):
            raise ValueError(f"Cannot serialize dataclass type {value!r}.")
        return asdict(value)
    return value


def schedule_record(
    task: AsyncTaskiqDecoratedTask[..., object],
    trigger: Trigger,
    schedule_id: str,
    args: tuple[object, ...],
    kwargs: Mapping[str, object],
) -> ScheduledTask:
    validate_wire_arguments(task.original_func, args, kwargs)
    task_fields = {
        "task_name": task.task_name,
        "labels": task_labels(task),
        "schedule_id": schedule_id,
        "args": [_wire_argument(arg) for arg in args],
        "kwargs": {key: _wire_argument(value) for key, value in kwargs.items()},
    }
    return apply_trigger(task_fields, trigger)


def apply_trigger(task_fields: Mapping[str, object], trigger: Trigger) -> ScheduledTask:
    cron: str | None = None
    offset: str | timedelta | None = None
    interval: int | timedelta | None = None
    at: datetime | None = None
    if isinstance(trigger, Cron):
        fields = trigger.expression.split()
        if len(fields) != 5:
            raise ValueError("A cron expression must have five fields.")
        cron, offset = " ".join(fields), trigger.offset
    elif isinstance(trigger, Interval):
        interval = trigger.seconds
    else:
        time = trigger.time
        at = (
            time.replace(tzinfo=UTC)
            if time.utcoffset() is None
            else time.astimezone(UTC)
        )
    return ScheduledTask.model_validate(
        {
            **task_fields,
            "cron": cron,
            "cron_offset": offset,
            "time": at,
            "interval": interval,
        }
    )
