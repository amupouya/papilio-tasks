try:
    from dishka import DEFAULT_COMPONENT, AsyncContainer, FromDishka, Scope
    from dishka.entities.key import DependencyKey
    from dishka.integrations.base import default_parse_dependency
    from dishka.integrations.taskiq import TaskiqProvider
    from taskiq import AsyncBroker, Context, TaskiqDepends, TaskiqEvents, TaskiqMessage
except ModuleNotFoundError as error:
    if error.name not in {"dishka", "taskiq"}:
        raise
    raise ModuleNotFoundError(
        "Taskiq execution dependencies require papilio-tasks[taskiq-dishka].",
        name=error.name,
    ) from error

__all__ = [
    "DEFAULT_COMPONENT",
    "AsyncBroker",
    "AsyncContainer",
    "Context",
    "DependencyKey",
    "FromDishka",
    "Scope",
    "TaskiqDepends",
    "TaskiqEvents",
    "TaskiqMessage",
    "TaskiqProvider",
    "default_parse_dependency",
]
