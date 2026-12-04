try:
    from dishka import AsyncContainer, Container, FromDishka, Provider, Scope
    from dishka.integrations.base import default_parse_dependency
except ModuleNotFoundError as error:
    if error.name != "dishka":
        raise
    raise ModuleNotFoundError(
        "Install papilio-tasks[dramatiq-dishka] to use Dishka with Dramatiq.",
        name=error.name,
    ) from error

__all__ = [
    "AsyncContainer",
    "Container",
    "FromDishka",
    "Provider",
    "Scope",
    "default_parse_dependency",
]
