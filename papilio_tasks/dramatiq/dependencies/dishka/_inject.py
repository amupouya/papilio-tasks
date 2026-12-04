from collections.abc import Callable, Coroutine
from functools import wraps
from inspect import Parameter, iscoroutinefunction, signature
from typing import Any, Concatenate, ParamSpec, TypeVar, get_type_hints, overload

from ._native import Scope, default_parse_dependency
from ._worker import async_container, sync_container

P = ParamSpec("P")
Dependency = TypeVar("Dependency")
R = TypeVar("R")


@overload
def inject(
    handler: Callable[Concatenate[Dependency, P], Coroutine[Any, Any, R]], /
) -> Callable[P, Coroutine[Any, Any, R]]: ...


@overload
def inject(handler: Callable[Concatenate[Dependency, P], R], /) -> Callable[P, R]: ...


def inject(handler: Callable[..., Any], /) -> Callable[..., Any]:
    """Provide one leading FromDishka argument without adding it to the message."""
    declared = signature(handler)
    annotations = get_type_hints(handler, include_extras=True)
    parameters = tuple(declared.parameters.values())
    dependencies = [
        (parameter, dependency)
        for parameter in parameters
        if (
            dependency := default_parse_dependency(
                parameter, annotations.get(parameter.name)
            )
        )
        is not None
    ]
    if (
        len(dependencies) != 1
        or dependencies[0][0] != parameters[0]
        or parameters[0].kind
        not in (Parameter.POSITIONAL_ONLY, Parameter.POSITIONAL_OR_KEYWORD)
    ):
        raise TypeError("Declare one leading positional FromDishka parameter.")

    parameter, key = dependencies[0]

    @wraps(handler)
    def execute(*args: object, **kwargs: object) -> object:
        root = sync_container.get()
        if root is None:
            raise RuntimeError("Configure a Dishka container on the Dramatiq worker.")
        with root(scope=Scope.REQUEST) as scope:
            dependency = scope.get(key.type_hint, component=key.component)
            return handler(dependency, *args, **kwargs)

    @wraps(handler)
    async def execute_async(*args: object, **kwargs: object) -> object:
        root = async_container.get()
        if root is None:
            raise RuntimeError(
                "Configure an async Dishka container on the Dramatiq worker."
            )
        async with root(scope=Scope.REQUEST) as scope:
            dependency = await scope.get(key.type_hint, component=key.component)
            return await handler(dependency, *args, **kwargs)

    wrapped = execute_async if iscoroutinefunction(handler) else execute
    wrapped.__dict__["__signature__"] = declared.replace(parameters=parameters[1:])
    annotations.pop(parameter.name)
    wrapped.__annotations__ = annotations
    return wrapped
