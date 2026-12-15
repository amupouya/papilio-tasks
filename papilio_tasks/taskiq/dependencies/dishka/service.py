from collections.abc import Callable
from inspect import Parameter, getattr_static, isfunction
from typing import Concatenate, ParamSpec, TypeVar

from ._inject import declare_invocation
from ._native import DEFAULT_COMPONENT, DependencyKey
from ._signature import Invocation, resolved_signature

__all__ = ["service_task"]

_Service = TypeVar("_Service")
_Parameters = ParamSpec("_Parameters")
_Result = TypeVar("_Result")


def service_task(
    service: type[_Service],
    method: Callable[Concatenate[_Service, _Parameters], _Result],
    /,
) -> Callable[_Parameters, _Result]:
    """Declare an unbound instance method as a task on a Dishka-provided service."""
    name: object = getattr(method, "__name__", None)
    if (
        not isinstance(name, str)
        or not isfunction(method)
        or (getattr_static(service, name, None) is not method)
    ):
        raise TypeError("Pass an unbound instance method of the service class.")

    original = resolved_signature(method)
    values = original.parameters.values()
    parameters = tuple(values)
    if not parameters or parameters[0].kind not in (
        Parameter.POSITIONAL_ONLY,
        Parameter.POSITIONAL_OR_KEYWORD,
    ):
        raise TypeError("The method requires a positional service instance parameter.")

    wire = original.replace(parameters=parameters[1:])
    key = DependencyKey(service, DEFAULT_COMPONENT)
    invocation = Invocation(method, original, wire, ((parameters[0].name, key),))
    declaration = declare_invocation(method, invocation)
    task_name = f"{service.__qualname__}.{name}"
    declaration.__module__ = service.__module__
    declaration.__name__ = task_name
    declaration.__qualname__ = task_name
    # Each declaration stays distinct even when two services inherit the same method.
    delattr(declaration, "__wrapped__")
    return declaration
