from collections.abc import Callable
from functools import wraps
from inspect import Parameter
from typing import Concatenate, Never, ParamSpec, TypeVar

from ..._tools.wire import WIRE_ARGUMENTS_ATTR, WireArguments
from ._signature import Invocation, annotations, describe

_Dependency = TypeVar("_Dependency")
_Parameters = ParamSpec("_Parameters")
_Result = TypeVar("_Result")


def inject(
    handler: Callable[Concatenate[_Dependency, _Parameters], _Result], /
) -> Callable[_Parameters, _Result]:
    """Expose the typed publishing signature of a task with one leading dependency."""
    invocation = describe(handler)
    if invocation is None:
        raise TypeError("Declare the first task parameter with FromDishka.")

    values = invocation.signature.parameters.values()
    parameters = tuple(values)
    first = parameters[0]
    names = tuple(name for name, _ in invocation.dependencies)
    if names != (first.name,) or first.kind not in (
        Parameter.POSITIONAL_ONLY,
        Parameter.POSITIONAL_OR_KEYWORD,
    ):
        raise TypeError("Use @inject with one leading positional FromDishka parameter.")

    return declare_invocation(handler, invocation)


def declare_invocation(
    handler: Callable[Concatenate[_Dependency, _Parameters], _Result],
    invocation: Invocation,
) -> Callable[_Parameters, _Result]:
    @wraps(handler)
    def task(*_args: _Parameters.args, **_kwargs: _Parameters.kwargs) -> Never:
        raise RuntimeError("Call setup_dishka on the worker broker before execution.")

    task.__dict__.update(
        __signature__=invocation.wire,
        __papilio_dishka_invocation__=invocation,
    )
    names = tuple(name for name, _ in invocation.dependencies)
    task.__dict__[WIRE_ARGUMENTS_ATTR] = WireArguments(invocation.wire, names)
    task.__annotations__ = annotations(invocation.wire)
    return task
