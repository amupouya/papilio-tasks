from collections.abc import Callable, Mapping
from inspect import Signature


def validate_wire_arguments(
    handler: Callable[..., object],
    args: tuple[object, ...],
    kwargs: Mapping[str, object],
) -> None:
    wire = getattr(handler, "__papilio_wire_signature__", None)
    if isinstance(wire, Signature):
        dependency_names: tuple[str, ...] = getattr(
            handler, "__papilio_dependency_parameters__", ()
        )
        if any(name in kwargs for name in dependency_names):
            raise TypeError("Dishka task dependencies are provided by the worker.")
        wire.bind(*args, **kwargs)
