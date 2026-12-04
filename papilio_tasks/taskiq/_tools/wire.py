from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from inspect import Signature

WIRE_ARGUMENTS_ATTR = "__papilio_wire_arguments__"


@dataclass(frozen=True, slots=True)
class WireArguments:
    signature: Signature
    dependencies: tuple[str, ...]

    def validate(self, args: tuple[object, ...], kwargs: Mapping[str, object]) -> None:
        if any(name in kwargs for name in self.dependencies):
            raise TypeError("Dishka task dependencies are provided by the worker.")
        self.signature.bind(*args, **kwargs)


def _wire_arguments(handler: Callable[..., object]) -> WireArguments | None:
    wire = getattr(handler, WIRE_ARGUMENTS_ATTR, None)
    return wire if isinstance(wire, WireArguments) else None


def prepare_wire_arguments(
    handlers: Iterable[Callable[..., object]],
) -> dict[int, WireArguments]:
    return {
        id(handler): wire
        for handler in handlers
        if (wire := _wire_arguments(handler)) is not None
    }


def validate_wire_arguments(
    handler: Callable[..., object],
    args: tuple[object, ...],
    kwargs: Mapping[str, object],
) -> None:
    wire = _wire_arguments(handler)
    if wire is not None:
        wire.validate(args, kwargs)
