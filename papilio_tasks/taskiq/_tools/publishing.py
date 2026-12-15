from abc import ABC, abstractmethod
from collections.abc import Callable, Coroutine, Iterable, Mapping
from dataclasses import dataclass
from types import FunctionType
from typing import ParamSpec, TypeVar, cast, get_type_hints, overload

from taskiq import AsyncBroker
from taskiq.kicker import AsyncKicker
from taskiq.task import AsyncTaskiqTask

from .wire import prepare_wire_arguments

_Parameters = ParamSpec("_Parameters")
_Result = TypeVar("_Result")


@dataclass(frozen=True, slots=True)
class Publication:
    name: str
    labels: Mapping[str, object]
    return_type: type[object] | None


def publication(
    handler: Callable[..., object], name: str, /, **labels: object
) -> Publication:
    return_type = get_type_hints(handler).get("return")
    return Publication(name, labels, return_type)


class TaskPublisher(ABC):
    def __init__(self, handlers: Iterable[Callable[..., object]]) -> None:
        self._wire = prepare_wire_arguments(handlers)

    @abstractmethod
    def kicker(
        self, handler: Callable[_Parameters, _Result], /
    ) -> AsyncKicker[_Parameters, _Result]: ...

    @overload
    async def send(
        self,
        handler: Callable[_Parameters, Coroutine[object, object, _Result]],
        /,
        *args: _Parameters.args,
        **kwargs: _Parameters.kwargs,
    ) -> AsyncTaskiqTask[_Result]: ...

    @overload
    async def send(
        self,
        handler: Callable[_Parameters, _Result],
        /,
        *args: _Parameters.args,
        **kwargs: _Parameters.kwargs,
    ) -> AsyncTaskiqTask[_Result]: ...

    async def send(
        self,
        handler: Callable[_Parameters, object],
        /,
        *args: _Parameters.args,
        **kwargs: _Parameters.kwargs,
    ) -> object:
        """Publish a registered task using the producer's existing broker."""
        kicker = self.kicker(handler)
        handler_id = id(handler)
        wire = self._wire.get(handler_id)
        if wire is not None:
            wire.validate(args, kwargs)
        return await kicker.kiq(*args, **kwargs)


class TaskProducer(TaskPublisher):
    _kicker_type: type[AsyncKicker[..., object]] = AsyncKicker

    def __init__(
        self,
        broker: AsyncBroker,
        publications: Mapping[Callable[..., object], Publication],
    ) -> None:
        self._broker = broker
        self._publications = publications
        super().__init__(publications)

    def kicker(
        self, handler: Callable[_Parameters, _Result], /
    ) -> AsyncKicker[_Parameters, _Result]:
        """Build a native kicker with the resolved destination and independent labels."""
        target = (
            self._publications.get(handler)
            if isinstance(handler, FunctionType)
            else None
        )
        if target is None:
            raise ValueError(f"Task {handler!r} is not registered with this producer.")
        labels = dict(target.labels)
        kicker = self._kicker_type(
            target.name, self._broker, labels, target.return_type
        )
        return cast("AsyncKicker[_Parameters, _Result]", kicker)
