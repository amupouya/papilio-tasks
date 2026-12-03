from collections.abc import Callable, Coroutine, Mapping
from dataclasses import dataclass
from types import FunctionType
from typing import ParamSpec, TypeVar, cast, get_type_hints, overload

from taskiq import AsyncBroker
from taskiq.kicker import AsyncKicker
from taskiq.task import AsyncTaskiqTask

_Parameters = ParamSpec("_Parameters")
_Result = TypeVar("_Result")


@dataclass(frozen=True, slots=True)
class Publication:
    name: str
    labels: Mapping[str, str]
    return_type: type[object] | None


def publication(
    handler: Callable[..., object], name: str, **labels: str
) -> Publication:
    return_type = get_type_hints(handler).get("return")
    return Publication(name, labels, return_type)


class TaskProducer:
    def __init__(
        self,
        broker: AsyncBroker,
        publications: Mapping[Callable[..., object], Publication],
    ) -> None:
        self._broker = broker
        self._publications = publications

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
        result_type = cast("type[_Result] | None", target.return_type)
        labels = dict(target.labels)
        return AsyncKicker(target.name, self._broker, labels, result_type)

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
        return await kicker.kiq(*args, **kwargs)
