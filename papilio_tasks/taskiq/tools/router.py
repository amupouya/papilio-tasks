"""Associate typed sending contracts with ordinary async functions."""

from collections.abc import Callable, Coroutine
from typing import Any

from papilio_tasks.infra.dishka import Function
from papilio_tasks.infra.taskiq.functions import Task

from ..schemas.jobs import Job


class Router:
    def __init__(self) -> None:
        self._handlers: dict[str, Task[..., Any]] = {}

    def task[P, R, **D](
        self, definition: Job[P, R]
    ) -> Callable[
        [Callable[D, Coroutine[Any, Any, R]]],
        Callable[D, Coroutine[Any, Any, R]],
    ]:
        """Register one handler and preserve its signature for direct calls."""

        def register(
            handler: Callable[D, Coroutine[Any, Any, R]],
        ) -> Callable[D, Coroutine[Any, Any, R]]:
            if definition.name in self._handlers:
                raise ValueError(f"Duplicate job name: {definition.name}")
            call = Function(handler, keyword_dependencies=True)
            call.check_payload(definition.payload)
            if call.signature.return_annotation != definition.result:
                raise TypeError(
                    "Handler result must match the declared job result"
                )
            task = Task(call, name=definition.name)
            self._handlers[definition.name] = task
            return handler

        return register
