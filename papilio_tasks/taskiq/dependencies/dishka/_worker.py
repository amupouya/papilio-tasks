from collections.abc import Awaitable, Callable
from functools import partial, wraps
from inspect import BoundArguments, Parameter, isawaitable, iscoroutinefunction
from typing import Annotated, TypeVar

from anyio import CancelScope, to_thread
from taskiq.decor import AsyncTaskiqDecoratedTask

from ._native import (
    AsyncBroker,
    AsyncContainer,
    Context,
    Scope,
    TaskiqDepends,
    TaskiqEvents,
    TaskiqMessage,
)
from ._signature import Invocation, annotations, describe

_Broker = TypeVar("_Broker", bound=AsyncBroker)
_STATE_KEY = "papilio_dishka"
_CONTEXT = "_papilio_taskiq_context"


def _bind_handler(
    source: Callable[..., object], invocation: Invocation, container: AsyncContainer
) -> Callable[..., Awaitable[object]]:
    if _CONTEXT in invocation.signature.parameters:
        raise TypeError(
            f"Task parameter {_CONTEXT!r} is reserved for the worker context."
        )

    context_param = Parameter(
        _CONTEXT, Parameter.KEYWORD_ONLY, annotation=Annotated[Context, TaskiqDepends()]
    )
    values = invocation.wire.parameters.values()
    parameters = list(values)
    has_kwargs = parameters and parameters[-1].kind is Parameter.VAR_KEYWORD
    index = len(parameters) - 1 if has_kwargs else len(parameters)
    parameters.insert(index, context_param)
    signature = invocation.wire.replace(parameters=parameters)
    dependency_names = frozenset(name for name, _ in invocation.dependencies)
    handler = invocation.handler
    is_async = iscoroutinefunction(handler)

    @wraps(source)
    async def execute(*args: object, **kwargs: object) -> object:
        context = kwargs.pop(_CONTEXT, None)
        if not isinstance(context, Context):
            raise TypeError("A Dishka task requires its Taskiq worker context.")
        if dependency_names.intersection(kwargs):
            raise TypeError("Dishka task dependencies are provided by the worker.")
        bound = invocation.wire.bind(*args, **kwargs)
        bound.apply_defaults()

        scope = container(context={TaskiqMessage: context.message}, scope=Scope.REQUEST)
        request = await scope.__aenter__()
        error: BaseException | None = None
        try:
            for name, key in invocation.dependencies:
                bound.arguments[name] = await request.get(
                    key.type_hint, component=key.component
                )
            complete = BoundArguments(invocation.signature, bound.arguments)
            if is_async:
                result = handler(*complete.args, **complete.kwargs)
            else:
                call = partial(handler, *complete.args, **complete.kwargs)
                result = await to_thread.run_sync(call)
            if isawaitable(result):
                return await result
            return result
        except BaseException as exception:
            error = exception
            raise
        finally:
            # Taskiq timeouts use AnyIO cancellation. Close REQUEST resources
            # even if the task was cancelled while executing or resolving them.
            with CancelScope(shield=True):
                await request.close(error)

    execute.__dict__.update(
        __signature__=signature,
        __papilio_dishka_bound__=True,
    )
    execute.__annotations__ = annotations(signature)
    return execute


def setup_dishka(container: AsyncContainer, broker: _Broker) -> _Broker:
    """Bind the broker's local tasks to a caller-owned async Dishka container."""
    if _STATE_KEY in broker.state:
        if broker.state[_STATE_KEY] is container:
            return broker
        raise ValueError("The broker already uses another Dishka container.")

    inspected: dict[str, Callable[..., object]] = {}

    def bind() -> None:
        checked: dict[str, Callable[..., object]] = {}
        bindings: list[
            tuple[
                AsyncTaskiqDecoratedTask[..., object], Callable[..., Awaitable[object]]
            ]
        ] = []
        for name, task in broker.local_task_registry.items():
            source = task.original_func
            checked[name] = source
            if inspected.get(name) is source or getattr(
                source, "__papilio_dishka_bound__", False
            ):
                continue
            invocation = describe(source)
            if invocation is not None:
                handler = _bind_handler(source, invocation, container)
                bindings.append((task, handler))
                checked[name] = handler
        for task, handler in bindings:
            task.original_func = handler
        inspected.clear()
        inspected.update(checked)

    def on_startup(_state: object) -> None:
        bind()

    bind()
    broker.state[_STATE_KEY] = container
    broker.add_event_handler(TaskiqEvents.CLIENT_STARTUP, on_startup)
    broker.add_event_handler(TaskiqEvents.WORKER_STARTUP, on_startup)
    return broker
