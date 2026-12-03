import asyncio
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from typing import Generic, TypeVar, cast, overload

try:
    from taskiq import AsyncResultBackend, TaskiqResult
    from taskiq.exceptions import TaskiqResultTimeoutError
    from taskiq.task import AsyncTaskiqTask
except ModuleNotFoundError as error:
    if error.name != "taskiq":
        raise
    raise ModuleNotFoundError(
        "The result reader requires papilio-tasks[taskiq].", name=error.name
    ) from error

_Stored = TypeVar("_Stored")
_Result = TypeVar("_Result")


class ResultTask(AsyncTaskiqTask[_Result]):
    """Read the result of a task identified by a previously issued ID."""

    async def wait_result(
        self,
        check_interval: float = 0.2,
        timeout: float = -1.0,
        with_logs: bool = False,
    ) -> TaskiqResult[_Result]:
        """Wait for readiness and retrieval within a positive timeout."""
        try:
            async with asyncio.timeout(timeout if timeout > 0 else None):
                return await super().wait_result(
                    check_interval=check_interval, with_logs=with_logs
                )
        except TimeoutError as error:
            raise TaskiqResultTimeoutError(timeout=timeout) from error


class ResultReader(Generic[_Stored]):
    """Create Taskiq result handles using a result backend without a broker."""

    def __init__(self, backend: AsyncResultBackend[_Stored]) -> None:
        self._backend = backend

    @overload
    def task(
        self, task_id: str, *, return_type: None = None
    ) -> ResultTask[_Stored]: ...

    @overload
    def task(
        self, task_id: str, *, return_type: type[_Result]
    ) -> ResultTask[_Result]: ...

    def task(
        self, task_id: str, *, return_type: type[_Result] | None = None
    ) -> ResultTask[_Stored] | ResultTask[_Result]:
        """Bind a task ID to this reader with an optional native return type."""
        if return_type is None:
            return ResultTask(task_id, self._backend)
        backend = cast("AsyncResultBackend[_Result]", self._backend)
        return ResultTask(task_id, backend, return_type)


@asynccontextmanager
async def open_results(
    factory: Callable[[], AsyncResultBackend[_Stored]],
) -> AsyncGenerator[ResultReader[_Stored], None]:
    """Own a separate result backend for an application's reading scope."""
    backend = factory()
    try:
        await backend.startup()
        yield ResultReader(backend)
    finally:
        await backend.shutdown()
