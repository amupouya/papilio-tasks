from typing import TypeVar

try:
    from taskiq_aio_sqs import S3Backend as _NativeBackend
except ModuleNotFoundError as error:
    if error.name not in {"taskiq", "taskiq_aio_sqs"}:
        raise
    raise ModuleNotFoundError(
        "The aiobotocore S3 result backend requires papilio-tasks[taskiq-aio-sqs].",
        name=error.name,
    ) from error

_Result = TypeVar("_Result")


class S3ResultBackend(_NativeBackend[_Result]):
    """Aiobotocore S3 result storage with repeatable startup and shutdown."""

    _active = False

    async def startup(self) -> None:
        if self._active:
            raise RuntimeError("The aiobotocore S3 result backend is already running.")
        await super().startup()
        self._active = True

    async def shutdown(self) -> None:
        if not self._active:
            return
        self._active = False
        await super().shutdown()
