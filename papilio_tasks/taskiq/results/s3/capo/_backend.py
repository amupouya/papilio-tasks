from contextlib import AsyncExitStack
from typing import TypeVar

try:
    from capo_s3 import AsyncS3Client, Credentials
    from taskiq import TaskiqResult
    from taskiq.serializers import JSONSerializer

    from ...._tools.capo import support_legacy_import

    with support_legacy_import():
        from taskiq_sqs import S3ResultBackend as _NativeBackend
        from taskiq_sqs.types import S3Bucket
except ModuleNotFoundError as error:
    if error.name not in {"capo_s3", "taskiq", "taskiq_sqs"}:
        raise
    raise ModuleNotFoundError(
        "The Capo S3 result backend requires papilio-tasks[taskiq-sqs].",
        name=error.name,
    ) from error

_Result = TypeVar("_Result")


class S3ResultBackend(_NativeBackend[_Result]):
    """Capo S3 result storage with native object keys and scoped cleanup."""

    _resources: AsyncExitStack | None = None

    async def startup(self) -> None:
        if self._resources is not None:
            raise RuntimeError("The Capo S3 result backend is already running.")

        credentials = None
        if self._aws_access_key_id and self._aws_secret_access_key:
            credentials = Credentials(
                access_key=self._aws_access_key_id,
                secret_key=self._aws_secret_access_key,
            )
        client = AsyncS3Client(
            region=self._aws_region,
            endpoint=self._aws_endpoint_url,
            credentials=credentials,
            force_path_style=True,
        )
        async with AsyncExitStack() as stack:
            self._s3_client = await stack.enter_async_context(client)
            await self._ensure_bucket_exists()
            self._resources = stack.pop_all()

    async def shutdown(self) -> None:
        resources = self._resources
        self._resources = None
        if resources is not None:
            await resources.aclose()

    async def set_result(self, task_id: str, result: TaskiqResult[_Result]) -> None:
        """Encode the standard JSON record with JSON-compatible values."""
        if type(self._serializer) is not JSONSerializer:
            await super().set_result(task_id, result)
            return

        encoded = result.model_dump(mode="json")
        payload = self._serializer.dumpb(encoded)
        cache_key = self._build_key(task_id)
        await self._s3_client.put_object(
            bucket=self._bucket["name"], key=cache_key, body=payload
        )


__all__ = ["S3Bucket", "S3ResultBackend"]
