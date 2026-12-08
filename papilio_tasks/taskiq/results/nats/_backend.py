from dataclasses import replace
from typing import TypeVar, Unpack

try:
    from nats.aio.client import Client
    from nats.js import JetStreamContext
    from nats.js.api import ObjectStoreConfig
    from nats.js.errors import BucketNotFoundError, ObjectNotFoundError
    from taskiq.abc.serializer import TaskiqSerializer
    from taskiq.depends.progress_tracker import TaskProgress  # pyright: ignore[reportMissingTypeStubs]
    from taskiq_nats.result_backend import (
        NATSObjectStoreResultBackend as _NativeBackend,
    )
except ModuleNotFoundError as error:
    if error.name not in {"nats", "taskiq", "taskiq_nats"}:
        raise
    raise ModuleNotFoundError(
        "NATS result storage requires papilio-tasks[taskiq-nats].", name=error.name
    ) from error

from ._options import ConnectOptions

_Result = TypeVar("_Result")


class NATSObjectStoreResultBackend(_NativeBackend[_Result]):
    """Store native Taskiq results in a JetStream Object Store bucket."""

    def __init__(
        self,
        servers: str | list[str],
        keep_results: bool = True,
        bucket_name: str | None = None,
        serializer: TaskiqSerializer | None = None,
        *,
        bucket_config: ObjectStoreConfig | None = None,
        **connect_options: Unpack[ConnectOptions],
    ) -> None:
        name = "taskiq_results" if bucket_name is None else bucket_name
        if bucket_config is not None and bucket_config.bucket is not None:
            if bucket_name is not None and bucket_name != bucket_config.bucket:
                raise ValueError("The bucket name must match the Object Store config.")
            name = bucket_config.bucket

        super().__init__(servers, keep_results, name, serializer, **connect_options)
        self._bucket_config = (
            replace(bucket_config, bucket=name) if bucket_config is not None else None
        )

    async def startup(self) -> None:
        """Open an existing bucket or create it with the requested config."""
        if hasattr(self, "nats_client") and not self.nats_client.is_closed:
            raise RuntimeError("The NATS result backend is already running.")

        client = Client()
        self.nats_client = client
        try:
            await client.connect(servers=self.servers, **self.connect_options)
            jetstream = JetStreamContext(client)
            self.nats_jetstream = jetstream
            try:
                self.object_store = await jetstream.object_store(self.bucket_name)
            except BucketNotFoundError:
                self.object_store = await jetstream.create_object_store(  # pyright: ignore[reportUnknownMemberType]
                    self.bucket_name, config=self._bucket_config
                )
        except BaseException:
            await client.close()
            raise

    async def shutdown(self) -> None:
        if hasattr(self, "nats_client"):
            await super().shutdown()

    async def is_result_ready(self, task_id: str) -> bool:
        """Check the result's metadata without downloading its payload."""
        try:
            await self.object_store.get_info(task_id)
        except ObjectNotFoundError:
            return False
        return True

    async def get_progress(self, task_id: str) -> TaskProgress[object] | None:
        """Return the Taskiq progress record when one exists."""
        try:
            return await super().get_progress(task_id)
        except ObjectNotFoundError:
            return None


__all__ = ["NATSObjectStoreResultBackend", "ObjectStoreConfig"]
