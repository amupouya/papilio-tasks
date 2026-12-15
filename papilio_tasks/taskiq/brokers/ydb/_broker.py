from asyncio import gather, sleep, timeout
from collections.abc import AsyncGenerator, Sequence
from contextlib import AsyncExitStack, suppress
from json import dumps
from logging import getLogger

from ._native import (
    AlreadyExists,
    AsyncBroker,
    BrokerMessage,
    ConnectionLost,
    DatabaseConnectionError,
    Driver,
    DriverConfig,
    RetrySettings,
    SchemeError,
    TopicReaderAsyncIO,
    TopicReaderSelector,
    TopicWriterAsyncIO,
    TopicWriterMessage,
    retry_operation_async,
)

TOPIC_LABEL = "topic_path"
_SCHEMA_RETRY = RetrySettings(max_retries=3, idempotent=True)
_logger = getLogger(__name__)


def validate_topic(path: str) -> str:
    if not path or path != path.strip():
        raise ValueError(f"Invalid YDB topic path {path!r}.")
    return path


class YdbBroker(AsyncBroker):
    """Taskiq delivery through a single YDB driver and reusable topic writers."""

    def __init__(
        self,
        driver_config: DriverConfig,
        topic_path: str = "taskiq_tasks",
        connection_timeout: float = 5,
        read_timeout: float = 5,
        *,
        topic_paths: Sequence[str] = (),
        consumer: str = "taskiq_consumer",
        declare: bool = True,
        write_timeout: float = 10,
        writer_buffer_messages: int = 1024,
        writer_buffer_bytes: int = 16 * 1024 * 1024,
    ) -> None:
        super().__init__()
        self._config = driver_config
        self._topic_path = validate_topic(topic_path)
        topics = dict.fromkeys((topic_path, *topic_paths))
        self.topics = tuple(validate_topic(path) for path in topics)
        self._topic_set = frozenset(self.topics)
        self._consumer = consumer
        self._declare = declare
        self._connection_timeout = connection_timeout
        self._read_timeout = read_timeout
        self._write_timeout = write_timeout
        self._writer_buffer_messages = writer_buffer_messages
        self._writer_buffer_bytes = writer_buffer_bytes
        self._driver: Driver | None = None
        self._taskiq_started = False
        self._writers: dict[str, TopicWriterAsyncIO] = {}
        self._readers: set[TopicReaderAsyncIO] = set()

    async def startup(self) -> None:
        if self._driver is not None:
            raise RuntimeError("The YDB broker is already running.")

        driver = Driver(driver_config=self._config)
        self._driver = driver
        try:
            try:
                await driver.wait(fail_fast=True, timeout=self._connection_timeout)
            except (ConnectionLost, TimeoutError) as error:
                raise DatabaseConnectionError("Could not connect to YDB.") from error

            # Schema calls on one database share its provisioning capacity.
            for path in self.topics:
                async with timeout(self._connection_timeout):
                    await retry_operation_async(
                        self._ensure_topic, _SCHEMA_RETRY, driver, path
                    )

            self._taskiq_started = True
            await super().startup()
        except BaseException:
            try:
                await self.shutdown()
            except Exception:
                _logger.exception("YDB broker cleanup after failed startup")
            raise

    async def _ensure_topic(self, driver: Driver, path: str) -> None:
        client = driver.topic_client
        try:
            description = await client.describe_topic(path)
        except SchemeError:
            if not self._declare:
                raise
            with suppress(AlreadyExists):
                await client.create_topic(path, consumers=[self._consumer])

            # DescribeTopic can lag behind a concurrent CreateTopic.
            for delay in (0.05, 0.1, 0.2, 0.4):
                try:
                    description = await client.describe_topic(path)
                    break
                except SchemeError:
                    await sleep(delay)
            else:
                description = await client.describe_topic(path)

        if self.is_worker_process and all(
            item.name != self._consumer for item in description.consumers
        ):
            raise ValueError(f"YDB topic {path!r} has no consumer {self._consumer!r}.")

    def _active_driver(self) -> Driver:
        driver = self._driver
        if driver is None:
            raise RuntimeError("The YDB broker requires an active startup.")
        return driver

    async def kick(self, message: BrokerMessage) -> None:
        driver = self._active_driver()
        path = message.labels.get(TOPIC_LABEL, self._topic_path)
        if not isinstance(path, str) or path not in self._topic_set:
            raise ValueError(f"YDB topic {path!r} is outside the configured topics.")

        writer = self._writers.get(path)
        if writer is None:
            writer = driver.topic_client.writer(  # pyright: ignore[reportUnknownMemberType]
                path,
                max_buffer_messages=self._writer_buffer_messages,
                max_buffer_size_bytes=self._writer_buffer_bytes,
            )
            self._writers[path] = writer

        payload = TopicWriterMessage(
            data=message.message,
            metadata_items={
                "task_id": message.task_id,
                "task_name": message.task_name,
                "labels": dumps(message.labels),
            },
        )
        async with timeout(self._write_timeout):
            await writer.write_with_ack(payload)

    async def listen(self) -> AsyncGenerator[bytes, None]:
        driver = self._active_driver()
        topics: list[str | TopicReaderSelector] = list(self.topics)
        reader = driver.topic_client.reader(topics, consumer=self._consumer)
        self._readers.add(reader)
        try:
            while self._driver is driver:
                try:
                    async with timeout(self._read_timeout):
                        delivery = await reader.receive_message()
                except TimeoutError:
                    continue
                except Exception:
                    if self._driver is driver:
                        raise
                    return
                if delivery is not None and self._driver is driver:
                    data = delivery.data
                    if not isinstance(data, bytes):
                        raise TypeError("YDB task messages must contain bytes.")
                    reader.commit(delivery)
                    yield data
        finally:
            await self._close_reader(reader)

    async def _close_reader(self, reader: TopicReaderAsyncIO) -> None:
        if reader in self._readers:
            self._readers.remove(reader)
            async with timeout(self._read_timeout):
                await reader.close()

    async def _close_writer(self, writer: TopicWriterAsyncIO) -> None:
        async with timeout(self._write_timeout):
            await writer.close()

    async def shutdown(self) -> None:
        driver = self._driver
        if driver is None:
            return

        self._driver = None
        values = self._writers.values()
        writers = tuple(values)
        self._writers.clear()
        readers = tuple(self._readers)
        async with AsyncExitStack() as stack:
            if self._taskiq_started:
                self._taskiq_started = False
                stack.push_async_callback(super().shutdown)
            stack.push_async_callback(driver.stop)
            failures = await gather(
                *(self._close_reader(reader) for reader in readers),
                *(self._close_writer(writer) for writer in writers),
                return_exceptions=True,
            )
            for failure in failures:
                if isinstance(failure, BaseException):
                    raise failure
