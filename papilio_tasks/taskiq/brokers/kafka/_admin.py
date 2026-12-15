from collections.abc import Generator, Sequence
from contextlib import contextmanager
from threading import Lock
from typing import Protocol, cast

from ._native import KafkaAdminClient, NewTopic, TopicAlreadyExistsError


class _Admin(Protocol):
    def list_topics(self) -> list[str]: ...

    def create_topics(
        self, new_topics: Sequence[NewTopic], *, validate_only: bool
    ) -> object: ...

    def delete_topics(self, topics: Sequence[str]) -> object: ...

    def close(self) -> None: ...


class TopicAdmin:
    """Supply Taskiq with a topic snapshot and perform Kafka admin I/O in a thread."""

    def __init__(
        self, servers: str | list[str] | None, client: KafkaAdminClient | None
    ) -> None:
        self._servers = servers
        self._client = cast("_Admin | None", client)
        self._lock = Lock()
        self._known: set[str] = set()

    @contextmanager
    def _connection(self) -> Generator[_Admin, None, None]:
        if self._client is not None:
            yield self._client
            return
        client = KafkaAdminClient(
            bootstrap_servers=self._servers or "localhost:9092",
            client_id="papilio-taskiq-kafka",
        )
        admin = cast(_Admin, client)
        try:
            yield admin
        finally:
            admin.close()

    def prepare(self, topics: Sequence[NewTopic]) -> None:
        if not topics:
            return
        with self._lock, self._connection() as admin:
            metadata = admin.list_topics()
            known = set(metadata)
            pending: dict[str, NewTopic] = {
                topic.name: topic for topic in topics if topic.name not in known
            }
            while pending:
                try:
                    values = pending.values()
                    values_list = list(values)
                    admin.create_topics(values_list, validate_only=False)
                except TopicAlreadyExistsError:
                    topic_metadata = admin.list_topics()
                    known = set(topic_metadata)
                    remaining: dict[str, NewTopic] = {
                        name: topic
                        for name, topic in pending.items()
                        if name not in known
                    }
                    if len(remaining) == len(pending):
                        raise
                    pending = remaining
                else:
                    known.update(pending)
                    break
            self._known = known

    def list_topics(self) -> list[str]:
        return list(self._known)

    def close(self) -> None:
        """Taskiq's sync shutdown hook uses the snapshot, which owns no sockets."""

    def finish(self, delete: Sequence[str]) -> None:
        with self._lock:
            try:
                if delete:
                    with self._connection() as admin:
                        metadata = admin.list_topics()
                        known = set(metadata)
                        topics = [name for name in delete if name in known]
                        if topics:
                            admin.delete_topics(topics)
            finally:
                if self._client is not None:
                    self._client.close()
                self._known.clear()
