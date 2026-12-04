from faststream.rabbit import QueueType
from faststream.rabbit.schemas.queue import QuorumQueueArgs

from ._native import RabbitQueue


class RabbitRetryQueue(RabbitQueue):
    """Declare a quorum queue with bounded redelivery and a dead-letter queue."""

    __slots__ = ("_retry_on",)

    def __init__(
        self,
        name: str,
        *,
        retries: int,
        dead_letter_exchange: str,
        dead_letter_routing_key: str,
        routing_key: str = "",
        retry_on: tuple[type[Exception], ...] = (Exception,),
        arguments: QuorumQueueArgs | None = None,
    ) -> None:
        if not name or not dead_letter_routing_key:
            raise ValueError(
                "Retry requires a named queue and a dead-letter routing key."
            )
        if not dead_letter_exchange and dead_letter_routing_key == name:
            raise ValueError("The dead-letter destination must use a separate queue.")
        if type(retries) is not int or retries < 1:
            raise ValueError("The number of retries must be a positive integer.")
        settings: QuorumQueueArgs = {
            **(arguments or {}),
            "x-delivery-limit": retries,
            "x-dead-letter-exchange": dead_letter_exchange,
            "x-dead-letter-routing-key": dead_letter_routing_key,
            "x-dead-letter-strategy": "at-least-once",
            "x-overflow": "reject-publish",
        }
        super().__init__(
            name, QueueType.QUORUM, arguments=settings, routing_key=routing_key
        )
        self._retry_on = retry_on

    @property
    def retry_on(self) -> tuple[type[Exception], ...]:
        """Return exception types eligible for redelivery."""
        return self._retry_on
