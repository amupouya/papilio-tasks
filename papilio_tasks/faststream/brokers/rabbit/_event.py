from dataclasses import dataclass
from typing import Generic, TypeVar

from ._native import AioPikaSendableMessage, RabbitExchange

Payload = TypeVar("Payload", bound=AioPikaSendableMessage)


@dataclass(frozen=True, slots=True, init=False)
class RabbitEvent(Generic[Payload]):
    """Associate a payload type with its stable name and RabbitMQ destination."""

    model: type[Payload]
    name: str
    exchange: RabbitExchange
    routing_key: str

    def __init__(
        self,
        model: type[Payload],
        *,
        name: str,
        exchange: RabbitExchange | str,
        routing_key: str,
    ) -> None:
        resolved = RabbitExchange(exchange) if isinstance(exchange, str) else exchange
        if not name or not resolved.name or not routing_key:
            raise ValueError(
                "An event requires a name, named exchange and routing key."
            )
        object.__setattr__(self, "model", model)
        object.__setattr__(self, "name", name)
        object.__setattr__(self, "exchange", resolved)
        object.__setattr__(self, "routing_key", routing_key)
