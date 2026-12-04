from dataclasses import dataclass
from typing import TypeVar

from ..._events import EVENT_NAME_HEADER, TRANSPORT_HEADER, Event
from ._native import AioPikaSendableMessage, RabbitExchange

Payload = TypeVar("Payload", bound=AioPikaSendableMessage)
EXCHANGE_HEADER = "papilio-rabbit-exchange"
ROUTING_KEY_HEADER = "papilio-rabbit-routing-key"


@dataclass(frozen=True, slots=True, init=False)
class RabbitEvent(Event[Payload]):
    """Associate a payload type with its stable name and RabbitMQ destination."""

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

    def outbox_headers(self) -> dict[str, str]:
        return {
            EVENT_NAME_HEADER: self.name,
            TRANSPORT_HEADER: "rabbit",
            EXCHANGE_HEADER: self.exchange.name,
            ROUTING_KEY_HEADER: self.routing_key,
        }
