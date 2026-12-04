from ...routers import ActorRouter

try:
    from dramatiq.brokers.rabbitmq import RabbitmqBroker as NativeBroker
except ModuleNotFoundError as error:
    if error.name != "pika":
        raise
    raise ModuleNotFoundError(
        "Install papilio-tasks[dramatiq-rabbitmq] to use RabbitMQ with Dramatiq.",
        name=error.name,
    ) from error


class RabbitmqBroker(NativeBroker):
    """Dramatiq's RabbitMQ broker with explicit feature registration."""

    def include_router(self, router: ActorRouter) -> None:
        router.register(self)
