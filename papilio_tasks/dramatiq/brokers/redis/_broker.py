from ...routers import ActorRouter

try:
    from dramatiq.brokers.redis import (
        DEFAULT_DEAD_MESSAGE_TTL,
        DEFAULT_HEARTBEAT_TIMEOUT,
        DEFAULT_MAINTENANCE_CHANCE,
    )
    from dramatiq.brokers.redis import RedisBroker as NativeBroker
    from dramatiq.middleware import Middleware
    from redis import Redis
except ModuleNotFoundError as error:
    if error.name != "redis":
        raise
    raise ModuleNotFoundError(
        "Install papilio-tasks[dramatiq-redis] to use Redis with Dramatiq.",
        name=error.name,
    ) from error


class RedisBroker(NativeBroker):
    """Dramatiq's Redis broker with explicit feature registration."""

    client: Redis

    def __init__(
        self,
        *,
        url: str | None = None,
        middleware: list[Middleware] | None = None,
        namespace: str = "dramatiq",
        maintenance_chance: int = DEFAULT_MAINTENANCE_CHANCE,
        heartbeat_timeout: int = DEFAULT_HEARTBEAT_TIMEOUT,
        dead_message_ttl: int = DEFAULT_DEAD_MESSAGE_TTL,
        client: Redis | None = None,
        **options: object,
    ) -> None:
        super().__init__(  # pyright: ignore[reportUnknownMemberType]
            url=url,
            middleware=middleware,
            namespace=namespace,
            maintenance_chance=maintenance_chance,
            heartbeat_timeout=heartbeat_timeout,
            dead_message_ttl=dead_message_ttl,
            client=client,
            **options,
        )
        self._owns_client = client is None
        self._owns_url_pool = self._owns_client and bool(url)

    def include_router(self, router: ActorRouter) -> None:
        router.register(self)

    def close(self) -> None:
        """Close connections created by this broker and leave borrowed resources open."""
        if self._owns_client:
            self.client.close()
        if self._owns_url_pool:
            self.client.connection_pool.disconnect()
