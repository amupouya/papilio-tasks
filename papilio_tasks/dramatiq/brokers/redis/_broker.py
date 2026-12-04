from ...routers import ActorRouter

try:
    from dramatiq.brokers.redis import RedisBroker as NativeBroker
except ModuleNotFoundError as error:
    if error.name != "redis":
        raise
    raise ModuleNotFoundError(
        "Install papilio-tasks[dramatiq-redis] to use Redis with Dramatiq.",
        name=error.name,
    ) from error


class RedisBroker(NativeBroker):
    """Dramatiq's Redis broker with explicit feature registration."""

    def include_router(self, router: ActorRouter) -> None:
        router.register(self)
