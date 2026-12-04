from ..._native import StubBroker as NativeBroker
from ...routers import ActorRouter


class StubBroker(NativeBroker):
    """Dramatiq's in-process broker with explicit feature registration."""

    def include_router(self, router: ActorRouter) -> None:
        router.register(self)
