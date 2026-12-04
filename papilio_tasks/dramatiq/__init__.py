from importlib import import_module
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ._native import Message as Message
    from ._native import Retry as Retry
    from .pipelines import Pipeline as Pipeline
    from .producer import Producer as Producer
    from .producer import open_producer as open_producer
    from .routers import Actor as Actor
    from .routers import ActorRouter as ActorRouter

__all__ = [
    "Actor",
    "ActorRouter",
    "Message",
    "Pipeline",
    "Producer",
    "Retry",
    "open_producer",
]

_EXPORTS = {
    "Actor": "routers",
    "ActorRouter": "routers",
    "Message": "_native",
    "Pipeline": "pipelines",
    "Producer": "producer",
    "Retry": "_native",
    "open_producer": "producer",
}


def __getattr__(name: str) -> object:
    if name not in _EXPORTS:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")

    source = _EXPORTS[name]
    module = import_module(f".{source}", __name__)
    value = getattr(module, name)
    globals()[name] = value
    return value
