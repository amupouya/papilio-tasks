from importlib import import_module
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ._native import Message as Message
    from ._native import Retry as Retry
    from .routers import Actor as Actor
    from .routers import ActorRouter as ActorRouter

__all__ = ["Actor", "ActorRouter", "Message", "Retry"]


def __getattr__(name: str) -> object:
    if name not in __all__:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")

    source = "routers" if name in {"Actor", "ActorRouter"} else "_native"
    module = import_module(f".{source}", __name__)
    value = getattr(module, name)
    globals()[name] = value
    return value
